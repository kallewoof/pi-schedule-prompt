#!/usr/bin/env -S node --disable-warning=MODULE_TYPELESS_PACKAGE_JSON
/**
 * watch-run — follow a dedicated/standalone scheduled run while it is happening.
 *
 * Why this exists: dedicated and standalone jobs run in a `pi --mode json`
 * subprocess whose stdout is buffered in memory by `execSubprocess` and parsed
 * only once the run has finished (`formatDedicatedRunOutput`). Until then the
 * host session offers nothing but `/schedule-prompt ps` — a job name and an
 * elapsed counter — so a run that has been going for forty minutes is entirely
 * opaque, which is precisely when you most want to know what it is doing.
 *
 * The child does write a live artifact, though: its own session JSONL, appended
 * one line per completed entry by pi's `SessionManager._persist`. This tool
 * tails that file and renders each entry as a single line carrying the gap since
 * the previous one, so "what is it spending its time on" is answerable at a
 * glance. While an entry is still in progress — a long tool call, a slow model
 * generating — nothing is appended at all, so a heartbeat line reports what is
 * outstanding and for how long.
 *
 * Deliberately a separate process rather than a `/schedule-prompt` subcommand:
 * it keeps working while the host session is mid-turn, it can live in another
 * tmux pane instead of seizing the editor, it outlives the session, and — being
 * independent of the extension — it still works when the extension is the thing
 * you are debugging.
 *
 * No build step and no dependencies; Node strips the types (needs Node >= 23.6):
 *
 *   ./src/watch-run.ts             # follow the most recent run
 *   ./src/watch-run.ts --wait      # wait for the next run to start, then follow
 *   ./src/watch-run.ts --once      # dump what is on disk and exit
 *   ./src/watch-run.ts --list      # list recorded runs, newest first
 *
 * `node src/watch-run.ts` works too, but prints a MODULE_TYPELESS_PACKAGE_JSON
 * warning: this package has no `"type": "module"`, and adding one to a published
 * pi extension for the sake of a diagnostic script is not a trade worth making.
 * The shebang disables that warning, so prefer invoking the file directly.
 */

import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { StringDecoder } from "node:string_decoder";
import { pathToFileURL } from "node:url";

/**
 * Mirrors `DEDICATED_SESSION_DIR` in src/scheduler.ts. Duplicated rather than
 * imported on purpose: importing it would drag croner, the storage layer and the
 * whole scheduler into a diagnostic tool whose entire value is working when
 * those are broken. The scheduler is authoritative if the two ever drift — and
 * note it hardcodes `os.homedir()` rather than honouring PI_CODING_AGENT_DIR, so
 * neither do we. Use `--dir` for a non-default location.
 */
const DEFAULT_SESSION_DIR = path.join(os.homedir(), ".pi", "agent", "schedule-prompt-sessions");

/** How often to re-stat the session file, in ms. */
const DEFAULT_POLL_MS = 500;

/** Silence after the last entry before the heartbeat speaks up, and its repeat period. */
const HEARTBEAT_AFTER_MS = 30_000;
const HEARTBEAT_EVERY_MS = 30_000;

/** Width of the "HH:MM:SS  +gap  " gutter, used to indent continuation rows. */
const GUTTER = " ".repeat(18);

/** Width of the tag column ("thinking", "-> bash", ...). */
const TAG_WIDTH = 10;

// ---------------------------------------------------------------------------
// Small JSON helpers. The session format is pi's, not ours, so every field is
// treated as untrusted shape and narrowed at the point of use — the same
// approach `messagesToBlocks` takes in src/scheduler.ts.
// ---------------------------------------------------------------------------

type Json = Record<string, unknown>;

function asObject(value: unknown): Json | undefined {
  return typeof value === "object" && value !== null && !Array.isArray(value) ? (value as Json) : undefined;
}

function asString(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function asArray(value: unknown): unknown[] | undefined {
  return Array.isArray(value) ? value : undefined;
}

// ---------------------------------------------------------------------------
// Formatting
// ---------------------------------------------------------------------------

export function formatDuration(ms: number): string {
  const totalSeconds = Math.max(0, Math.round(ms / 1000));
  if (totalSeconds < 60) return `${totalSeconds}s`;
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = totalSeconds % 60;
  if (minutes < 60) return seconds > 0 ? `${minutes}m${seconds}s` : `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  const restMinutes = minutes % 60;
  return restMinutes > 0 ? `${hours}h${restMinutes}m` : `${hours}h`;
}

function formatClock(date: Date): string {
  const h = date.getHours().toString().padStart(2, "0");
  const m = date.getMinutes().toString().padStart(2, "0");
  const s = date.getSeconds().toString().padStart(2, "0");
  return `${h}:${m}:${s}`;
}

/** Collapse all whitespace so a multi-line payload occupies exactly one row. */
export function oneLine(text: string): string {
  return text.replace(/\s+/g, " ").trim();
}

export function truncate(text: string, max: number): string {
  if (max <= 1) return text.slice(0, Math.max(0, max));
  return text.length > max ? `${text.slice(0, max - 1)}…` : text;
}

/**
 * Render a tool call's arguments compactly. A lone string-valued field is the
 * payload itself (a command, a path, a pattern) and reads far better bare than
 * wrapped in JSON punctuation; anything else is shown as JSON so nothing is
 * silently hidden. Deliberately no per-tool special-casing — this has to stay
 * correct for tools that did not exist when it was written.
 */
export function summarizeArgs(args: unknown): string {
  if (args === undefined || args === null) return "";
  if (typeof args === "string") return args;
  const object = asObject(args);
  if (!object) return String(args);
  const keys = Object.keys(object);
  if (keys.length === 1) {
    const only = object[keys[0]];
    if (typeof only === "string") return only;
  }
  try {
    return JSON.stringify(object);
  } catch {
    return String(args);
  }
}

/** Flatten a message `content` field, which is either a string or a block array. */
export function stringifyContent(content: unknown): string {
  const direct = asString(content);
  if (direct !== undefined) return direct;
  const blocks = asArray(content);
  if (!blocks) return "";
  const parts: string[] = [];
  for (const raw of blocks) {
    const block = asObject(raw);
    if (!block) continue;
    const text = asString(block["text"]);
    if (text) parts.push(text);
  }
  return parts.join("\n");
}

// ---------------------------------------------------------------------------
// Colour. Disabled when piped or when NO_COLOR is set, so the output stays
// greppable and safe to redirect into a file.
// ---------------------------------------------------------------------------

export interface Palette {
  dim: (s: string) => string;
  bold: (s: string) => string;
  cyan: (s: string) => string;
  green: (s: string) => string;
  yellow: (s: string) => string;
  red: (s: string) => string;
}

const PLAIN: Palette = {
  dim: (s) => s,
  bold: (s) => s,
  cyan: (s) => s,
  green: (s) => s,
  yellow: (s) => s,
  red: (s) => s,
};

function makePalette(enabled: boolean): Palette {
  if (!enabled) return PLAIN;
  const ESC = String.fromCharCode(27);
  const wrap = (code: string) => (s: string) => `${ESC}[${code}m${s}${ESC}[0m`;
  return {
    dim: wrap("2"),
    bold: wrap("1"),
    cyan: wrap("36"),
    green: wrap("32"),
    yellow: wrap("33"),
    red: wrap("31"),
  };
}

// ---------------------------------------------------------------------------
// Entry rendering
// ---------------------------------------------------------------------------

export interface RenderOptions {
  palette: Palette;
  width: number;
  /** Print payloads in full, preserving their own line breaks, instead of one row each. */
  full: boolean;
  /** Include `thinking` blocks. */
  thinking: boolean;
}

/** What the run is presumably busy with, given the last entry it wrote. */
export function pendingLabel(entry: Json | undefined): string {
  if (!entry) return "starting up";
  const message = asObject(entry["message"]);
  const role = message ? asString(message["role"]) : undefined;
  if (role === "assistant") {
    const blocks = asArray(message?.["content"]) ?? [];
    const last = asObject(blocks[blocks.length - 1]);
    if (last && last["type"] === "toolCall") {
      return `running ${asString(last["name"]) ?? "tool"}`;
    }
    // An assistant turn that ended on prose rather than a tool call is usually
    // the final answer, so say so instead of implying work is still happening.
    return "idle — run may have finished";
  }
  // After a user message or a tool result, the model holds the ball.
  return "generating";
}

function label(text: string): string {
  return text.length >= TAG_WIDTH ? `${text.slice(0, TAG_WIDTH - 1)} ` : text.padEnd(TAG_WIDTH);
}

/**
 * Render one session entry as display rows. `previousMs` is the timestamp of the
 * preceding entry, used for the gap column — the number that actually answers
 * "where is the time going".
 */
export function renderEntry(entry: Json, previousMs: number | undefined, options: RenderOptions): string[] {
  const { palette, width, full, thinking } = options;
  const stamp = asString(entry["timestamp"]);
  const when = stamp ? new Date(stamp) : undefined;
  const nowMs = when && !Number.isNaN(when.getTime()) ? when.getTime() : undefined;
  const clock = nowMs !== undefined && when ? formatClock(when) : "--:--:--";
  const delta = nowMs !== undefined && previousMs !== undefined ? `+${formatDuration(nowMs - previousMs)}` : "";
  const gutter = `${palette.dim(clock)}  ${palette.dim(delta.padStart(6))}  `;

  const body: Array<{ tag: string; text: string; paint: (s: string) => string }> = [];

  if (entry["type"] === "session") {
    body.push({ tag: "session", text: asString(entry["cwd"]) ?? "?", paint: palette.dim });
  } else if (entry["type"] === "message") {
    const message = asObject(entry["message"]);
    const role = message ? asString(message["role"]) : undefined;
    if (!message) {
      body.push({ tag: "message", text: "(empty)", paint: palette.dim });
    } else if (role === "user") {
      body.push({ tag: "user", text: stringifyContent(message["content"]), paint: (s) => s });
    } else if (role === "toolResult") {
      const name = asString(message["toolName"]) ?? "?";
      const isError = message["isError"] === true;
      const text = stringifyContent(message["content"]);
      const lineCount = text ? text.split("\n").length : 0;
      const summary = isError ? `ERROR ${text}` : `ok, ${lineCount} line${lineCount === 1 ? "" : "s"}`;
      body.push({
        tag: `<- ${name}`,
        text: full && text ? text : summary,
        paint: isError ? palette.red : palette.dim,
      });
    } else if (role === "assistant") {
      // A provider error arrives as an ordinary assistant message carrying
      // stopReason "error" and an empty content array — the shape a timed-out
      // request produces. Surfacing it loudly is half the point of watching.
      if (message["stopReason"] === "error") {
        body.push({
          tag: "error",
          text: asString(message["errorMessage"]) ?? "unknown error",
          paint: palette.red,
        });
      }
      for (const raw of asArray(message["content"]) ?? []) {
        const block = asObject(raw);
        if (!block) continue;
        const type = block["type"];
        if (type === "text") {
          const text = asString(block["text"])?.trim();
          if (text) body.push({ tag: "assistant", text, paint: (s) => s });
        } else if (type === "thinking") {
          if (!thinking) continue;
          const text = asString(block["thinking"])?.trim();
          if (text) body.push({ tag: "thinking", text, paint: palette.dim });
        } else if (type === "toolCall") {
          const name = asString(block["name"]) ?? "?";
          body.push({ tag: `-> ${name}`, text: summarizeArgs(block["arguments"]), paint: palette.cyan });
        }
      }
    } else {
      body.push({ tag: role ?? "message", text: stringifyContent(message["content"]), paint: palette.dim });
    }
  } else {
    body.push({ tag: asString(entry["type"]) ?? "?", text: "", paint: palette.dim });
  }

  const rows: string[] = [];
  for (let i = 0; i < body.length; i++) {
    const { tag, text, paint } = body[i];
    // Only the first row of an entry carries the clock and gap; further blocks
    // of the same message align beneath it.
    const lead = i === 0 ? gutter : GUTTER;
    const tagged = palette.bold(label(tag));
    if (full) {
      const lines = text.split("\n");
      rows.push(`${lead}${tagged}${paint(lines[0] ?? "")}`);
      for (const extra of lines.slice(1)) {
        rows.push(`${GUTTER}${" ".repeat(TAG_WIDTH)}${paint(extra)}`);
      }
    } else {
      const room = Math.max(20, width - GUTTER.length - TAG_WIDTH);
      rows.push(`${lead}${tagged}${paint(truncate(oneLine(text), room))}`);
    }
  }
  return rows;
}

// ---------------------------------------------------------------------------
// Tailing
// ---------------------------------------------------------------------------

/**
 * Incremental reader over an append-only file.
 *
 * `SessionManager._persist` buffers every entry in memory until the first
 * assistant message arrives, then creates the file with `openSync(path, "wx")`
 * and writes the whole backlog at once; every later entry is a plain
 * `appendFileSync`. `wx` fails if the path already exists, so the file is
 * created exactly once and only ever grows — which is why a bare byte offset
 * suffices here and no truncation or rewrite handling is needed. It also means
 * the file does not exist for the first stretch of a run, so callers must be
 * prepared to wait for it.
 *
 * A byte range can split a multi-byte codepoint, so decoding goes through a
 * stateful `StringDecoder` rather than a per-read `toString()` — the same reason
 * src/exec.ts does (a mangled codepoint would break `JSON.parse` and silently
 * drop an entry).
 */
export function createTailer(file: string): () => string[] {
  let offset = 0;
  const decoder = new StringDecoder("utf8");
  let pending = "";

  return function readNewLines(): string[] {
    let size: number;
    try {
      size = fs.statSync(file).size;
    } catch {
      return [];
    }
    if (size <= offset) return [];

    const length = size - offset;
    const buffer = Buffer.allocUnsafe(length);
    let read = 0;
    const fd = fs.openSync(file, "r");
    try {
      read = fs.readSync(fd, buffer, 0, length, offset);
    } finally {
      fs.closeSync(fd);
    }
    offset += read;
    pending += decoder.write(buffer.subarray(0, read));

    const parts = pending.split("\n");
    // The trailing fragment is an incomplete line; hold it until its newline arrives.
    pending = parts.pop() ?? "";
    return parts.filter((line) => line.trim() !== "");
  };
}

// ---------------------------------------------------------------------------
// Session file discovery
// ---------------------------------------------------------------------------

export interface SessionFile {
  path: string;
  name: string;
  mtimeMs: number;
  size: number;
}

export function listSessionFiles(dir: string): SessionFile[] {
  let names: string[];
  try {
    names = fs.readdirSync(dir);
  } catch {
    return [];
  }
  const files: SessionFile[] = [];
  for (const name of names) {
    if (!name.endsWith(".jsonl")) continue;
    const full = path.join(dir, name);
    try {
      const stat = fs.statSync(full);
      if (!stat.isFile()) continue;
      files.push({ path: full, name, mtimeMs: stat.mtimeMs, size: stat.size });
    } catch {
      // Raced with a delete, or unreadable. Skip it.
    }
  }
  return files.sort((a, b) => b.mtimeMs - a.mtimeMs);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Pick the file to follow. Newest-by-mtime is the right heuristic because the
 * scheduler enforces a host-wide single subprocess slot (see the
 * `subprocessQueue` rationale in src/scheduler.ts), so at most one of these
 * files is being written at any moment. `wait` ignores everything that already
 * exists and blocks until a genuinely new file appears, which is what you want
 * when you are about to trigger a run.
 */
export async function pickSessionFile(dir: string, wait: boolean, pollMs: number): Promise<SessionFile> {
  const seen = new Set(wait ? listSessionFiles(dir).map((f) => f.name) : []);
  if (!wait) {
    const existing = listSessionFiles(dir);
    if (existing.length > 0) return existing[0];
  }
  for (;;) {
    const candidates = listSessionFiles(dir).filter((f) => !seen.has(f.name));
    if (candidates.length > 0) return candidates[0];
    await sleep(pollMs);
  }
}

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

export interface Options {
  dir: string;
  file?: string;
  list: boolean;
  wait: boolean;
  once: boolean;
  raw: boolean;
  full: boolean;
  thinking: boolean;
  pollMs: number;
  help: boolean;
}

export function parseArgs(argv: string[]): Options {
  const options: Options = {
    dir: DEFAULT_SESSION_DIR,
    list: false,
    wait: false,
    once: false,
    raw: false,
    full: false,
    thinking: true,
    pollMs: DEFAULT_POLL_MS,
    help: false,
  };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const next = (): string => {
      const value = argv[++i];
      if (value === undefined) throw new Error(`${arg} needs a value`);
      return value;
    };
    switch (arg) {
      case "-h":
      case "--help":
        options.help = true;
        break;
      case "-l":
      case "--list":
        options.list = true;
        break;
      case "-w":
      case "--wait":
        options.wait = true;
        break;
      case "-1":
      case "--once":
        options.once = true;
        break;
      case "--raw":
        options.raw = true;
        break;
      case "--full":
        options.full = true;
        break;
      case "--no-thinking":
        options.thinking = false;
        break;
      case "-f":
      case "--file":
        options.file = next();
        break;
      case "--dir":
        options.dir = next();
        break;
      case "--interval": {
        const value = Number(next());
        if (!Number.isFinite(value) || value <= 0) throw new Error("--interval needs a positive number of ms");
        options.pollMs = value;
        break;
      }
      default:
        throw new Error(`unknown argument: ${arg}`);
    }
  }
  return options;
}

const HELP = `watch-run — follow a dedicated/standalone scheduled run as it happens

usage: ./src/watch-run.ts [options]

  -f, --file <path>   follow this session file instead of the newest
      --dir <path>    session directory (default: ~/.pi/agent/schedule-prompt-sessions)
  -l, --list          list recorded runs, newest first, and exit
  -w, --wait          ignore existing runs; wait for the next one to start
  -1, --once          print what is already on disk and exit
      --full          print payloads in full instead of one row each
      --no-thinking   hide thinking blocks
      --raw           print the raw JSONL lines, unformatted
      --interval <ms> poll period (default: ${DEFAULT_POLL_MS})
  -h, --help          this

Each row is "clock  +gap  what", where the gap is the time since the previous
entry. While an entry is still in progress nothing is written to the session
file, so a heartbeat reports what is outstanding and for how long.

The session file is only created once the run produces its first assistant
message, so a freshly started run shows nothing for a moment.`;

async function main(argv: string[]): Promise<number> {
  let options: Options;
  try {
    options = parseArgs(argv);
  } catch (error) {
    process.stderr.write(`${(error as Error).message}\n\nTry --help.\n`);
    return 2;
  }

  if (options.help) {
    process.stdout.write(`${HELP}\n`);
    return 0;
  }

  const palette = makePalette(process.stdout.isTTY === true && !process.env["NO_COLOR"]);

  if (options.list) {
    const files = listSessionFiles(options.dir);
    if (files.length === 0) {
      process.stdout.write(`No runs recorded in ${options.dir}\n`);
      return 0;
    }
    const now = Date.now();
    for (const file of files) {
      const age = formatDuration(now - file.mtimeMs);
      const kb = (file.size / 1024).toFixed(1);
      process.stdout.write(
        `${palette.dim(formatClock(new Date(file.mtimeMs)))}  ${age.padStart(6)} ago  ${kb.padStart(8)} KB  ${file.name}\n`
      );
    }
    return 0;
  }

  let target: SessionFile;
  if (options.file) {
    const full = path.resolve(options.file);
    if (!fs.existsSync(full)) {
      process.stderr.write(`No such session file: ${full}\n`);
      return 1;
    }
    const stat = fs.statSync(full);
    target = { path: full, name: path.basename(full), mtimeMs: stat.mtimeMs, size: stat.size };
  } else if (options.once) {
    const existing = listSessionFiles(options.dir);
    if (existing.length === 0) {
      process.stdout.write(`No runs recorded in ${options.dir}\n`);
      return 0;
    }
    target = existing[0];
  } else {
    if (options.wait) {
      process.stdout.write(palette.dim(`waiting for a run to start in ${options.dir}…\n`));
    }
    target = await pickSessionFile(options.dir, options.wait, options.pollMs);
  }

  process.stdout.write(`${palette.bold("watching")} ${target.path}\n`);
  process.stdout.write(
    palette.dim(`last written ${formatDuration(Date.now() - target.mtimeMs)} ago${options.once ? "" : " · Ctrl-C to stop"}\n\n`)
  );

  const width = process.stdout.columns && process.stdout.columns > 40 ? process.stdout.columns : 100;
  const renderOptions: RenderOptions = { palette, width, full: options.full, thinking: options.thinking };

  const readNewLines = createTailer(target.path);
  let previousMs: number | undefined;
  let lastEntry: Json | undefined;
  let lastActivityAt = Date.now();
  let lastHeartbeatAt = 0;
  let announcedModel = false;

  const drain = (): void => {
    for (const line of readNewLines()) {
      if (options.raw) {
        process.stdout.write(`${line}\n`);
        continue;
      }
      let entry: Json | undefined;
      try {
        entry = asObject(JSON.parse(line));
      } catch {
        // Not JSON. Surface it rather than dropping it — a stray line here is
        // itself a symptom worth seeing.
        process.stdout.write(`${palette.yellow(truncate(oneLine(line), width))}\n`);
        continue;
      }
      if (!entry) continue;

      // The session header carries no model information; the first assistant
      // message does, and knowing which endpoint is serving a slow run matters.
      if (!announcedModel) {
        const message = asObject(entry["message"]);
        const provider = message ? asString(message["provider"]) : undefined;
        const model = message ? asString(message["model"]) : undefined;
        if (provider || model) {
          process.stdout.write(palette.dim(`${GUTTER}${provider ?? "?"}/${model ?? "?"}\n`));
          announcedModel = true;
        }
      }

      for (const row of renderEntry(entry, previousMs, renderOptions)) {
        process.stdout.write(`${row}\n`);
      }
      const stampMs = new Date(asString(entry["timestamp"]) ?? "").getTime();
      if (!Number.isNaN(stampMs)) previousMs = stampMs;
      lastEntry = entry;
      lastActivityAt = Date.now();
      lastHeartbeatAt = 0;
    }
  };

  drain();

  if (options.once) return 0;

  return await new Promise<number>((resolve) => {
    const timer = setInterval(() => {
      drain();
      if (options.raw) return;
      const idleFor = Date.now() - lastActivityAt;
      if (idleFor >= HEARTBEAT_AFTER_MS && Date.now() - lastHeartbeatAt >= HEARTBEAT_EVERY_MS) {
        process.stdout.write(palette.dim(`${GUTTER}... ${pendingLabel(lastEntry)} for ${formatDuration(idleFor)}\n`));
        lastHeartbeatAt = Date.now();
      }
    }, options.pollMs);

    const stop = (): void => {
      clearInterval(timer);
      process.stdout.write(palette.dim(`\nstopped watching ${target.name}\n`));
      resolve(0);
    };
    process.on("SIGINT", stop);
    process.on("SIGTERM", stop);
  });
}

// Only run when invoked directly, so the unit tests can import the helpers.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main(process.argv.slice(2)).then(
    (code) => {
      process.exitCode = code;
    },
    (error: unknown) => {
      process.stderr.write(`${error instanceof Error ? (error.stack ?? error.message) : String(error)}\n`);
      process.exitCode = 1;
    }
  );
}
