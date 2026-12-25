/**
 * Command jobs (`command: true`) run from the user's real crontab, not inside pi.
 *
 * pi still owns the job records — add/remove/update/enable/disable/list all go
 * through `.pi/schedule-prompts.json` exactly as before — but it never executes a
 * command job. Instead every storage change re-renders one managed block in the
 * user's crontab (one block per workspace, keyed by its cwd), and cron invokes
 * `cron-run.ts` for each entry. That runner does what `executeCommandJob` used to:
 * `bash -c <prompt>`, record the run, update the job, and hand the result to the
 * job's notify hook (how the Signal bridge gets output into the right chat).
 * So a reminder fires whether or not any pi process is alive.
 *
 * This module is shared by the extension (via `./cron.js`) and by the runner,
 * which Node executes directly with type stripping — so it must only import
 * builtins, npm deps, and type-only relative modules (erased before resolution).
 */
import { spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as path from "node:path";
import { fileURLToPath } from "node:url";
import { Cron } from "croner";
import type { CronJob } from "./types.js";

/** Env var naming the hook that receives a finished command run (JSON on stdin). */
export const NOTIFY_COMMAND_ENV = "PI_SCHEDULE_NOTIFY_COMMAND";

/** Guaranteed command jobs retry this long after a failed run (same as in-pi jobs). */
export const CRON_RETRY_DELAY_MS = 10 * 60 * 1000;
export const CRON_MAX_ATTEMPTS = 6;

/**
 * A once-job whose entry fires later than this is a stale match (its minute came
 * round again next year, or the machine was off), not the run that was asked for.
 */
export const ONCE_LATE_WINDOW_MS = 60 * 60 * 1000;

/** Interval gate slack: cron fires on the minute, `lastRun` is recorded a bit after. */
const INTERVAL_GATE_SLACK_MS = 30 * 1000;

// ---------------------------------------------------------------------------
// Schedule translation
// ---------------------------------------------------------------------------

/**
 * How a job maps onto a 5-field crontab entry.
 *
 * `gated` means the entry fires more often than the job is due and the runner
 * decides whether this particular fire counts (interval jobs whose period cron
 * cannot express exactly, e.g. every 7 minutes or every 90 minutes).
 */
export type CrontabSchedule = { expr: string; gated: boolean };

const MONTH_NAMES = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"];
const DAY_NAMES = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];

/**
 * Accept only the syntax vixie cron/cronie share with croner: `*`, numbers,
 * ranges, steps, lists, and 3-letter names in the month/day-of-week fields.
 * Croner extensions (`L`, `W`, `#`, `?`) would be rejected by `crontab` itself or,
 * worse, silently mean something else.
 */
function validateCronField(field: string, names: string[]): boolean {
  for (const item of field.split(",")) {
    const [range, step, ...rest] = item.split("/");
    if (rest.length > 0) return false;
    if (step !== undefined && !/^\d+$/.test(step)) return false;
    if (range === "*") continue;
    const bounds = range.split("-");
    if (bounds.length > 2) return false;
    for (const b of bounds) {
      if (/^\d+$/.test(b)) continue;
      if (names.includes(b.toUpperCase())) continue;
      return false;
    }
  }
  return true;
}

function gcd(a: number, b: number): number {
  while (b) [a, b] = [b, a % b];
  return a;
}

/** Round up to the next whole minute (a time already on the minute is kept). */
export function ceilToMinute(ms: number): number {
  return Math.ceil(ms / 60_000) * 60_000;
}

/**
 * Translate a job's schedule into a crontab entry, or explain why cron cannot run
 * it. System cron has minute resolution and fires in the host's local time zone.
 */
export function toCrontabSchedule(
  job: Pick<CronJob, "type" | "schedule" | "intervalMs" | "createdAt">
): CrontabSchedule | { error: string } {
  if (job.type === "cron") {
    const fields = job.schedule.trim().split(/\s+/);
    if (fields.length === 6) {
      const seconds = fields.shift()!;
      if (!/^\d+$/.test(seconds)) {
        return {
          error:
            `command jobs run from the system crontab, which has minute resolution — the seconds field must be a ` +
            `single value like "0", got "${seconds}" in "${job.schedule}"`,
        };
      }
    }
    if (fields.length !== 5) {
      return { error: `expected a 6-field cron expression, got "${job.schedule}"` };
    }
    const names = [[], [], [], MONTH_NAMES, DAY_NAMES];
    for (let i = 0; i < 5; i++) {
      if (!validateCronField(fields[i], names[i])) {
        return {
          error:
            `"${fields[i]}" is not supported by the system crontab (use numbers, *, ranges, steps, lists, ` +
            `and month/day names only — no L, W, # or ?)`,
        };
      }
    }
    return { expr: fields.join(" "), gated: false };
  }

  if (job.type === "once") {
    const target = new Date(job.schedule).getTime();
    if (isNaN(target)) return { error: `invalid timestamp "${job.schedule}"` };
    const d = new Date(ceilToMinute(target));
    return { expr: `${d.getMinutes()} ${d.getHours()} ${d.getDate()} ${d.getMonth() + 1} *`, gated: false };
  }

  // interval
  const ms = job.intervalMs;
  if (!ms || ms <= 0) return { error: `invalid interval "${job.schedule}"` };
  if (ms % 60_000 !== 0) {
    return {
      error:
        `command jobs run from the system crontab, which has minute resolution — the interval must be a whole ` +
        `number of minutes, got "${job.schedule}"`,
    };
  }
  const minutes = ms / 60_000;
  // Anchor the phase on creation time, so "every 1h" created at 10:17 keeps
  // firing at :17 like the in-process timer did, rather than snapping to :00.
  const anchor = new Date(job.createdAt);
  const aMin = isNaN(anchor.getTime()) ? 0 : anchor.getMinutes();
  const aHour = isNaN(anchor.getTime()) ? 0 : anchor.getHours();

  if (minutes < 60 && 60 % minutes === 0) {
    if (minutes === 1) return { expr: "* * * * *", gated: false };
    return { expr: `${aMin % minutes}-59/${minutes} * * * *`, gated: false };
  }
  if (minutes % 60 === 0) {
    const hours = minutes / 60;
    if (hours < 24 && 24 % hours === 0) {
      return { expr: `${aMin} ${aHour % hours}-23/${hours} * * *`, gated: false };
    }
    if (hours === 24) return { expr: `${aMin} ${aHour} * * *`, gated: false };
    if (hours % 24 === 0) return { expr: `${aMin} ${aHour} * * *`, gated: true };
    return { expr: `${aMin} * * * *`, gated: true };
  }
  const step = gcd(minutes, 60);
  if (step === 1) return { expr: "* * * * *", gated: true };
  return { expr: `${aMin % step}-59/${step} * * * *`, gated: true };
}

/**
 * Whether a cron fire at `now` is a run the job actually asked for. Ungated
 * entries are always due except once-jobs, which reject a stale late match;
 * gated interval entries are due once a full period has passed since the last run.
 */
export function isCronFireDue(job: CronJob, now: Date): "due" | "not-due" | "late" {
  if (job.type === "once") {
    const target = ceilToMinute(new Date(job.schedule).getTime());
    if (now.getTime() < target - 60_000) return "not-due";
    if (now.getTime() > target + ONCE_LATE_WINDOW_MS) return "late";
    return "due";
  }
  const sched = toCrontabSchedule(job);
  if ("error" in sched || !sched.gated || job.type !== "interval" || !job.intervalMs) return "due";
  const last = new Date(job.lastRun ?? job.createdAt).getTime();
  if (isNaN(last)) return "due";
  return now.getTime() - last >= job.intervalMs - INTERVAL_GATE_SLACK_MS ? "due" : "not-due";
}

/** When cron will next run this job (for listings and the widget), or null. */
export function nextCronFire(job: CronJob, from: Date = new Date()): Date | null {
  if (!job.enabled) return null;
  if (job.type === "once") {
    const target = new Date(job.schedule).getTime();
    return isNaN(target) ? null : new Date(ceilToMinute(target));
  }
  const sched = toCrontabSchedule(job);
  if ("error" in sched) return null;
  let after = from;
  if (sched.gated && job.intervalMs) {
    const last = new Date(job.lastRun ?? job.createdAt).getTime();
    const earliest = last + job.intervalMs - INTERVAL_GATE_SLACK_MS;
    // nextRun() is exclusive of its argument; step back a tick so a fire exactly
    // at `earliest` is still found.
    if (!isNaN(earliest) && earliest - 1000 > after.getTime()) after = new Date(earliest - 1000);
  }
  try {
    const cron = new Cron(sched.expr, { paused: true });
    const next = cron.nextRun(after);
    cron.stop();
    return next ?? null;
  } catch {
    return null;
  }
}

// ---------------------------------------------------------------------------
// Crontab block
// ---------------------------------------------------------------------------

/**
 * Reads/writes the user's crontab, plus the per-workspace runner environment
 * that goes with it. Injectable so tests never touch the real ones.
 */
export interface CrontabIO {
  read(): string;
  write(text: string): void;
  /** Persist the environment cron-run.ts restores before running commands. */
  saveRunnerEnv(cwd: string, env: RunnerEnv): void;
}

/**
 * Environment captured from pi for the runner. Kept in a sidecar file rather
 * than inlined into each crontab line: Debian's cron caps a command at 1000
 * characters, and a typical PATH alone eats most of that.
 */
export type RunnerEnv = { PATH: string };

export function runnerEnvPath(cwd: string): string {
  return path.join(cwd, ".pi", "schedule-prompts-cron-env.json");
}

/** Load the sidecar written by the last sync, or null if there is none. */
export function loadRunnerEnv(cwd: string): RunnerEnv | null {
  try {
    const parsed = JSON.parse(fs.readFileSync(runnerEnvPath(cwd), "utf-8"));
    return typeof parsed?.PATH === "string" ? { PATH: parsed.PATH } : null;
  } catch {
    return null;
  }
}

export const systemCrontab: CrontabIO = {
  read() {
    const r = spawnSync("crontab", ["-l"], { encoding: "utf-8" });
    if (r.error) throw r.error;
    // `crontab -l` exits 1 with "no crontab for <user>" when none is installed.
    if (r.status !== 0) {
      if (/no crontab/i.test(r.stderr)) return "";
      throw new Error(`crontab -l failed (exit ${r.status}): ${r.stderr.trim()}`);
    }
    return r.stdout;
  },
  write(text: string) {
    const r = spawnSync("crontab", ["-"], { input: text, encoding: "utf-8" });
    if (r.error) throw r.error;
    if (r.status !== 0) throw new Error(`crontab - failed (exit ${r.status}): ${r.stderr.trim()}`);
  },
  saveRunnerEnv(cwd: string, env: RunnerEnv) {
    const file = runnerEnvPath(cwd);
    const payload = JSON.stringify(env, null, 2) + "\n";
    try {
      if (fs.readFileSync(file, "utf-8") === payload) return;
    } catch {
      // absent — write it
    }
    fs.mkdirSync(path.dirname(file), { recursive: true });
    fs.writeFileSync(`${file}.tmp`, payload, "utf-8");
    fs.renameSync(`${file}.tmp`, file);
  },
};

/** In-memory crontab, for tests. */
export function memoryCrontab(initial = ""): CrontabIO & { text: string; envs: Map<string, RunnerEnv> } {
  const io = {
    text: initial,
    envs: new Map<string, RunnerEnv>(),
    read: () => io.text,
    write: (t: string) => {
      io.text = t;
    },
    saveRunnerEnv: (cwd: string, env: RunnerEnv) => {
      io.envs.set(cwd, env);
    },
  };
  return io;
}

/**
 * The crontab the extension uses unless told otherwise. Under vitest it is an
 * in-memory one: scheduler/tool/index tests build schedulers with command jobs
 * all over the place, and none of them may ever rewrite the developer's crontab.
 */
let defaultIO: CrontabIO | null = null;
export function defaultCrontab(): CrontabIO {
  if (!defaultIO) defaultIO = process.env.VITEST ? memoryCrontab() : systemCrontab;
  return defaultIO;
}

/** POSIX single-quote a word for /bin/sh. */
export function shQuote(s: string): string {
  return `'${s.replace(/'/g, `'\\''`)}'`;
}

/** In a crontab command field an unescaped `%` means "newline / start of stdin". */
function escapeCronPercent(s: string): string {
  return s.replace(/%/g, "\\%");
}

function beginMarker(cwd: string): string {
  return `# >>> pi-schedule-prompt ${cwd} (managed: rewritten from .pi/schedule-prompts.json) >>>`;
}
function endMarker(cwd: string): string {
  return `# <<< pi-schedule-prompt ${cwd} <<<`;
}

/** Everything a crontab line needs to start the runner under cron's bare environment. */
export interface RunnerInvocation {
  /** Node binary (absolute where possible — cron's PATH is /usr/bin:/bin). */
  node: string;
  /** Absolute path of cron-run.ts. */
  runner: string;
  /** PATH captured from pi, so `bash -c <prompt>` finds the same tools it did under pi (saved to the env sidecar). */
  pathEnv: string;
}

export const RUNNER_PATH = fileURLToPath(new URL("./cron-run.ts", import.meta.url));

export function defaultRunnerInvocation(): RunnerInvocation {
  const exe = path.basename(process.execPath).toLowerCase();
  // Inside a compiled pi (bun) binary execPath is pi itself, not node.
  const node = exe === "node" || exe === "node.exe" ? process.execPath : "node";
  return {
    node,
    runner: process.env.PI_SCHEDULE_CRON_RUNNER || RUNNER_PATH,
    pathEnv: process.env.PATH || "/usr/local/bin:/usr/bin:/bin",
  };
}

/** The runner's own stdout/stderr go here instead of cron mailing them into the void. */
export const CRON_LOG_RELATIVE = path.join(".pi", "schedule-prompts-cron.log");

export function cronLogPath(cwd: string): string {
  return path.join(cwd, CRON_LOG_RELATIVE);
}

/** Debian's cron (3.0pl1) silently mangles commands past 1000 characters. */
const MAX_CRON_LINE = 990;

/**
 * The runner command for one job, as it appears after the schedule fields.
 * `cd` first so the workspace path appears once — line length is precious.
 */
export function runnerCommand(cwd: string, jobId: string, inv: RunnerInvocation, extraArgs: string[] = []): string {
  return [
    "cd",
    shQuote(cwd),
    "&&",
    shQuote(inv.node),
    "--disable-warning=MODULE_TYPELESS_PACKAGE_JSON",
    shQuote(inv.runner),
    ".",
    shQuote(jobId),
    ...extraArgs.map(shQuote),
    ">>",
    CRON_LOG_RELATIVE,
    "2>&1",
  ].join(" ");
}

/**
 * Render this workspace's managed block. Returns "" when there is nothing to
 * install, and reports jobs whose schedule cron cannot express.
 */
export function renderCronBlock(
  cwd: string,
  jobs: readonly CronJob[],
  inv: RunnerInvocation
): { block: string; skipped: Array<{ job: CronJob; error: string }> } {
  const lines: string[] = [];
  const skipped: Array<{ job: CronJob; error: string }> = [];
  for (const job of jobs) {
    if (!job.command || !job.enabled || job.nasId) continue;
    const sched = toCrontabSchedule(job);
    if ("error" in sched) {
      skipped.push({ job, error: sched.error });
      continue;
    }
    const entry = `${sched.expr} ${escapeCronPercent(runnerCommand(cwd, job.id, inv))}`;
    if (entry.length > MAX_CRON_LINE) {
      skipped.push({
        job,
        error: `crontab line would be ${entry.length} chars (cron's limit is ~1000); the workspace or runner path is too long`,
      });
      continue;
    }
    const label = `${job.name}`.replace(/[\r\n]+/g, " ");
    lines.push(`# job ${job.id}: ${label}`);
    lines.push(entry);
  }
  if (lines.length === 0) return { block: "", skipped };
  return { block: [beginMarker(cwd), ...lines, endMarker(cwd)].join("\n"), skipped };
}

/** Replace (or add, or remove) this workspace's block in a full crontab text. */
export function replaceCronBlock(crontab: string, cwd: string, block: string): string {
  const begin = beginMarker(cwd);
  const end = endMarker(cwd);
  const lines = crontab.split("\n");
  const out: string[] = [];
  let inBlock = false;
  let inserted = false;
  for (const line of lines) {
    if (!inBlock && line === begin) {
      inBlock = true;
      if (block && !inserted) {
        out.push(block);
        inserted = true;
      }
      continue;
    }
    if (inBlock) {
      if (line === end) inBlock = false;
      continue;
    }
    out.push(line);
  }
  let text = out.join("\n");
  if (block && !inserted) {
    text = text.replace(/\n*$/, "");
    text = text ? `${text}\n${block}\n` : `${block}\n`;
  }
  // crontab requires a trailing newline on the last entry.
  if (text && !text.endsWith("\n")) text += "\n";
  return text;
}

/**
 * Bring this workspace's crontab block in line with its stored jobs. Writes only
 * when the block actually changed, so multiple pi clients on one workspace (and
 * the runner, after a once-job completes) can all call it freely.
 */
export function syncCrontab(
  cwd: string,
  jobs: readonly CronJob[],
  opts: { io?: CrontabIO; invocation?: RunnerInvocation } = {}
): { changed: boolean; skipped: Array<{ job: CronJob; error: string }> } {
  const io = opts.io ?? defaultCrontab();
  const inv = opts.invocation ?? defaultRunnerInvocation();
  const { block, skipped } = renderCronBlock(cwd, jobs, inv);
  if (block) io.saveRunnerEnv(cwd, { PATH: inv.pathEnv });
  const current = io.read();
  const next = replaceCronBlock(current, cwd, block);
  if (next === current || (next === "" && current.trim() === "")) return { changed: false, skipped };
  io.write(next);
  return { changed: true, skipped };
}

// ---------------------------------------------------------------------------
// Run output
// ---------------------------------------------------------------------------

/**
 * Format command-mode run output for run history (`/schedule-prompt replay`).
 * Plain bash stdout/stderr — no JSON parsing or message reconstruction.
 */
export function formatCommandRunOutput(
  stdout: string,
  stderr: string,
  code: number | null,
  killed: boolean,
  durationS: number
): string {
  const header = `[exit=${code ?? "?"} killed=${killed} duration=${durationS}s]`;
  const sections: string[] = [header];
  const out = stdout.replace(/\s+$/, "");
  const err = stderr.replace(/\s+$/, "");
  if (out) sections.push(`[stdout]\n${out}`);
  if (err) sections.push(`[stderr]\n${err}`);
  if (!out && !err) sections.push("(no output)");
  return sections.join("\n");
}

/**
 * What the runner pipes (as one JSON object) to the job's notify hook. The hook
 * decides how to surface it; pi-signal-messenger posts it to `context`.
 */
export interface CommandRunNotification {
  event?: "failed" | "gave-up" | "recovered" | "missed" | "notify-failed";
  attempt?: number;
  maxAttempts?: number;
  willRetry?: boolean;
  retryInMs?: number;
  cwd?: string;
  schedule?: string;
  /** RPC context the job was created from (Signal DM phone / group id). */
  context?: string;
  jobId: string;
  jobName: string;
  status: "success" | "error";
  exitCode: number | null;
  killed: boolean;
  stdout: string;
  stderr: string;
  startTime: string;
  endTime: string;
}
