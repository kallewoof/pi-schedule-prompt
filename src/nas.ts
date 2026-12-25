/**
 * Plain reminders as scheduled messages on the NAS.
 *
 * A command job that only echoes a literal text needs nothing from this machine,
 * so EquiLiberate's scheduled-messages API on the NAS can deliver it even while
 * the desktop is off. The scheduling tool decides that, not the agent: see
 * `bareEchoText` and `plan`. Such a job stays in our storage, marked with `nasId`,
 * and has no crontab entry.
 *
 * Active only when EQUILIBERATE_URL is set. A refusal by the NAS is an error for
 * the caller, never a reason to use the local crontab instead.
 */

import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { CronJob } from "./types.js";

/** Base URL of the EquiLiberate server. */
export const URL_ENV = "EQUILIBERATE_URL";
/** Family token. It can manage messages to groups only. */
export const FAMILY_TOKEN_ENV = "AGENT_TOKEN";
/** Where the personal grants are, see `grantFor`. */
export const GRANT_FILE_ENV = "PI_SCHEDULE_NAS_GRANT_FILE";

/** The NAS reads cron expressions in this time zone. */
const NAS_TIME_ZONE = "Asia/Tokyo";
const REQUEST_TIMEOUT_MS = 15_000;
const MAX_ERROR_CHARS = 500;

// ---------------------------------------------------------------------------
// What can go there
// ---------------------------------------------------------------------------

/**
 * The text a command prints if it is exactly `echo` with literal arguments, else
 * undefined. Anything the shell might treat specially makes it undefined, even
 * where bash would happen to print it as it is.
 */
export function bareEchoText(command: string): string | undefined {
  const rest = /^echo[ \t]+([^]*)$/.exec(command.trim())?.[1];
  if (!rest) return undefined;
  const words: string[] = [];
  let word: string | undefined;
  for (let i = 0; i < rest.length; i++) {
    const c = rest[i]!;
    if (c === "'" || c === '"') {
      const end = rest.indexOf(c, i + 1);
      if (end === -1) return undefined;
      const quoted = rest.slice(i + 1, end);
      if (c === '"' && /[$`\\]/.test(quoted)) return undefined;
      word = (word ?? "") + quoted;
      i = end;
    } else if (c === " " || c === "\t") {
      if (word !== undefined) words.push(word);
      word = undefined;
    } else if (/[\s$`\\|&;<>(){}[\]*?~#!=^]/.test(c)) {
      return undefined;
    } else {
      word = (word ?? "") + c;
    }
  }
  if (word !== undefined) words.push(word);
  // `-n` and `-e` are options, not text.
  if (words[0]?.startsWith("-")) return undefined;
  const text = words.join(" ");
  return text.trim() ? text : undefined;
}

type Schedule = { cron: string } | { at: string };

function nasSchedule(job: CronJob): Schedule | { reason: string } {
  if (job.type === "once") return { at: job.schedule };
  if (job.type === "interval") return { reason: "the NAS has no interval schedules" };
  const zone = Intl.DateTimeFormat().resolvedOptions().timeZone;
  if (zone !== NAS_TIME_ZONE) return { reason: `the schedule is in ${zone} time, the NAS uses ${NAS_TIME_ZONE}` };
  const fields = job.schedule.trim().split(/\s+/);
  if (fields.length === 5) return { cron: ["0", ...fields].join(" ") };
  if (fields.length === 6) return { cron: fields.join(" ") };
  return { reason: "the NAS takes cron expressions with 5 or 6 fields only" };
}

/**
 * Signal recipient of a chat, or undefined when `context` is not a Signal chat.
 * pi-signal-messenger names a group's context after its id, in base64url without
 * padding (its `contextToSignalRecipient` is the counterpart of this).
 */
export function recipientOf(context: string | undefined): string | undefined {
  if (!context) return undefined;
  if (/^\+\d+$/.test(context)) return context;
  if (!/^[A-Za-z0-9_-]{43}$/.test(context)) return undefined;
  const groupId = `${context.replace(/-/g, "+").replace(/_/g, "/")}=`;
  return `group.${Buffer.from(groupId).toString("base64")}`;
}

// ---------------------------------------------------------------------------
// Credentials
// ---------------------------------------------------------------------------

function grantFile(): string {
  return process.env[GRANT_FILE_ENV] || path.join(os.homedir(), ".config", "pi-schedule-prompt", "nas-grant.json");
}

/**
 * The personal grant for `recipient`. The file holds one, `{"recipient": "+<number>",
 * "token": "…"}`, or a list of them; each allows messages to that one number. They
 * are in a file of their own and not in the environment, which every chat's pi and
 * every command it runs inherits.
 */
function grantFor(recipient: string): string | undefined {
  const file = grantFile();
  let text: string;
  try {
    const mode = fs.statSync(file).mode & 0o777;
    if (mode & 0o077) {
      throw new Error(`${file} can be read by other users (mode ${mode.toString(8)}). Run: chmod 600 ${file}`);
    }
    text = fs.readFileSync(file, "utf-8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
    throw error;
  }
  let grants: Array<{ recipient?: unknown; token?: unknown } | null> = [null];
  try {
    grants = [JSON.parse(text)].flat();
  } catch {
    // The parser's message quotes the file, which holds secrets.
  }
  if (!grants.every((grant) => typeof grant?.recipient === "string" && typeof grant.token === "string" && grant.token)) {
    throw new Error(`${file} must contain {"recipient": "+<number>", "token": "<token>"}, or a list of these`);
  }
  return grants.find((grant) => grant!.recipient === recipient)?.token as string | undefined;
}

/**
 * The token for messages to `recipient`. A personal grant is used only for its
 * own number and only from that very chat (`caller`), so nothing done in a group
 * can make use of it.
 */
function tokenFor(recipient: string, caller: string | undefined): { token: string } | { reason: string } {
  if (recipient.startsWith("group.")) {
    const token = process.env[FAMILY_TOKEN_ENV];
    if (!token) throw new Error(`${FAMILY_TOKEN_ENV} is not set, so the NAS cannot be used for this group`);
    return { token };
  }
  if (caller !== recipient) return { reason: "it belongs to a private chat and can only be managed from there" };
  const token = grantFor(recipient);
  return token ? { token } : { reason: "there is no NAS credential for this private chat" };
}

// ---------------------------------------------------------------------------
// API
// ---------------------------------------------------------------------------

async function request(method: "POST" | "DELETE", route: string, token: string, body?: object): Promise<Response> {
  const url = `${process.env[URL_ENV]!.replace(/\/+$/, "")}/api/scheduled-messages${route}`;
  try {
    return await fetch(url, {
      method,
      headers: { Authorization: `Bearer ${token}`, ...(body && { "Content-Type": "application/json" }) },
      body: body && JSON.stringify(body),
      redirect: "error", // never carry the token to another address
      signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
    });
  } catch (error) {
    const { message, cause } = error as Error & { cause?: { code?: string; message?: string } };
    throw new Error(`The NAS did not answer (${cause?.code ?? cause?.message ?? message}). Nothing was changed there as far as known.`);
  }
}

async function refusal(response: Response, token: string): Promise<Error> {
  let text = (await response.text().catch(() => "")).trim();
  try {
    const { code, message } = JSON.parse(text).error;
    if (code && message) text = `${code}: ${message}`;
  } catch {
    // Not from the API itself, e.g. a proxy's error page: report it as it is.
  }
  text = text.replaceAll(token, "[token]").slice(0, MAX_ERROR_CHARS);
  return new Error(`The NAS refused it: HTTP ${response.status} ${text}`.trim());
}

// ---------------------------------------------------------------------------
// Jobs
// ---------------------------------------------------------------------------

export function isNasConfigured(): boolean {
  return Boolean(process.env[URL_ENV]);
}

type Plan = { nas: { token: string; body: object } } | { reason: string };

/** Whether `job` goes to the NAS, and if not, why. */
export function plan(job: CronJob, caller: string | undefined): Plan {
  const text = job.command ? bareEchoText(job.prompt) : undefined;
  if (text === undefined) return { reason: "it is not a plain echo of a literal text" };
  const recipient = recipientOf(job.targetContext);
  if (!recipient) return { reason: "it was not created in a Signal chat" };
  const schedule = nasSchedule(job);
  if ("reason" in schedule) return schedule;
  const credential = tokenFor(recipient, caller);
  if ("reason" in credential) return credential;
  return { nas: { token: credential.token, body: { schedule, text, recipient, source: job.id } } };
}

export type Placement = {
  /** Id of the message on the NAS; undefined when the job is not there. Store it on the job. */
  nasId?: string;
  /** Why a command job is not on the NAS. */
  reason?: string;
  /** The message was to be deleted, but the NAS did not have it. */
  alreadyGone?: boolean;
};

/**
 * Bring the NAS in line with a job that is about to change from `previous` to
 * `next` (undefined: does not exist). Call it before writing to storage, and leave
 * storage alone when it throws. `caller` is the chat the change is made from.
 */
export async function placeJob(
  previous: CronJob | undefined,
  next: CronJob | undefined,
  caller: string | undefined
): Promise<Placement> {
  if (!isNasConfigured()) {
    if (previous?.nasId) throw new Error(`"${previous.name}" is on the NAS, but ${URL_ENV} is not set here`);
    return {};
  }
  let reason: string | undefined;
  if (next?.enabled && next.command) {
    const planned = plan(next, caller);
    if ("nas" in planned) {
      const { token, body } = planned.nas;
      const response = await request("POST", "", token, body);
      if (!response.ok) throw await refusal(response, token);
      const id = ((await response.json().catch(() => null)) as { id?: unknown } | null)?.id;
      if (id === undefined || id === null) throw new Error("The NAS accepted the message but returned no id");
      return { nasId: String(id) };
    }
    reason = planned.reason;
  }
  const alreadyGone = previous?.nasId ? !(await deleteMessage(previous, caller)) : undefined;
  return { reason, alreadyGone };
}

/** False when the NAS did not have the message. */
async function deleteMessage(job: CronJob, caller: string | undefined): Promise<boolean> {
  const credential = tokenFor(recipientOf(job.targetContext) ?? "", caller);
  if ("reason" in credential) throw new Error(`"${job.name}" is on the NAS: ${credential.reason}`);
  const response = await request("DELETE", `/${encodeURIComponent(job.nasId!)}`, credential.token);
  if (!response.ok && response.status !== 404) throw await refusal(response, credential.token);
  return response.ok;
}

/** After an outage the NAS still sends messages that are up to 2 hours late. */
const SENT_FOR_SURE_MS = 3 * 60 * 60_000;

/**
 * Whether this is a one-time message that the NAS is done with. It stays listed
 * there until it is deleted.
 */
export function isSentByNas(job: CronJob, now = new Date()): boolean {
  return (
    job.nasId !== undefined && job.type === "once" && new Date(job.schedule).getTime() + SENT_FOR_SURE_MS < now.getTime()
  );
}
