#!/usr/bin/env -S node --disable-warning=MODULE_TYPELESS_PACKAGE_JSON
/**
 * cron-run — executes one command job (`command: true`) on behalf of the user's
 * crontab. Not part of the extension's runtime: cron starts it, pi is not
 * involved, and it works whether or not any pi process is running.
 *
 *   cron-run.ts <cwd> <jobId> [--now]       (crontab entries pass `.` after a `cd`)
 *
 * `<cwd>` is the workspace whose `.pi/schedule-prompts.json` holds the job; the
 * command runs there, as it did under pi. `--now` skips the "is this fire due"
 * gate (used by `/schedule-prompt retry` and by pi's catch-up of a missed
 * guaranteed once-job).
 *
 * What it does, in order:
 *   1. Re-read the job. Gone, disabled, or no longer a command job → re-sync the
 *      crontab (dropping the stale entry) and exit.
 *   2. Skip if another runner still holds the job (live `runnerPid`).
 *   3. Gate the fire (once-job date/year check, gated-interval period check).
 *   4. `bash -c <prompt>` with the job's identity in PI_SCHEDULE_* env vars.
 *   5. Record the run in run history, update lastRun/lastStatus/runCount.
 *   6. Deliver output to the job hook and route failure events to the configured hook.
 *   7. Once-jobs are removed on success; guaranteed failures retry every 10 min, up to 6 attempts by default.
 *
 * Node runs this file directly with type stripping (Node >= 23.6), which is why
 * its relative imports carry the `.ts` extension and why the modules it imports
 * must themselves only have type-only relative imports.
 */
import { spawn } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import { pathToFileURL } from "node:url";
import { CronStorage } from "./storage.ts";
import { execSubprocess, type ExecFn } from "./exec.ts";
import {
  CRON_MAX_ATTEMPTS,
  CRON_RETRY_DELAY_MS,
  defaultCrontab,
  formatCommandRunOutput,
  isCronFireDue,
  loadRunnerEnv,
  nextCronFire,
  syncCrontab,
  type CommandRunNotification,
  type CrontabIO,
  type RunnerInvocation,
} from "./cron.ts";
import type { CronJob } from "./types.js";

/** Hard ceiling on one command run, same as the in-pi subprocess cap. */
const COMMAND_TIMEOUT_MS = 2 * 60 * 60 * 1000;
/** Captured output cap (chars) while running. */
const MAX_CAPTURE_CHARS = 16 * 1024 * 1024;
/** Run-history output cap; the tail is what matters for a failed command. */
const RECORD_MAX_CHARS = 256 * 1024;
/** How long a notify hook gets before it is killed. */
const NOTIFY_TIMEOUT_MS = 2 * 60 * 1000;

export type CronRunOutcome =
  | "stale" // job gone/disabled/not a command job; crontab re-synced
  | "busy" // another runner holds the job
  | "not-due" // gated fire that doesn't count
  | "missed" // late once-job, not guaranteed: marked failed instead of run
  | "success"
  | "error";

type NotifyOutcome = number | "timeout" | "spawn-error" | NodeJS.Signals;
export type NotifyFn = (command: string, payload: CommandRunNotification) => Promise<NotifyOutcome>;

export interface CronRunDeps {
  exec?: ExecFn;
  crontab?: CrontabIO;
  invocation?: RunnerInvocation;
  notify?: NotifyFn;
  failureCommand?: string;
  now?: () => Date;
  sleep?: (ms: number) => Promise<void>;
  isPidAlive?: (pid: number) => boolean;
  log?: (msg: string) => void;
}

/**
 * Whether `pid` is a live cron-run process. A runner killed mid-retry (reboot,
 * OOM) leaves its pid on the job; once the OS recycles that pid for something
 * else, a bare liveness check would block the job forever. Where /proc exists,
 * confirm the process really is a runner.
 */
function defaultIsPidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code !== "EPERM") return false;
  }
  try {
    return fs.readFileSync(`/proc/${pid}/cmdline`, "utf-8").includes("cron-run");
  } catch {
    return true; // no /proc (macOS): liveness is all we can know
  }
}

/** Pipe the notification to the hook via `bash -c`, JSON on stdin. Never throws. */
export const runNotifyHook: NotifyFn = (command, payload) =>
  new Promise<NotifyOutcome>((resolve) => {
    try {
      const child = spawn("bash", ["-c", command], { stdio: ["pipe", "inherit", "inherit"] });
      let timedOut = false;
      const timer = setTimeout(() => {
        timedOut = true;
        child.kill("SIGKILL");
      }, NOTIFY_TIMEOUT_MS);
      child.once("error", (err) => {
        clearTimeout(timer);
        console.error(`[cron-run] notify hook failed to start: ${err.message}`);
        resolve("spawn-error");
      });
      child.once("close", (code, signal) => {
        clearTimeout(timer);
        resolve(timedOut ? "timeout" : code ?? signal ?? "spawn-error");
      });
      child.stdin.on("error", () => {});
      child.stdin.end(JSON.stringify(payload));
    } catch (err) {
      console.error(`[cron-run] notify hook threw: ${(err as Error).message}`);
      resolve("spawn-error");
    }
  });

function configuredMaxAttempts(raw: string | undefined): number {
  const value = Number(raw);
  return raw && /^\d+$/.test(raw) && Number.isSafeInteger(value) && value > 0 ? value : CRON_MAX_ATTEMPTS;
}

function capTail(text: string, max: number): string {
  if (text.length <= max) return text;
  return `[... ${text.length - max} earlier chars dropped ...]\n${text.slice(text.length - max)}`;
}

export async function runCronJob(
  cwd: string,
  jobId: string,
  opts: { force?: boolean } = {},
  deps: CronRunDeps = {}
): Promise<CronRunOutcome> {
  const exec = deps.exec ?? execSubprocess;
  const crontab = deps.crontab ?? defaultCrontab();
  const notify = deps.notify ?? runNotifyHook;
  const failureCommand = deps.failureCommand ?? process.env.PI_SCHEDULE_FAILURE_COMMAND;
  const guaranteedCap = configuredMaxAttempts(process.env.PI_SCHEDULE_MAX_ATTEMPTS);
  const now = deps.now ?? (() => new Date());
  const sleep = deps.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  const isPidAlive = deps.isPidAlive ?? defaultIsPidAlive;
  const log = deps.log ?? ((msg: string) => console.log(`[${new Date().toISOString()}] [cron-run] ${msg}`));

  const storage = new CronStorage(cwd);
  // Cron starts us with PATH=/usr/bin:/bin; restore the PATH pi had when it
  // installed the entry, so the command finds the same tools it did under pi.
  const savedEnv = loadRunnerEnv(storage.getCwd());
  if (savedEnv) process.env.PATH = savedEnv.PATH;
  const resync = () => {
    try {
      syncCrontab(storage.getCwd(), storage.getAllJobs(), { io: crontab, invocation: deps.invocation });
    } catch (err) {
      log(`crontab re-sync failed: ${(err as Error).message}`);
    }
  };

  async function report(job: CronJob, payload: CommandRunNotification) {
    if (job.notifyCommand) {
      const outcome = await notify(job.notifyCommand, payload);
      if (outcome === 0) return;
      log(`job "${job.name}" notify hook failed: ${outcome}`);
      payload = { ...payload, event: "notify-failed" };
    }
    if (payload.event && failureCommand) {
      const outcome = await notify(failureCommand, payload);
      if (outcome !== 0) log(`job "${job.name}" failure hook failed: ${outcome}`);
    }
  }

  let job = storage.getJob(jobId);
  // `--now` (an explicit retry) runs a disabled job too, like runJobNow always has.
  if (!job || !job.command || job.nasId || (!job.enabled && !opts.force)) {
    log(`job ${jobId} is gone, disabled, on the NAS, or not a command job — dropping its crontab entry`);
    resync();
    return "stale";
  }

  if (job.runnerPid && job.runnerPid !== process.pid && isPidAlive(job.runnerPid)) {
    log(`job "${job.name}" (${jobId}) still held by runner pid ${job.runnerPid} — skipping this fire`);
    return "busy";
  }

  if (!opts.force) {
    const due = isCronFireDue(job, now());
    if (due === "not-due") return "not-due";
    if (due === "late" && !job.guaranteed) {
      log(`once-job "${job.name}" (${jobId}) fired too late (${job.schedule}) — marking missed`);
      const timestamp = now().toISOString();
      storage.updateJob(jobId, { enabled: false, lastStatus: "error", lastRun: timestamp });
      resync();
      await report(job, {
        event: "missed",
        context: job.targetContext,
        jobId,
        jobName: job.name,
        cwd: storage.getCwd(),
        schedule: job.schedule,
        status: "error",
        exitCode: null,
        killed: false,
        stdout: "",
        stderr: "",
        startTime: timestamp,
        endTime: timestamp,
      });
      return "missed";
    }
  }

  const maxAttempts = job.guaranteed ? guaranteedCap : 1;
  for (let attempt = 1; ; attempt++) {
    const status = await runOnce(job, attempt);
    if (status === "success" || attempt === maxAttempts) return status;

    // Guaranteed and failed: hold the job (live runnerPid keeps cron fires from
    // starting a parallel run) and try again in 10 minutes, re-reading the job so
    // a remove/disable/edit in the meantime is honoured.
    log(`job "${job.name}" (${jobId}) failed; guaranteed — retrying in ${CRON_RETRY_DELAY_MS / 60_000}m`);
    await sleep(CRON_RETRY_DELAY_MS);
    const fresh = storage.getJob(jobId);
    if (!fresh || !fresh.enabled || !fresh.command || !fresh.guaranteed) {
      if (fresh) storage.updateJob(jobId, { runnerPid: undefined });
      return "error";
    }
    job = fresh;
  }

  async function runOnce(job: CronJob, attempt: number): Promise<"success" | "error"> {
    const startTime = now().toISOString();
    storage.updateJob(job.id, { lastStatus: "running", runnerPid: process.pid, runStartedAt: startTime });

    process.env.PI_SCHEDULE_JOB_ID = job.id;
    process.env.PI_SCHEDULE_JOB_NAME = job.name;
    if (job.targetContext) process.env.PI_SCHEDULE_TARGET_CONTEXT = job.targetContext;
    else delete process.env.PI_SCHEDULE_TARGET_CONTEXT;

    const startMs = Date.now();
    const result = await exec("bash", ["-c", job.prompt], {
      cwd: storage.getCwd(),
      timeout: COMMAND_TIMEOUT_MS,
      maxBuffer: MAX_CAPTURE_CHARS,
      killGroup: true,
    });
    // Killed from outside (OOM killer, `kill`, ...): exec reports code 0 for that,
    // which must not pass for success. Use the shell's 128+n and say what happened.
    if (result.signal) {
      result.code = 128 + os.constants.signals[result.signal];
      result.stderr = `${result.stderr.replace(/\s+$/, "")}\n[command was killed by ${result.signal}]`.trimStart();
    }
    const durationS = Math.round((Date.now() - startMs) / 1000);
    const status: "success" | "error" = result.code === 0 && !result.killed ? "success" : "error";
    const output = formatCommandRunOutput(result.stdout, result.stderr, result.code, result.killed, durationS);
    const endTime = now().toISOString();
    log(`job "${job.name}" (${job.id}) finished: ${status} (exit=${result.code} killed=${result.killed} ${durationS}s)`);

    storage.addRunRecord({
      jobId: job.id,
      jobName: job.name,
      jobPrompt: job.prompt,
      schedule: job.schedule,
      jobType: job.type,
      startTime,
      endTime,
      output: capTail(output, RECORD_MAX_CHARS),
      status,
    });

    const willRetry = status === "error" && attempt < maxAttempts;
    const gaveUp = status === "error" && !!job.guaranteed && !willRetry;
    if (job.type === "once" && !willRetry && !gaveUp) {
      storage.removeJob(job.id);
      resync();
    } else {
      const after = storage.getJob(job.id) ?? job;
      const disableOnce = job.type === "once" && gaveUp;
      storage.updateJob(job.id, {
        ...(disableOnce ? { enabled: false } : {}),
        lastRun: startTime,
        lastStatus: status,
        runCount: (after.runCount ?? 0) + 1,
        nextRun: disableOnce ? undefined : nextCronFire({ ...after, lastRun: startTime }, now())?.toISOString(),
        // Keep holding the job while a guaranteed retry is pending.
        runnerPid: willRetry ? process.pid : undefined,
        runStartedAt: undefined,
      });
      if (disableOnce) resync();
    }

    // A recovery is worth reporting even if this attempt produced no output.
    const stdout = result.stdout.replace(/\s+$/, "");
    const stderr = result.stderr.replace(/\s+$/, "");
    let event: CommandRunNotification["event"];
    if (gaveUp) event = "gave-up";
    else if (status === "error" && attempt === 1) event = "failed";
    else if (status === "success" && attempt > 1) event = "recovered";

    if (event || (status === "success" && job.notifyCommand && (stdout || stderr))) {
      await report(job, {
        event,
        attempt,
        maxAttempts,
        willRetry,
        cwd: storage.getCwd(),
        retryInMs: willRetry ? CRON_RETRY_DELAY_MS : undefined,
        context: job.targetContext,
        jobId: job.id,
        jobName: job.name,
        status,
        exitCode: result.code,
        killed: result.killed,
        stdout: capTail(stdout, RECORD_MAX_CHARS),
        stderr: capTail(stderr, RECORD_MAX_CHARS),
        startTime,
        endTime,
      });
    }
    return status;
  }
}

async function main(argv: string[]): Promise<number> {
  const force = argv.includes("--now");
  const positional = argv.filter((a) => !a.startsWith("--"));
  if (positional.length !== 2) {
    process.stderr.write("usage: cron-run.ts <cwd> <jobId> [--now]\n");
    return 2;
  }
  const [cwd, jobId] = positional;
  const outcome = await runCronJob(cwd, jobId, { force });
  return outcome === "error" ? 1 : 0;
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
