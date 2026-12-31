import { spawn } from "child_process";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { Cron } from "croner";
import type { ExtensionAPI } from "@mariozechner/pi-coding-agent";
import type { CronJob, CronChangeEvent, RunOutputBlock, RunRecord, SessionShutdownReason } from "./types.js";
import type { CronStorage } from "./storage.js";
import { execSubprocess, resolvePiInvocation, type ExecFn } from "./exec.js";
import {
  ceilToMinute,
  defaultCrontab,
  defaultRunnerInvocation,
  NOTIFY_COMMAND_ENV,
  nextCronFire,
  runnerCommand,
  syncCrontab,
  type CrontabIO,
} from "./cron.js";

// Command-mode output formatting moved to cron.ts with the runner; re-exported
// for existing importers.
export { formatCommandRunOutput } from "./cron.js";

/**
 * Starts `cron-run.ts` for one job outside pi (detached), for a run pi asks for
 * explicitly — `/schedule-prompt retry`, or catching up a missed guaranteed
 * once-job — instead of waiting for cron. Injectable for tests.
 */
export type CronRunnerSpawner = (cwd: string, jobId: string) => void;

export const spawnCronRunner: CronRunnerSpawner = (cwd, jobId) => {
  const inv = defaultRunnerInvocation();
  const child = spawn(
    "/bin/sh",
    ["-c", `${runnerCommand(cwd, jobId, inv, ["--now"])}`],
    { cwd, detached: true, stdio: "ignore" }
  );
  child.on("error", (err) => console.error(`[scheduler] failed to start cron runner for ${jobId}: ${err.message}`));
  child.unref();
};

/**
 * Options accepted by `pi.sendUserMessage`. Named so the call sites can annotate
 * the object they build: a conditional spread (`...(cond ? { prefill } : {})`)
 * silently skips excess-property checking, so without the annotation a misspelled
 * or removed option would type-check and then be ignored at runtime.
 */
type SendUserMessageOptions = Parameters<ExtensionAPI["sendUserMessage"]>[1];

/**
 * Delivery options for a scheduled send.
 *
 * `deliverAs: "followUp"` is the race safety net described at the send site. A job
 * that carries a reasoning prefill additionally primes the turn: pi appends the
 * text as the opening of the model's chain of thought, which the model continues
 * instead of reasoning from scratch. The prefill travels with the message, so a
 * send that loses the race and gets queued is primed when it is delivered — the
 * job is handled the same way either way. Endpoints that cannot carry replayable
 * reasoning drop it, silently and without affecting the run: priming is an
 * optimization, never a precondition.
 *
 * Written as two whole literals rather than a conditional spread on purpose:
 * spread properties skip excess-property checking, so `...(x ? { prefil: y } : {})`
 * would type-check and then be silently ignored at runtime.
 */
function sendOptionsFor(job: CronJob): SendUserMessageOptions {
  return job.prefill
    ? { deliverAs: "followUp", prefill: { thinking: job.prefill } }
    : { deliverAs: "followUp" };
}

/** The longest timeout Node supports, about 25 days. */
const MAX_TIMEOUT_MS = 2 ** 31 - 1;

const GUARANTEED_RETRY_DELAY_MS = 10 * 60 * 1000;
const DEDICATED_JOB_TIMEOUT_MS = 2 * 60 * 60 * 1000;
const DEDICATED_JOB_TIMEOUT_MIN = DEDICATED_JOB_TIMEOUT_MS / 60_000;

/**
 * maxBuffer cap per stdout/stderr stream for subprocess jobs (see
 * `ExecResult.truncated`). Passed explicitly to `execSubprocess`, and rendered to
 * the user by `detectFailureHint`, so this is the authoritative value — not just
 * a description of someone else's default.
 */
const SUBPROCESS_MAX_OUTPUT_MB = 256;
const SUBPROCESS_MAX_OUTPUT_CHARS = SUBPROCESS_MAX_OUTPUT_MB * 1024 * 1024;
/** How close to the real timeout a kill still counts as "the timeout" (kill+drain slack). */
const TIMEOUT_PROXIMITY_TOLERANCE_S = 60;
/** Tail-snippet caps for "what was the agent doing right before it got killed". */
const TAIL_MAX_LINES = 3;
const TAIL_MAX_BYTES = 500;

/**
 * Ceiling on a stored run's rendered output (flat string and structured blocks
 * alike). Keeps `.pi/schedule-prompts.json` bounded: a runaway agent can emit
 * multi-MB thinking traces per run, and run history retains several records.
 *
 * Worst-case storage is `RUN_OUTPUT_MAX_BYTES × MAX_RUN_HISTORY (10) × 2`
 * (`output` and `blocks` hold the same transcript in two shapes) ≈ 5 MB, which
 * the atomic whole-file rewrite handles fine. The previous 64 KB was tight
 * enough that an ordinary hour-long standalone run — thinking blocks and tool
 * results included — overflowed it, so a report that read as "not that long"
 * still came back elided.
 */
export const RUN_OUTPUT_MAX_BYTES = 256 * 1024;

/**
 * When a run exceeds `RUN_OUTPUT_MAX_BYTES`, what fraction of the budget is
 * reserved for the *end* of the transcript.
 *
 * A head-only cap is actively wrong for the standalone/report case: a job that
 * runs long enough to overflow is precisely the one whose conclusion — the final
 * assistant summary, the results the report exists to deliver — sits at the very
 * end. Dropping the tail throws away the payload and keeps the setup. So we keep
 * both ends and elide the middle, weighted toward the tail.
 */
const OUTPUT_TAIL_BUDGET_FRACTION = 0.6;

/**
 * How long a job may legitimately sit at `lastStatus === "running"` before a
 * startup recovery pass treats it as a crashed run. Sized just past the longest
 * a real run can live: a dedicated subprocess is killed at
 * `DEDICATED_JOB_TIMEOUT_MS` (plus watchdog slack), and a main-session send
 * transitions out of "running" far sooner. Used only as a pid-recycling backstop
 * in `recoverStaleRunningJobs` — the primary signal is `runnerPid` liveness.
 */
const STALE_RUNNING_MS = DEDICATED_JOB_TIMEOUT_MS + 5 * 60 * 1000;

/**
 * Stale-slot watchdog: how often to sweep the host-wide subprocess slot, and
 * how old an in-flight entry may get before it's treated as leaked and evicted.
 *
 * `executeDedicatedJob` clears its in-flight entry in a
 * `finally`, so a normally-settling `exec` always frees the slot. But if the
 * awaited `exec` never settles (hung child, ineffective `timeout`), the entry
 * leaks and `isSubprocessSlotBusy()` stays true forever — every later command/
 * dedicated job then queues and never dispatches. The sweep guarantees the slot
 * is recoverable. The stale threshold sits just past the exec timeout so a
 * healthy run's own timeout fires first; the watchdog only catches true leaks.
 */
const SUBPROCESS_SWEEP_MS = 60 * 1000;
const SUBPROCESS_STALE_MS = DEDICATED_JOB_TIMEOUT_MS + 2 * 60 * 1000;

/**
 * Segregated session dir for dedicated subprocesses. Keeps them out of the
 * default `~/.pi/agent/sessions/<cwd>/` selector while still leaving a session
 * file on disk for post-mortem inspection if a dedicated run crashes.
 */
const DEDICATED_SESSION_DIR = path.join(os.homedir(), ".pi", "agent", "schedule-prompt-sessions");

/**
 * Default per-project session dir that `pi --resume` lists. Mirrors pi-mono's
 * `getDefaultSessionDirPath()` encoding (session-manager.ts: `--<cwd>--` with
 * `/`, `\`, `:` collapsed to `-`). `DEDICATED_SESSION_DIR` is a sibling of this
 * tree's `sessions/` folder, so we derive the resumable dir relative to it —
 * keeping the same hardcoded `~/.pi/agent` assumption the segregated dir already
 * makes (i.e. not honoring pi's `PI_CODING_AGENT_DIR` override, by design).
 */
export function defaultResumableSessionDir(
  cwd: string,
  sessionsRoot: string = path.join(DEDICATED_SESSION_DIR, "..", "sessions")
): string {
  const resolved = path.resolve(cwd);
  const safe = `--${resolved.replace(/^[/\\]/, "").replace(/[/\\:]/g, "-")}--`;
  return path.join(sessionsRoot, safe);
}

/**
 * Move a segregated dedicated-session file into the resumable session dir so it
 * shows up in `pi --resume` and survives run-history eviction. Idempotent:
 * returns the path to switch to (the already-promoted path when nothing to move).
 * `sessionsRoot` is injectable for tests; production uses the default.
 */
export function promoteSessionToResumable(sessionFilePath: string, cwd: string, sessionsRoot?: string): string {
  const destDir = defaultResumableSessionDir(cwd, sessionsRoot);
  const dest = path.join(destDir, path.basename(sessionFilePath));
  if (path.resolve(sessionFilePath) === path.resolve(dest)) return sessionFilePath; // already promoted
  if (fs.existsSync(dest)) return dest; // same session id already present at the destination
  fs.mkdirSync(destDir, { recursive: true });
  try {
    fs.renameSync(sessionFilePath, dest);
  } catch {
    // Cross-device rename (EXDEV) — fall back to copy + unlink.
    fs.copyFileSync(sessionFilePath, dest);
    fs.unlinkSync(sessionFilePath);
  }
  return dest;
}

/**
 * Module-scope tracking of in-flight dedicated subprocesses. Lives across
 * scheduler instances because session replacement (`/new`, `/fork`, `/resume`,
 * `/reload`) discards the old CronScheduler and constructs a new one — but the
 * subprocess started by the old scheduler is intentionally kept alive (see
 * `stop({ reason })`). Centralising here lets the new scheduler:
 *   - skip firing a job that's already running in the prior instance's promise,
 *   - report `runJobNow` as `"queued"` for such jobs,
 *   - inherit user-requested retry intents queued before the swap.
 *
 * The map carries enough metadata for `/schedule-prompt ps` to render the
 * activity even when the originating scheduler instance is gone.
 *
 * The maps are cleared only on `stop({ reason: "quit" })` (host process is
 * exiting) — at which point the abort signals are also fired.
 */
interface InFlightEntry {
  controller: AbortController;
  jobId: string;
  jobName: string;
  prompt: string;
  /** ISO timestamp of when the subprocess was launched. */
  startTime: string;
}
const inFlightDedicated = new Map<string, InFlightEntry>();
const pendingDedicatedRetriesGlobal = new Set<string>();

/**
 * Host-wide single-slot queue for dedicated subprocesses.
 *
 * Without this, two cron jobs whose schedules land on the same minute (e.g.
 * two daily routines both at 22:42) each spawn a full `pi --mode json`
 * subprocess in parallel. Two concurrent agents talking to the model
 * provider exhaust API quota and frequently produce coordinated failures
 * (timeouts, rate-limit storms) — and any shared-file outputs they touch
 * (e.g. both writing to REPORTS/YYYY-MM-DD.md) lose data via interleaved
 * read-modify-write.
 *
 * The queue is module-scope (not per-scheduler) so it survives session
 * swaps the same way `inFlightDedicated` does. `activeScheduler` is the
 * live scheduler instance that should dispatch drained items; an old
 * scheduler whose subprocess completes after a /new will route the drain
 * through the new scheduler's `pi` rather than its own stale one.
 *
 * Items are kept as jobIds (not full CronJob snapshots) because the job's
 * prompt or enabled flag may have changed in storage between enqueue and
 * dispatch — we re-read at drain time.
 */
// Command jobs used to share this queue; they now run from the system crontab
// (src/cron.ts), so the only subprocess kind left is a dedicated `pi` run.
type SubprocessKind = "dedicated";
type SubprocessQueueEntry = {
  kind: SubprocessKind;
  jobId: string;
  /**
   * Last-known snapshot, consulted **only** when the job has since vanished from
   * storage — a successful `once` job is removed on completion, yet a retry of it
   * that was requested while it ran must still be able to run. Storage stays
   * authoritative whenever the job is still there (see the jobIds-not-snapshots
   * rationale above).
   */
  snapshot?: CronJob;
};
const subprocessQueue: SubprocessQueueEntry[] = [];
let activeScheduler: CronScheduler | null = null;

function pushSubprocessEntry(entry: SubprocessQueueEntry): void {
  subprocessQueue.push(entry);
}

/**
 * True when `err` is pi-mono's "you kept a ctx across a session replacement"
 * guard (`ExtensionRuntime.invalidate()` → `assertActive()`, thrown from
 * `AgentSession.dispose()` onward for the disposed session's `pi`).
 *
 * Such a call **never reached its target**: `assertActive()` runs before the
 * action body, so `pi.exec` never spawned and `sendMessage` never queued. Callers
 * must therefore treat it as "did not run", never as "ran and failed" — recording
 * it as a failed run is what produced phantom
 * `[exit=? killed=? duration=0s] [error] This extension ctx is stale ...` reports
 * in the /schedule-prompt review queue.
 */
export function isStaleCtxError(err: unknown): boolean {
  const message = err instanceof Error ? err.message : String(err);
  return /stale after session replacement|extension ctx is stale/i.test(message);
}

function isSubprocessSlotBusy(): boolean {
  return inFlightDedicated.size > 0;
}

/** How every scheduled prompt sent into a session starts. */
const SCHEDULED_PROMPT_PREFIX =
  `This is an automated scheduled prompt. Interpret and execute the following directly — ` +
  `phrases like "remind me" mean perform the action now, not schedule another reminder:\n\n`;

/**
 * Runs sent to another context session, by job id.
 *
 * The sending instance never sees the agent events of such a run: they go to the
 * target session's extension instance. Without this, a guaranteed job stayed at
 * `lastStatus: "sent"` for ever, so the next start() took a run that had long
 * succeeded for an unconfirmed one and repeated it.
 *
 * Module-scope because every context session has its own instance (index.ts), and
 * because creating the target session starts a new scheduler that retires the
 * sender while the run is still going.
 */
interface ContextRun {
  jobId: string;
  context: string;
  prompt: string;
  startTime: string;
  sender: CronScheduler;
  /** Transcript from the scheduled prompt on. Empty until the target session has run it. */
  messages: unknown[];
}
const contextRuns = new Map<string, ContextRun>();

function hasUserMessage(messages: readonly unknown[], text: string): boolean {
  return (messages as Array<{ role?: unknown; content?: unknown }>).some(({ role, content }) => {
    if (role !== "user") return false;
    if (typeof content === "string") return content.includes(text);
    return (
      Array.isArray(content) &&
      content.some((block: { type?: unknown; text?: unknown }) => block.type === "text" && String(block.text).includes(text))
    );
  });
}

/** An agent loop ended in the context session `context` (agent_end, any instance). */
export function noteContextAgentEnd(context: string | undefined, messages: readonly unknown[]): void {
  for (const run of contextRuns.values()) {
    if (run.context !== context) continue;
    // Once the prompt has been seen, later loops of the same run (a retry, a
    // continuation) belong to it too, and the last one decides the outcome.
    if (run.messages.length > 0 || hasUserMessage(messages, SCHEDULED_PROMPT_PREFIX + run.prompt)) {
      run.messages.push(...messages);
    }
  }
}

/** The context session `context` went idle (agent_settled, any instance). */
export function noteContextSettled(context: string | undefined): void {
  for (const run of [...contextRuns.values()]) {
    if (run.context !== context || run.messages.length === 0) continue;
    contextRuns.delete(run.jobId);
    (activeScheduler ?? run.sender).finishContextRun(run);
  }
}

/** Snapshot of the global subprocess queue for `/schedule-prompt ps`. */
export function getQueuedSubprocessJobIds(): ReadonlyArray<string> {
  return subprocessQueue.map((e) => e.jobId);
}

/**
 * Test-only: wipe all module-scope subprocess state. Tests share this module
 * across cases (the in-flight maps and queue are module-scope so they can
 * survive session swaps in production), so they need an explicit reset to
 * avoid one test's leftover entries blocking another from firing.
 */
export function __resetSubprocessStateForTests(): void {
  for (const entry of inFlightDedicated.values()) entry.controller.abort();
  inFlightDedicated.clear();
  pendingDedicatedRetriesGlobal.clear();
  subprocessQueue.length = 0;
  contextRuns.clear();
  activeScheduler = null;
}

/** Snapshot of background-job activity for `/schedule-prompt ps`. */
export interface DedicatedActivity {
  inFlight: ReadonlyArray<{ jobId: string; jobName: string; prompt: string; startTime: string }>;
  queuedRetries: ReadonlyArray<string>;
}

export function getDedicatedActivity(): DedicatedActivity {
  const inFlight = Array.from(inFlightDedicated.values()).map((e) => ({
    jobId: e.jobId,
    jobName: e.jobName,
    prompt: e.prompt,
    startTime: e.startTime,
  }));
  const queuedRetries = [
    ...Array.from(pendingDedicatedRetriesGlobal),
    ...subprocessQueue.map((e) => e.jobId),
  ];
  return { inFlight, queuedRetries };
}

type DeferredAction = { type: "send"; job: CronJob } | { type: "retry"; jobId: string };

export class CronScheduler {
  private jobs = new Map<string, Cron>();
  private intervals = new Map<string, NodeJS.Timeout>();
  /**
   * Per-job `setInterval` start time (ms). For interval jobs, the timer
   * actually fires at `anchor + intervalMs`, which can differ from
   * `lastRun + intervalMs` after a missed-on-restart drop where `lastRun`
   * was never advanced. `getNextRun` consults this anchor so the displayed
   * "Next run" matches the live timer instead of a long-elapsed value.
   */
  private intervalAnchors = new Map<string, number>();
  private retries = new Map<string, NodeJS.Timeout>();
  /** Job IDs for guaranteed once-jobs that have been sent but not yet confirmed by agent_end. FIFO. */
  private pendingGuaranteedOnce: string[] = [];
  /**
   * True while a guaranteed retry is in-flight (retryLastTurn() called, waiting for agent_end).
   * Blocks new job sends so context tail stays predictable for retryLastTurn().
   */
  private retrying = false;
  private retryingJobId: string | null = null;
  /** Jobs and retries deferred while retrying=true. Processed FIFO after retry resolves. */
  private deferredActions: DeferredAction[] = [];
  /**
   * Context-targeted notifications parked because the target session was mid-turn
   * when the job finished. Delivered FIFO once the turn settles — see
   * notifyJobStatus for why sending them mid-turn loses them.
   */
  private pendingNotifications: Array<{
    job: CronJob;
    customType: string;
    text: string;
    details: Record<string, unknown>;
  }> = [];
  /**
   * True between sendUserMessage and the corresponding agent_end notification.
   * Set synchronously (before any await) in executeJobIfLeader to prevent concurrent sends
   * racing through the gate before the first one registers its in-flight state.
   */
  private sending = false;
  /**
   * The job behind `sending` when it went to another context session. The next turn
   * in our own session is then not the scheduled one, and must not confirm it.
   */
  private contextSendJobId: string | null = null;
  /**
   * False when the host has no context sessions to route to (anything but RPC
   * mode). It cannot be detected from `pi`, see foreignContext().
   */
  hasContextSessions = true;
  /** True while any agent turn is in progress (set by notifyAgentStart, cleared by notifyAgentEnd). */
  private agentRunning = false;
  /**
   * Whether the current (or most recent) agent turn was initiated by the scheduler.
   * Set in notifyAgentStart() based on whether sending=true at that moment.
   * Defaults to true so that notifyAgentEnd() works correctly when notifyAgentStart()
   * is not wired up (backward-compatible behaviour).
   */
  private currentTurnIsScheduled = true;
  /**
   * Fires if agent_end is never received after a send (e.g. suppressed by compaction).
   * Rescues the stuck sending flag so guaranteed jobs can be retried.
   */
  private sendingWatchdog: NodeJS.Timeout | null = null;
  private readonly SENDING_WATCHDOG_MS = 5 * 60 * 1000;
  /**
   * Epoch ms of the last turn we initiated (main-session send or retry). Used as a
   * grace window by clearGateIfStale(): a send we just issued sets sending=true
   * synchronously, but pi's isStreaming only flips true once the turn actually
   * begins streaming. Within this window pi may still report idle even though the
   * "busy" flag is legitimate, so we must not mistake it for a stuck gate.
   */
  private lastSendAt = 0;
  private readonly GATE_RECOVERY_GRACE_MS = 60 * 1000;
  /**
   * Periodic sweep that evicts leaked in-flight subprocess entries so the
   * host-wide subprocess slot can't get permanently stuck. Started in start(),
   * cleared in stop(). See SUBPROCESS_STALE_MS.
   */
  private subprocessWatchdog: NodeJS.Timeout | null = null;
  /** Tracks which job's prompt is at the tail of the agent context (last sendUserMessage). */
  private contextTailJobId: string | null = null;
  /** Which job triggered the current agent turn (for output capture). */
  private currentTurnJobId: string | null = null;
  /** When the current turn's job was fired (ISO timestamp). */
  private currentTurnStartTime: string | null = null;
  /**
   * Messages from the most recent agent_end. On modern runtimes (that emit
   * agent_settled), agent_end fires per-turn while the session is still active
   * across continuations/compaction/retry — so we only record here and let
   * notifyAgentSettled() consume these once the session is authoritatively idle.
   * Reset at agent_start so a settle without a fresh agent_end can't mis-capture
   * a prior run's transcript.
   */
  private lastTurnMessages: readonly unknown[] = [];
  /**
   * Pending setTimeout(0) handles from processNextDeferred. We defer dequeues to
   * the next macrotask so they run AFTER pi's finishRun() clears isStreaming —
   * see processNextDeferred() for details. Tracked so stop() can cancel them.
   */
  private deferralTimers = new Set<NodeJS.Timeout>();

  /**
   * True after stop() — i.e. this instance has been retired by a session swap and
   * `this.pi` is (or is about to be) a ctx pi-mono has invalidated.
   *
   * `stopped` is a *reliable* proxy for "the ctx is stale", not a heuristic:
   * pi-mono's `AgentSessionRuntime.teardownCurrent()` emits `session_shutdown`
   * (which index.ts turns into our `stop({reason})`) and only *then* calls
   * `AgentSession.dispose()` → `_extensionRunner.invalidate()`. So `stopped`
   * strictly precedes staleness, and guarding on it is the primary defense;
   * `isStaleCtxError` is only belt-and-braces for hosts that dispose without
   * shutting down first.
   *
   * Three layers enforce "a retired instance touches nothing":
   *  - L1 arm nothing: `scheduleJob`, `scheduleRetryTimer` and
   *    `processNextDeferred` refuse to create timers once stopped. stop() already
   *    drained the tracking maps, so a timer armed afterwards is unreapable — it
   *    would fire against a stale `pi` for the life of the host process.
   *  - L2 start nothing: the dispatch entry points bail, including right after
   *    the only unguarded await on the path (`acquireLeadership`'s 1s sleep).
   *  - L3 record nothing: if a stale-ctx error escapes anyway, the run is rolled
   *    back and handed to the live scheduler instead of persisted as a failure.
   */
  private stopped = false;

  private readonly storage: CronStorage;
  private readonly pi: ExtensionAPI;
  private readonly leaderPidPath: string;
  /**
   * How subprocess jobs are spawned. Deliberately NOT `pi.exec`: that is bound to
   * the session's ExtensionRuntime and throws once the session is replaced, even
   * though the child process it would spawn needs nothing from that session. See
   * src/exec.ts. Injectable so tests can supply a fake.
   */
  private readonly exec: ExecFn;
  /** The user's crontab, which executes command jobs. See src/cron.ts. */
  private readonly crontab: CrontabIO;
  private readonly spawnRunner: CronRunnerSpawner;

  constructor(
    storage: CronStorage,
    pi: ExtensionAPI,
    exec: ExecFn = execSubprocess,
    crontab: CrontabIO = defaultCrontab(),
    spawnRunner: CronRunnerSpawner = spawnCronRunner
  ) {
    this.storage = storage;
    this.pi = pi;
    this.exec = exec;
    this.crontab = crontab;
    this.spawnRunner = spawnRunner;
    this.leaderPidPath = path.join(storage.getPiDir(), "leader.pid");
  }

  start(): void {
    this.stopped = false;
    // A prior scheduler instance can still be alive with live cron timers: pi
    // fires session_start (reason "reload"/"new"/"fork"/"resume") on every
    // session swap — routine in multi-context RPC mode — and index.ts builds a
    // fresh CronScheduler each time. Nothing else stops the old one, so without
    // this its Cron timers keep firing and every job runs once per leaked
    // instance (observed as the same scheduled message delivered N times).
    // Tear the previous instance down before taking over. Pass a non-"quit"
    // reason so in-flight dedicated subprocesses survive the swap.
    if (activeScheduler && activeScheduler !== this) {
      activeScheduler.stop({ reason: "reload" });
    }
    activeScheduler = this;
    const now = new Date();
    // Recover jobs frozen at lastStatus="running" by a crashed/killed run BEFORE
    // taking the job snapshot — storage has no in-memory cache, so reads after this
    // reflect the resets and the loop below sees the recovered "error" status.
    this.recoverStaleRunningJobs(now);
    this.purgePhantomStaleCtxRuns();
    // Command jobs belong to the system crontab, not to this process: bring the
    // crontab in line with storage (this is also what migrates jobs created
    // before command jobs moved to cron) and leave them out of the timer setup.
    this.reconcileCommandJobs(now);

    for (const job of this.storage.getAllJobs()) {
      if (!job.enabled || job.command) continue;

      // Don't double-fire a dedicated job whose subprocess survived a session
      // swap and is still running in a prior scheduler instance's promise.
      // The natural cron tick (or its own pendingDedicatedRetriesGlobal hook)
      // will handle re-firing once that subprocess finishes.
      if ((job.dedicatedContext || job.standalone) && inFlightDedicated.has(job.id)) {
        if (job.type !== "once") this.scheduleJob(job);
        continue;
      }
      // Sent to another context session of this process and still running there
      // (creating that session may be what got us started): not missed.
      if (contextRuns.has(job.id)) {
        if (job.type !== "once") this.scheduleJob(job);
        continue;
      }
      if (this.isMissed(job, now)) {
        // `lastStatus === "running"` means another scheduler instance — typically
        // the parent pi that spawned us via `pi --mode json -p` — is currently
        // executing this job. The in-flight map is module-scope and doesn't
        // cross the parent/child process boundary, so the durable status is
        // the only signal we have. Firing here would dispatch a grandchild
        // subprocess; repeated recursively this OOMs the host.
        // Trade-off: a host that crashed mid-run leaves the status stuck at
        // "running" and won't auto-recover on next start — but preventing the
        // fork-bomb is worth that gap, and the user can clear the status
        // manually or it'll be reset by a successful run after a manual retry.
        if (job.lastStatus === "running") {
          if (job.type !== "once") this.scheduleJob(job);
          continue;
        }
        if (job.guaranteed) {
          // If the previous attempt errored or was sent-but-unconfirmed, route through
          // the retry timer rather than firing immediately on session_start. This prevents
          // every failed dedicated job from re-launching in parallel each /new, which can
          // overwhelm the model API and produce more failures.
          if (job.lastStatus === "error" || job.lastStatus === "sent") {
            this.scheduleRetryTimer(job.id);
            if (job.type !== "once") {
              this.scheduleJob(job);
            }
          } else {
            void this.executeJobIfLeader(job);
            if (job.type !== "once") {
              this.scheduleJob(job);
            }
          }
        } else if (job.type === "once") {
          this.storage.updateJob(job.id, {
            enabled: false,
            lastStatus: "error",
            lastRun: now.toISOString(),
          });
          this.emitChange({ type: "error", jobId: job.id, error: "Missed one-time job (not guaranteed)" });
        } else {
          // Recurring job (interval/cron): fire the missed execution once now,
          // then resume normal cadence. A non-guaranteed interval job that
          // should have fired 20h ago should run at the soonest opportunity
          // rather than wait another full cadence — otherwise pi being offline
          // silently turns a job into ~1.5x its declared interval.
          // `guaranteed` still controls in-session retry behaviour (model errors,
          // unconfirmed sends), just not the "catch up the missed tick" decision.
          void this.executeJobIfLeader(job);
          this.scheduleJob(job);
        }
      } else {
        this.scheduleJob(job);
      }
    }

    // Drain any queue entries left behind by a prior scheduler instance
    // (e.g. items enqueued in the old scheduler that hadn't dispatched yet
    // when the session swapped). Safe no-op when the queue is empty.
    this.drainSubprocessQueue();

    this.startSubprocessWatchdog();
  }

  /**
   * Recover jobs frozen at `lastStatus === "running"`.
   *
   * A run sets `"running"` synchronously and only writes a terminal status once
   * it settles. If the owning process dies first — host crash, kill, or the
   * AbortError paths in `executeDedicatedJob` that return
   * without touching storage — the job is left stuck at `"running"` forever.
   * `start()` deliberately refuses to re-fire a `"running"` job (grandchild
   * fork-bomb protection), so without this pass it never auto-recovers.
   *
   * The catch: a `"running"` job may be genuinely owned by a *live* process —
   * e.g. the parent pi that spawned this instance via `pi --mode json -p` for a
   * dedicated job. Resetting that would re-fire and resurrect the fork-bomb. The
   * global `leader.pid` can't disambiguate (it's a single value, and dedicated/
   * command jobs never write it), so we rely on the per-job `runnerPid` recorded
   * at the `"running"` transition: only reset when no live process owns the run.
   */
  private recoverStaleRunningJobs(now: Date): void {
    for (const job of this.storage.getAllJobs()) {
      if (job.lastStatus !== "running") continue;
      // Genuinely running in THIS process (a subprocess that survived a session
      // swap) — the module-scope in-flight maps are the authoritative signal.
      if (inFlightDedicated.has(job.id)) continue;
      // A recorded owner that is still alive AND a run that started within the
      // max run window means the run is genuinely in progress elsewhere (e.g. the
      // live parent pi that spawned us). runStartedAt (not lastRun, which records
      // the last *completed* run) is the true run-start; the window is a
      // pid-recycling backstop, since no real run outlives it.
      const startedMs = job.runStartedAt ? new Date(job.runStartedAt).getTime() : 0;
      const recent = now.getTime() - startedMs < STALE_RUNNING_MS;
      if (job.runnerPid != null && recent && this.isPidAlive(job.runnerPid)) continue;
      // Otherwise: no owner recorded (pre-existing stuck jobs), owner dead, or
      // overdue past any legitimate run → the run failed. Reset to "error" so
      // start()'s guaranteed-retry / missed-catch-up handling takes over.
      // runnerPid goes too: cron-run treats a live runnerPid as "this job is
      // still held", and a dead runner's pid can be recycled.
      this.storage.updateJob(job.id, { lastStatus: "error", runnerPid: undefined, runStartedAt: undefined });
      const recovered = this.storage.getJob(job.id);
      if (recovered) this.emitChange({ type: "update", job: recovered });
    }
  }

  /**
   * Drop persisted run records for runs that never actually happened.
   *
   * Before the guards above existed, a retired scheduler dispatching a subprocess
   * job would have its spawn refused by pi-mono's stale-ctx guard and then record
   * the refusal as the job's output — a `[exit=? killed=? duration=0s]` record
   * with the stale-ctx message, which lands in the `/schedule-prompt review` queue
   * as a phantom failure the user has to click past. Those records may still be on
   * disk from an earlier version, so clear them once at startup rather than making
   * the user dismiss each one.
   *
   * The `exit=?` header is required in addition to the message match: it is the
   * "we never got an exit code because nothing was spawned" signature, so a real
   * run that merely *mentions* the stale-ctx string in its transcript is kept.
   */
  private purgePhantomStaleCtxRuns(): void {
    const affectedJobIds = new Set<string>();
    const removed = this.storage.removeRunRecords((record) => {
      const output = record.output ?? "";
      if (!output.startsWith("[exit=? killed=?") || !isStaleCtxError(output)) return false;
      affectedJobIds.add(record.jobId);
      return true;
    });
    if (removed === 0) return;
    console.warn(
      `[scheduler] purged ${removed} phantom run record${removed > 1 ? "s" : ""} from runs that ` +
        `never started (stale ctx after session replacement)`
    );
    // Those runs never happened, so the "error" they left on the job is equally
    // phantom. Clear it so the widget stops showing a failure and the guaranteed
    // paths stop treating the job as needing recovery from a failed attempt.
    for (const jobId of affectedJobIds) {
      const job = this.storage.getJob(jobId);
      if (!job || job.lastStatus !== "error") continue;
      this.storage.updateJob(jobId, { lastStatus: undefined });
      const cleared = this.storage.getJob(jobId);
      if (cleared) this.emitChange({ type: "update", job: cleared });
    }
  }

  /**
   * Arm the periodic stale-slot sweep (idempotent). The interval is `unref`'d
   * so it never keeps the process alive on its own.
   */
  private startSubprocessWatchdog(): void {
    if (this.subprocessWatchdog !== null) return;
    const t = setInterval(() => {
      this.sweepStaleSubprocesses();
      this.sweepStaleContextRuns();
      // Also poke the subprocess queue: an entry parked because the busy gate
      // read "sending" is otherwise only released by a subprocess completion or
      // the next start(), so a gate that stuck (cross-context send, missed
      // agent_end) strands it indefinitely. drainSubprocessQueue clears a stale
      // gate itself, so this is a no-op whenever the queue is empty or the
      // scheduler is genuinely busy.
      if (subprocessQueue.length > 0) this.drainSubprocessQueue();
      this.recoverDeferredIfIdle();
    }, SUBPROCESS_SWEEP_MS);
    if (typeof (t as NodeJS.Timeout).unref === "function") (t as NodeJS.Timeout).unref();
    this.subprocessWatchdog = t;
  }

  /**
   * Evict in-flight subprocess entries older than SUBPROCESS_STALE_MS — they
   * represent an `exec` that never settled and is wedging the host-wide slot.
   * Abort the (likely-dead) child, drop the entry, then drain so queued jobs
   * dispatch. Exposed (not private) only so tests can trigger a sweep
   * deterministically without leaning on real timers.
   */
  sweepStaleSubprocesses(): void {
    const now = Date.now();
    let evicted = false;
    for (const map of [inFlightDedicated]) {
      for (const [jobId, entry] of map) {
        const ageMs = now - new Date(entry.startTime).getTime();
        if (ageMs > SUBPROCESS_STALE_MS) {
          console.warn(
            `Evicting stale in-flight subprocess "${entry.jobName}" (${jobId}): ` +
              `age ${Math.round(ageMs / 60_000)}m exceeds ${Math.round(SUBPROCESS_STALE_MS / 60_000)}m`
          );
          entry.controller.abort();
          map.delete(jobId);
          evicted = true;
        }
      }
    }
    if (evicted) this.drainSubprocessQueue();
  }

  /**
   * Tear down scheduling state.
   *
   * `reason` differentiates host-process exit (`"quit"`) from session
   * replacement (anything else: `"new" | "fork" | "resume" | "reload"`). On
   * session replacement the host process keeps running and any dedicated
   * subprocesses are intentionally left alive — their work is already
   * underway and aborting them defeats the entire purpose of dedicated
   * context. Only on `"quit"` (or no reason given, for backwards compat) do
   * we abort in-flight controllers and clear the module-scope registries.
   */
  stop(opts?: { reason?: SessionShutdownReason }): void {
    const fullTeardown = !opts?.reason || opts.reason === "quit";

    this.stopped = true;
    for (const cron of this.jobs.values()) {
      cron.stop();
    }
    this.jobs.clear();

    for (const interval of this.intervals.values()) {
      clearInterval(interval);
    }
    this.intervals.clear();
    this.intervalAnchors.clear();

    for (const retry of this.retries.values()) {
      clearTimeout(retry);
    }
    this.retries.clear();
    for (const timer of this.deferralTimers) {
      clearTimeout(timer);
    }
    this.deferralTimers.clear();
    this.pendingGuaranteedOnce = [];
    this.retrying = false;
    this.retryingJobId = null;
    this.deferredActions = [];
    // Parked notifications belong to the prior session's runs; the new session
    // should not receive them (same rationale as the `stopped` check in
    // notifyJobStatus).
    this.pendingNotifications = [];
    this.sending = false;
    this.contextSendJobId = null;
    this.agentRunning = false;
    this.currentTurnIsScheduled = true;
    if (this.sendingWatchdog !== null) {
      clearTimeout(this.sendingWatchdog);
      this.sendingWatchdog = null;
    }
    if (this.subprocessWatchdog !== null) {
      clearInterval(this.subprocessWatchdog);
      this.subprocessWatchdog = null;
    }
    this.contextTailJobId = null;
    this.currentTurnJobId = null;
    this.currentTurnStartTime = null;
    this.lastTurnMessages = [];

    if (fullTeardown) {
      // Host process is exiting — abort every in-flight dedicated subprocess
      // so we don't leave orphan PIDs behind, and clear module-scope state
      // since no scheduler will be left alive to reconcile it.
      for (const entry of inFlightDedicated.values()) {
        entry.controller.abort();
      }
      inFlightDedicated.clear();
      pendingDedicatedRetriesGlobal.clear();
      subprocessQueue.length = 0;
      contextRuns.clear();
    }
    if (activeScheduler === this) {
      activeScheduler = null;
    }
    // On session-replace: leave inFlightDedicated and its
    // pending-retry set alone so old subprocesses run to completion and any
    // user-queued retry survives the swap.
  }

  /**
   * The instance that owns the live timer set — `this` normally, the live
   * scheduler when `this` has been retired by a session swap.
   *
   * The tool/command surface (`addJob`/`removeJob`/`updateJob`) is reached
   * through the *calling session's* extension instance, and that instance's
   * scheduler may long since have been stopped by a later session's `start()`
   * (in RPC mode any context session can trigger one). Mutating timers on a
   * retired instance is a silent no-op — `scheduleJob`/`unscheduleJob` are
   * deliberately inert once `stopped` (L1) — so the change lands in storage and
   * nowhere else: a freshly added job never fires (nothing re-syncs disk → timers
   * on the live instance), and a removed job keeps firing off the live
   * instance's timer.
   *
   * Falling back to `this` when there is no live scheduler is safe: the next
   * `start()` re-reads storage and arms whatever it finds there.
   */
  private timerOwner(): CronScheduler {
    if (!this.stopped) return this;
    if (activeScheduler && !activeScheduler.stopped) return activeScheduler;
    return this;
  }

  addJob(job: CronJob): void {
    if (job.enabled) {
      this.timerOwner().scheduleJob(job);
    }
    if (job.command) this.syncCommandCrontab();
    this.emitChange({ type: "add", job });
  }

  removeJob(id: string): void {
    this.timerOwner().unscheduleJob(id);
    // Unconditional: the job is already gone from storage, so we can't tell
    // whether it was a command job — and a no-op sync doesn't write.
    this.syncCommandCrontab();
    this.emitChange({ type: "remove", jobId: id });
  }

  updateJob(id: string, updated: CronJob): void {
    const owner = this.timerOwner();
    owner.unscheduleJob(id);
    if (updated.enabled) {
      owner.scheduleJob(updated);
    }
    // Also when a job just stopped being a command job: its entry must go.
    this.syncCommandCrontab();
    this.emitChange({ type: "update", job: updated });
  }

  /**
   * Rewrite this workspace's crontab block from storage (see src/cron.ts).
   * Command jobs are executed by cron, so this — not a timer — is what makes a
   * command job run, stop, or change schedule. Failures are logged and surfaced
   * as a job error rather than thrown: the storage change already happened and
   * the next sync (any later CRUD, or the next start()) will retry.
   */
  syncCommandCrontab(): void {
    const jobs = this.storage.getAllJobs();
    try {
      const { skipped } = syncCrontab(this.storage.getCwd(), jobs, { io: this.crontab });
      for (const { job, error } of skipped) {
        console.error(`[scheduler] command job "${job.name}" (${job.id}) not installed in crontab: ${error}`);
        this.emitChange({ type: "error", jobId: job.id, error: `Not installed in crontab: ${error}` });
      }
    } catch (error) {
      // Nothing to install (e.g. a host without `crontab` that never had command
      // jobs): not worth an error on every start().
      if (!jobs.some((j) => j.command && j.enabled && !j.nasId)) return;
      const message = error instanceof Error ? error.message : String(error);
      console.error(`[scheduler] crontab sync failed: ${message}`);
      for (const job of jobs) {
        if (job.command && job.enabled && !job.nasId) {
          this.emitChange({ type: "error", jobId: job.id, error: `crontab sync failed: ${message}` });
        }
      }
    }
  }

  /**
   * start()-time housekeeping for command jobs, then a crontab sync.
   *
   * - Jobs created by a Signal (or other RPC) context before notify hooks existed
   *   get this process's hook, so their output keeps reaching that chat.
   * - A once-job whose minute passed with no run (the machine was off, or it was
   *   created before command jobs moved to cron and pi was down) would otherwise
   *   sit in the crontab until the same date next year. Same policy as in-pi
   *   once-jobs: guaranteed → run it now (through the runner, not in pi), else
   *   mark it missed.
   */
  private reconcileCommandJobs(now: Date): void {
    const hook = process.env[NOTIFY_COMMAND_ENV];
    for (const job of this.storage.getAllJobs()) {
      if (!job.command || job.nasId) continue;
      if (hook && job.targetContext && !job.notifyCommand) {
        this.storage.updateJob(job.id, { notifyCommand: hook });
      }
      if (!job.enabled || job.type !== "once" || job.lastStatus === "running") continue;
      const target = ceilToMinute(new Date(job.schedule).getTime());
      // Two minutes of grace: cron may be firing it right now.
      if (isNaN(target) || now.getTime() < target + 2 * 60_000) continue;
      const neverRan = !job.lastRun;
      const failedGuaranteed = !!job.guaranteed && job.lastStatus === "error";
      if (!neverRan && !failedGuaranteed) continue;
      if (job.guaranteed) {
        this.spawnRunner(this.storage.getCwd(), job.id);
      } else {
        this.storage.updateJob(job.id, { enabled: false, lastStatus: "error", lastRun: now.toISOString() });
        this.emitChange({ type: "error", jobId: job.id, error: "Missed one-time job (not guaranteed)" });
      }
    }
    this.syncCommandCrontab();
  }

  getNextRun(jobId: string): Date | null {
    // stop() clears `this.jobs`, so a retired instance reports null for every
    // cron job — and executeDedicatedJob writes that null straight over the
    // job's real `nextRun`. A run that straddles a session swap (which stop()
    // deliberately allows for dedicated subprocesses) would therefore finish by
    // wiping its own schedule from storage. Ask whichever instance still owns
    // the timers; when that is us, this is identical to reading `this.jobs`.
    const owner = this.timerOwner();
    if (owner !== this) return owner.getNextRun(jobId);
    const cron = this.jobs.get(jobId);
    if (!cron) {
      // Command jobs have no timer here — cron decides when they run.
      const stored = this.storage.getJob(jobId);
      if (stored?.command) return nextCronFire(stored);
    }
    if (cron) {
      const next = cron.nextRun();
      return next || null;
    }
    // Cron jobs live in `this.jobs`; "once" and "interval" jobs use plain
    // setTimeout/setInterval handles in `this.intervals` which don't expose
    // their next-fire time. Reconstruct it from the persisted job instead so
    // the listings/widget can sort and display "Next run" for all job types.
    const job = this.storage.getJob(jobId);
    if (!job || !job.enabled) return null;
    if (job.type === "once") {
      const target = new Date(job.schedule);
      if (isNaN(target.getTime())) return null;
      return target;
    }
    if (job.type === "interval" && job.intervalMs) {
      // Prefer the live setInterval anchor: when start() re-arms a missed
      // non-guaranteed job, lastRun is intentionally not advanced (the run
      // didn't happen), so lastRun + intervalMs is in the past — but the
      // timer will fire at anchor + intervalMs. After that first fire,
      // lastRun catches up and the anchor falls out of relevance.
      const anchor = this.intervalAnchors.get(jobId);
      const nowMs = Date.now();
      if (anchor !== undefined && anchor + job.intervalMs > nowMs) {
        return new Date(anchor + job.intervalMs);
      }
      const base = job.lastRun ? new Date(job.lastRun).getTime() : new Date(job.createdAt).getTime();
      if (isNaN(base)) return null;
      return new Date(base + job.intervalMs);
    }
    return null;
  }

  /**
   * Called by the host when an agent loop starts (agent_start event).
   * Tags the turn as scheduler-initiated if a send is currently in-flight.
   */
  notifyAgentStart(): void {
    this.agentRunning = true;
    // Fresh turn — drop any transcript recorded for a previous turn so a settle
    // that arrives without a corresponding agent_end can't confirm/capture using
    // stale messages.
    this.lastTurnMessages = [];
    // If we sent a message and it hasn't been confirmed yet, this turn belongs to us.
    this.currentTurnIsScheduled = this.sending && this.contextSendJobId === null;
    // The turn has started — no longer need the watchdog to rescue a stuck send.
    if (this.sendingWatchdog !== null) {
      clearTimeout(this.sendingWatchdog);
      this.sendingWatchdog = null;
    }
  }

  /**
   * Called by the host when an agent turn ends (agent_end event).
   *
   * agent_end fires once *per turn*, but pi keeps the session's run active across
   * the whole multi-turn loop (continuations, compaction, overflow recovery,
   * retries) and only reports idle at agent_settled. Advancing the scheduler here
   * would clear the gate and drain the next scheduled send while the session is
   * still streaming a continuation.
   *
   * So on modern runtimes (that expose isIdle and therefore also emit
   * agent_settled) we only *record* the turn's messages and let
   * notifyAgentSettled() advance the scheduler once the session is authoritatively
   * idle. On legacy runtimes without isIdle/agent_settled we fall back to the
   * original agent_end-driven behaviour, unchanged.
   */
  notifyAgentEnd(messages: readonly unknown[]): void {
    this.lastTurnMessages = messages;
    // Modern runtime: defer confirmation/drain to agent_settled. piReportsIdle()
    // returns a boolean only when the runtime exposes isIdle; undefined marks the
    // legacy generation that predates both isIdle and agent_settled.
    if (this.piReportsIdle() !== undefined) {
      return;
    }
    this.processTurnEnd(messages);
  }

  /**
   * Called by the host when an agent run has fully settled (agent_settled event):
   * no automatic retry, compaction, or queued continuation remains and
   * pi.isIdle() is authoritatively true. This is the correct point to confirm the
   * scheduled turn, clear the gate, and drain the next deferred send. Only wired
   * up / emitted on modern runtimes; legacy runtimes drive everything from
   * notifyAgentEnd instead.
   */
  notifyAgentSettled(): void {
    const messages = this.lastTurnMessages;
    this.lastTurnMessages = [];
    this.processTurnEnd(messages);
  }

  /**
   * Resolve the current retry or the oldest pending guaranteed once-job (only
   * when the turn was scheduler-initiated), capture output, clear the gate, and
   * drain the next deferred action. Shared by the legacy agent_end path and the
   * modern agent_settled path.
   */
  private processTurnEnd(messages: readonly unknown[]): void {
    this.agentRunning = false;
    // Capture and reset the turn-ownership flag. Reset to true so that a subsequent
    // agent_end without a preceding notifyAgentStart (when agent_start is not wired up)
    // still processes pendingGuaranteedOnce — backward-compatible behaviour.
    const wasScheduledTurn = this.currentTurnIsScheduled;
    this.currentTurnIsScheduled = true;

    const turnJobId = this.currentTurnJobId;
    const turnStartTime = this.currentTurnStartTime;
    this.currentTurnJobId = null;
    this.currentTurnStartTime = null;

    // Clear the in-flight flag and any outstanding watchdog.
    this.sending = false;
    this.contextSendJobId = null;
    if (this.sendingWatchdog !== null) {
      clearTimeout(this.sendingWatchdog);
      this.sendingWatchdog = null;
    }

    // If a retryLastTurn()-based retry is in-flight, this agent_end confirms or re-fails it.
    if (this.retrying && this.retryingJobId) {
      const jobId = this.retryingJobId;
      this.retrying = false;
      this.retryingJobId = null;

      const job = this.storage.getJob(jobId);
      if (job && job.enabled && job.guaranteed) {
        const modelFailed = endsInModelError(messages);

        if (!modelFailed) {
          this.captureRunRecord(job, messages, "success", turnStartTime);
          this.confirmJobSuccess(job);
        } else {
          this.captureRunRecord(job, messages, "error", turnStartTime);
          this.storage.updateJob(jobId, { lastStatus: "error" });
          this.emitChange({ type: "error", jobId, error: "Model error (retrying in 10m)" });
          this.scheduleRetryTimer(jobId);
        }
      }

      this.advanceAfterTurn();
      return;
    }

    // Only process pendingGuaranteedOnce when this turn was initiated by the scheduler.
    // A user-initiated turn's agent_end must not accidentally confirm a job whose prompt
    // the model hasn't actually processed yet.
    if (!wasScheduledTurn) {
      this.advanceAfterTurn();
      return;
    }

    // Scheduler-initiated turn: confirm or retry the oldest pending guaranteed job.
    const jobId = this.pendingGuaranteedOnce.shift();
    if (!jobId) {
      // Non-guaranteed recurring job: capture output for /schedule-prompt replay
      if (turnJobId) {
        const job = this.storage.getJob(turnJobId);
        if (job) this.captureRunRecord(job, messages, "success", turnStartTime);
      }
      this.advanceAfterTurn();
      return;
    }

    const job = this.storage.getJob(jobId);
    if (!job || !job.enabled || !job.guaranteed) {
      this.advanceAfterTurn();
      return;
    }

    const modelFailed = endsInModelError(messages);

    if (!modelFailed) {
      this.captureRunRecord(job, messages, "success", turnStartTime);
      this.confirmJobSuccess(job);
      this.advanceAfterTurn();
      return;
    }

    this.captureRunRecord(job, messages, "error", turnStartTime);
    this.storage.updateJob(jobId, { lastStatus: "error" });
    this.emitChange({ type: "error", jobId, error: "Model error (retrying in 10m)" });
    this.scheduleRetryTimer(jobId);
    this.advanceAfterTurn();
  }

  /** Record the outcome of a run in another context session. See `contextRuns`. */
  finishContextRun(run: ContextRun): void {
    const job = this.storage.getJob(run.jobId);
    if (job) {
      const failed = endsInModelError(run.messages);
      this.captureRunRecord(job, run.messages, failed ? "error" : "success", run.startTime);
      if (job.enabled && job.guaranteed) {
        if (failed) this.failContextRun(job, "Model error (retrying in 10m)");
        else this.confirmJobSuccess(job);
      }
    }
    if (this.contextSendJobId === run.jobId) {
      this.contextSendJobId = null;
      this.sending = false;
      this.advanceAfterTurn();
    }
  }

  private failContextRun(job: CronJob, error: string): void {
    this.storage.updateJob(job.id, { lastStatus: "error" });
    this.emitChange({ type: "error", jobId: job.id, error });
    this.scheduleRetryTimer(job.id);
  }

  /**
   * Give up on runs in other context sessions that never reported back, e.g.
   * because the session could not be created or was cleared meanwhile.
   */
  private sweepStaleContextRuns(): void {
    for (const run of [...contextRuns.values()]) {
      if (Date.now() - new Date(run.startTime).getTime() < DEDICATED_JOB_TIMEOUT_MS) continue;
      contextRuns.delete(run.jobId);
      const job = this.storage.getJob(run.jobId);
      if (job?.enabled && job.guaranteed) this.failContextRun(job, "No response received (retrying in 10m)");
    }
  }

  /**
   * Mark a guaranteed job as successfully processed by the model.
   * Once-jobs are removed from storage; recurring jobs have their lastRun updated.
   */
  private confirmJobSuccess(job: CronJob): void {
    if (job.type === "once") {
      this.storage.removeJob(job.id);
      this.emitChange({ type: "remove", jobId: job.id });
    } else {
      const nextRun = this.getNextRun(job.id);
      this.storage.updateJob(job.id, {
        lastRun: new Date().toISOString(),
        lastStatus: "success",
        runCount: job.runCount + 1,
        nextRun: nextRun?.toISOString(),
      });
      this.emitChange({ type: "fire", job });
    }
  }

  // --- Leader election ---

  private readLeaderPid(): number | null {
    try {
      const content = fs.readFileSync(this.leaderPidPath, "utf-8").trim();
      const pid = parseInt(content, 10);
      return isNaN(pid) ? null : pid;
    } catch {
      return null;
    }
  }

  private writeLeaderPid(pid: number): void {
    const piDir = this.storage.getPiDir();
    const tempPath = `${this.leaderPidPath}.tmp`;
    const attempt = () => {
      fs.mkdirSync(piDir, { recursive: true });
      fs.writeFileSync(tempPath, String(pid), "utf-8");
      fs.renameSync(tempPath, this.leaderPidPath);
    };
    try {
      attempt();
    } catch (error: any) {
      // Recover from a transient missing-directory race (e.g. .pi/ removed
      // between writeFileSync and renameSync). One retry is enough.
      if (error?.code === "ENOENT") {
        try {
          attempt();
          return;
        } catch (retryError) {
          console.error("Failed to write leader.pid (after retry):", retryError);
          return;
        }
      }
      console.error("Failed to write leader.pid:", error);
    }
  }

  private isPidAlive(pid: number): boolean {
    try {
      process.kill(pid, 0);
      return true;
    } catch (err: any) {
      // EPERM → process exists but we lack permission to signal it → alive
      // ESRCH → process does not exist → dead
      return err.code === "EPERM";
    }
  }

  /**
   * Attempt to acquire leadership before firing a job.
   * Returns true if this process should execute the job.
   */
  private async acquireLeadership(): Promise<boolean> {
    const ownPid = process.pid;

    const existing = this.readLeaderPid();
    if (existing !== null && this.isPidAlive(existing)) {
      return existing === ownPid;
    }

    // No live leader — try to claim it
    this.writeLeaderPid(ownPid);

    await new Promise<void>((resolve) => setTimeout(resolve, 1000));

    // Check if we won the race
    return this.readLeaderPid() === ownPid;
  }

  // --- Missed-job detection ---

  private isMissed(job: CronJob, now: Date): boolean {
    if (job.type === "once") {
      const pastDue = new Date(job.schedule) <= now;
      const neverRan = !job.lastRun;
      const guaranteedRetry = !!job.guaranteed && (job.lastStatus === "error" || job.lastStatus === "sent");
      return pastDue && (neverRan || guaranteedRetry);
    }

    if (job.type === "interval" && job.intervalMs) {
      if (job.guaranteed && (job.lastStatus === "error" || job.lastStatus === "sent")) {
        return true;
      }
      const checkFrom = new Date(job.lastRun ?? job.createdAt);
      return checkFrom.getTime() + job.intervalMs <= now.getTime();
    }

    if (job.type === "cron") {
      if (job.guaranteed && (job.lastStatus === "error" || job.lastStatus === "sent")) {
        return true;
      }
      const checkFrom = new Date(job.lastRun ?? job.createdAt);
      try {
        const tempCron = new Cron(job.schedule, { paused: true });
        const nextAfterLast = tempCron.nextRun(checkFrom);
        tempCron.stop();
        return nextAfterLast !== null && nextAfterLast !== undefined && nextAfterLast <= now;
      } catch {
        return false;
      }
    }

    return false;
  }

  // --- Scheduling ---

  private scheduleJob(job: CronJob): void {
    // L1: a retired instance must never arm a timer. stop() already drained
    // `this.jobs`/`this.intervals`, so anything armed after it is unreapable —
    // the next start() only stops `activeScheduler`, which is no longer us — and
    // when it fires, `this.pi` is a ctx pi-mono has invalidated. This is the
    // single choke point for every timer that reaches executeJobIfLeader.
    if (this.stopped) return;
    // Command jobs run from the system crontab (syncCommandCrontab), never here.
    if (job.command) return;
    try {
      if (job.type === "interval" && job.intervalMs) {
        this.intervalAnchors.set(job.id, Date.now());
        const interval = setInterval(() => {
          void this.executeJobIfLeader(job);
        }, job.intervalMs);
        this.intervals.set(job.id, interval);
      } else if (job.type === "once") {
        const target = new Date(job.schedule).getTime();
        const arm = () => {
          // Clamp to 0 so a schedule that became past-due between tool validation
          // and here (e.g. storage write latency, clock race) still fires on the
          // next event-loop tick rather than being silently dropped.
          const delay = Math.max(0, target - Date.now());
          // A longer timeout than Node can hold fires at once, so wait in steps.
          const timeout = setTimeout(
            () => (delay > MAX_TIMEOUT_MS ? arm() : void this.executeJobIfLeader(job)),
            Math.min(delay, MAX_TIMEOUT_MS)
          );
          this.intervals.set(job.id, timeout as any);
        };
        arm();
      } else {
        const cron = new Cron(job.schedule, () => {
          void this.executeJobIfLeader(job);
        });
        this.jobs.set(job.id, cron);
      }
    } catch (error) {
      console.error(`Failed to schedule job ${job.id}:`, error);
      this.emitChange({
        type: "error",
        jobId: job.id,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }

  /**
   * Reconcile in-memory timers against persisted storage.
   *
   * Called after a dedicated subprocess exits: that child runs in its own
   * pi process with its own scheduler instance, so when it calls
   * `schedule_prompt` to add/remove jobs the host scheduler sees nothing —
   * the disk file is updated but no timer is (un)registered here.
   *
   * Strategy: read storage, add timers for any enabled jobs missing one,
   * drop timers whose job vanished or was disabled. Schedule changes are
   * not detected (would require comparing fields); users can `remove + add`
   * if that becomes necessary.
   */
  private resyncTimersFromStorage(): void {
    // The reconciliation this performs — "which of MY timers disagree with
    // disk?" — is meaningless once stop() emptied the timer maps: every enabled
    // job then looks like it is missing a timer, so a retired instance would
    // re-arm a full fresh set that nothing will ever clear. That was the primary
    // enabler of the phantom "stale ctx" run reports, since the only caller is
    // the tail of executeDedicatedJob, i.e. after an awaited exec that may have
    // straddled a /new. The live scheduler's own start() already reconciled.
    //
    // Guarded here rather than at the call site because the invariant belongs to
    // the method, and because bailing early also suppresses the add/remove
    // emitChange churn below — which, now that emitChange routes to the live bus,
    // would visibly flicker the new session's widget.
    if (this.stopped) return;
    const diskJobs = this.storage.getAllJobs();
    const diskIds = new Set(diskJobs.map((j) => j.id));
    // The child may have added/removed command jobs too; those live in cron.
    this.syncCommandCrontab();

    for (const job of diskJobs) {
      if (job.command) continue;
      // A retry timer (`this.retries`) means the scheduler is already
      // managing this job through the guaranteed-retry path; adding a
      // normal timer would double-fire after the retry interval.
      if (this.retries.has(job.id)) continue;
      const hasTimer = this.jobs.has(job.id) || this.intervals.has(job.id);
      if (job.enabled && !hasTimer) {
        this.scheduleJob(job);
        this.emitChange({ type: "add", job });
      } else if (!job.enabled && hasTimer) {
        this.unscheduleJob(job.id);
      }
    }

    const timerIds = new Set<string>([...this.jobs.keys(), ...this.intervals.keys()]);
    for (const id of timerIds) {
      if (!diskIds.has(id)) {
        this.unscheduleJob(id);
        this.emitChange({ type: "remove", jobId: id });
      }
    }
  }

  private unscheduleJob(id: string): void {
    const cron = this.jobs.get(id);
    if (cron) {
      cron.stop();
      this.jobs.delete(id);
    }

    const interval = this.intervals.get(id);
    if (interval) {
      clearInterval(interval);
      this.intervals.delete(id);
    }
    this.intervalAnchors.delete(id);

    const retry = this.retries.get(id);
    if (retry) {
      clearTimeout(retry);
      this.retries.delete(id);
    }

    const pendingIdx = this.pendingGuaranteedOnce.indexOf(id);
    if (pendingIdx !== -1) {
      this.pendingGuaranteedOnce.splice(pendingIdx, 1);
    }

    this.deferredActions = this.deferredActions.filter(
      (a) => (a.type === "send" ? a.job.id : a.jobId) !== id
    );

    // Drop any queued subprocess entries for this job; the drain loop would
    // otherwise re-read storage, find it gone, and skip — wasted churn.
    for (let i = subprocessQueue.length - 1; i >= 0; i--) {
      if (subprocessQueue[i].jobId === id) subprocessQueue.splice(i, 1);
    }

    // If we were retrying this job, unblock so other deferred actions can proceed.
    if (this.retryingJobId === id) {
      this.retrying = false;
      this.retryingJobId = null;
      this.processNextDeferred();
    }
  }

  // --- Execution ---

  /**
   * Fire a job immediately, regardless of its `enabled` flag.
   * Routes through the same dispatch as automatic firing (`executeJobIfLeader`),
   * so dedicated jobs run in a subprocess and main-session jobs go through the
   * agentRunning/sending gate. Used by the `/schedule-prompt retry` command.
   *
   * Returns the disposition so callers can show appropriate UI:
   *   - "fired"   — the job started executing now (or is in the dispatch path)
   *   - "queued"  — the job is currently in-flight (dedicated subprocess running);
   *                 a retry will fire automatically when the current run finishes
   *
   * @throws if no job with the given id exists in storage.
   */
  async runJobNow(jobId: string): Promise<"fired" | "queued"> {
    const job = this.storage.getJob(jobId);
    if (!job) throw new Error(`Job ${jobId} not found`);
    if ((job.dedicatedContext || job.standalone) && inFlightDedicated.has(jobId)) {
      // The current subprocess (which may have been started by a prior scheduler
      // instance, before /new) will see this flag in its completion path and
      // re-fire itself once it finishes. Avoids silently no-op'ing the user's
      // explicit retry while the job is busy.
      pendingDedicatedRetriesGlobal.add(jobId);
      return "queued";
    }
    if (job.nasId) throw new Error(`"${job.name}" is sent by the NAS and cannot be run from here`);
    if (job.command) {
      // Run it the way cron would, just now: a detached runner, not this process.
      this.spawnRunner(this.storage.getCwd(), jobId);
      return "fired";
    }
    if (job.dedicatedContext || job.standalone) {
      return this.enqueueOrRunSubprocess("dedicated", job) === "fired" ? "fired" : "queued";
    }
    await this.executeJobIfLeader(job);
    return "fired";
  }

  /**
   * Add a dedicated/command job to the host-wide subprocess queue, or run it
   * immediately if the slot is free.
   *
   * Returns:
   *   - "fired"  — slot was free; the executor was invoked synchronously
   *   - "queued" — slot is busy or this job is already queued; will run later
   *   - "skipped" — this exact job is already in flight (cross-instance dedup)
   *
   * Same-job dedup matters because a stray duplicate enqueue (e.g. start()
   * re-firing a missed job that's already in the queue) would otherwise leave
   * two queue entries that both fire and the second would no-op on the
   * `inFlightDedicated.has(...)` guard inside the executor anyway. Cleaner to
   * dedup at enqueue time.
   */
  private enqueueOrRunSubprocess(kind: SubprocessKind, job: CronJob): "fired" | "queued" | "skipped" {
    // Claim active-scheduler slot if no one has yet (e.g. tests that invoke
    // dispatchers without calling start()). Production always sets this in
    // start(); this fallback just makes the implicit lifecycle work. Excluded for
    // a stopped instance: stop() nulls `activeScheduler`, so without the check a
    // retired scheduler could resurrect itself as the drain target and every
    // later queued job would dispatch through its stale `pi`.
    if (activeScheduler === null && !this.stopped) activeScheduler = this;

    if (inFlightDedicated.has(job.id)) return "skipped";
    if (subprocessQueue.some((e) => e.jobId === job.id)) return "queued";

    // L2: retired — park it for the live scheduler instead of dispatching here.
    if (this.stopped) {
      this.handOffSubprocessJob(kind, job.id, { snapshot: job });
      return "queued";
    }

    // Queue if another subprocess holds the slot, OR if this scheduler is mid a
    // scheduled main-session send/retry: the two scheduled domains are mutually
    // exclusive, so a subprocess must not launch alongside a scheduled prompt in
    // the live agent. Drained by drainSubprocessQueue once the main turn settles.
    if (isSubprocessSlotBusy() || this.sending || this.retrying) {
      pushSubprocessEntry({ kind, jobId: job.id });
      this.emitChange({ type: "fire", job });
      return "queued";
    }
    void this.executeDedicatedJob(job);
    return "fired";
  }

  /**
   * Pop and dispatch the next queued subprocess job, if the slot is free.
   * Loops until the slot becomes busy (the dispatched job sets inFlight
   * synchronously before its first await) or the queue empties.
   *
   * Routes dispatch through `activeScheduler` rather than `this`: when the
   * old scheduler's subprocess completes after a /new, its `this.pi` is
   * stale — the new scheduler is the one that should fire the next job.
   */
  private drainSubprocessQueue(): void {
    while (!isSubprocessSlotBusy()) {
      const sched = activeScheduler;
      if (!sched) return;
      // Mutual exclusion with scheduled main-session sends: don't launch a
      // subprocess while the active scheduler is sending/retrying a scheduled
      // prompt into the live agent. The queue is drained again when that turn
      // settles (processTurnEnd → advanceAfterTurn).
      //
      // Recover a stuck gate first, for the same reason executeJobIfLeader does:
      // if the mirror reads busy but pi is authoritatively idle, that send's
      // agent_end never arrived (typically because it landed on another
      // session's runner) and everything queued here would wait on it forever.
      sched.clearGateIfStale();
      if (sched.sending || sched.retrying) break;
      const next = subprocessQueue.shift();
      if (!next) break;
      // Storage stays authoritative; the snapshot only covers a job that has
      // since vanished from it (a successful `once` job is removed on completion,
      // yet a retry requested while it ran must still be able to run).
      const fresh = sched.storage.getJob(next.jobId) ?? next.snapshot;
      if (!fresh || !fresh.enabled) continue;
      void sched.executeDedicatedJob(fresh);
    }
    // Nothing launched and the slot is now free (queue empty or blocked only by a
    // main send that has since settled): wake the main-session deferred queue, in
    // case a scheduled send was waiting purely because a subprocess was running.
    if (!isSubprocessSlotBusy() && activeScheduler) {
      activeScheduler.recoverDeferredIfIdle();
    }
  }

  /**
   * Hand a dedicated/command dispatch to whoever the live scheduler is.
   *
   * Never dispatch through `this` from a completion or post-await path: that code
   * can resume long after a session swap retired this instance, at which point
   * `this.pi` is a ctx pi-mono has invalidated. (Historically this is exactly how
   * `[exit=? killed=? duration=0s] [error] ... ctx is stale` reports were born:
   * the spawn threw before starting anything and the throw was recorded as the
   * job's output.)
   *
   * Parking the (kind, jobId) pair on the module-scope queue handles both cases
   * without an `activeScheduler === null` special case:
   *  - a live scheduler exists → drainSubprocessQueue dispatches through it now;
   *  - we are between session_shutdown and session_start → the entry simply
   *    waits, and the next start() drains it after its own missed-job triage. No
   *    double-fire: enqueueOrRunSubprocess and both executors dedup against the
   *    queue and the in-flight maps.
   *
   * `priority: "front"` keeps a user-requested retry ahead of ordinary queued
   * work; `snapshot` keeps an already-removed `once` job dispatchable.
   */
  private handOffSubprocessJob(
    kind: SubprocessKind,
    jobId: string,
    opts?: { priority?: "front" | "back"; snapshot?: CronJob }
  ): void {
    if (!subprocessQueue.some((e) => e.jobId === jobId)) {
      const entry: SubprocessQueueEntry = { kind, jobId, snapshot: opts?.snapshot };
      if (opts?.priority === "front") {
        subprocessQueue.unshift(entry);
      } else {
        pushSubprocessEntry(entry);
      }
    }
    this.drainSubprocessQueue();
  }

  /**
   * Read pi's authoritative idle state, if the runtime exposes it.
   * Returns undefined on older runtimes that lack `isIdle` (or if the call
   * throws) — callers treat undefined as "unknown" and fall back to the
   * event-mirrored flags, preserving legacy behaviour.
   */
  private piReportsIdle(): boolean | undefined {
    const fn = (this.pi as { isIdle?: () => boolean }).isIdle;
    if (typeof fn !== "function") return undefined;
    try {
      return fn.call(this.pi);
    } catch {
      return undefined;
    }
  }

  /**
   * The agentRunning/sending/retrying flags mirror pi's turn state via
   * agent_start/agent_end. In RPC/multi-context mode those events can be missed
   * (aborted/overflow-recovery turns, turns on sibling context sessions),
   * leaving the mirror stuck "busy" so every scheduled fire defers forever and
   * only drains one-per-real-agent_end.
   *
   * When pi authoritatively reports idle AND we're past the post-send grace
   * window (so a just-issued send whose turn hasn't begun streaming isn't
   * mistaken for stuck), treat the mirror as stale and clear it. Returns true if
   * it cleared a stuck gate.
   */
  private clearGateIfStale(): boolean {
    if (!(this.agentRunning || this.sending || this.retrying)) return false;
    if (this.piReportsIdle() !== true) return false;
    if (Date.now() - this.lastSendAt < this.GATE_RECOVERY_GRACE_MS) return false;

    const stuckRetryJobId = this.retrying ? this.retryingJobId : null;
    this.sending = false;
    this.contextSendJobId = null;
    this.agentRunning = false;
    this.retrying = false;
    this.retryingJobId = null;
    this.currentTurnIsScheduled = true;
    if (this.sendingWatchdog !== null) {
      clearTimeout(this.sendingWatchdog);
      this.sendingWatchdog = null;
    }
    console.warn(
      "[scheduler] Cleared stale busy gate (pi reports idle, no agent_end received). " +
        "Resuming deferred scheduled prompts."
    );
    // A retry that was in flight when the gate stuck never received its
    // agent_end; reschedule it rather than silently dropping it.
    if (stuckRetryJobId) {
      const job = this.storage.getJob(stuckRetryJobId);
      if (job && job.enabled && job.guaranteed) {
        this.scheduleRetryTimer(stuckRetryJobId);
      }
    }
    return true;
  }

  /**
   * Watchdog backstop: clear a stale gate if present, then — if the gate is free
   * and deferred sends are waiting — drain one. Covers jobs that were deferred
   * while pi was genuinely busy and then went idle without an agent_end to
   * advance the deferred queue.
   */
  private recoverDeferredIfIdle(): void {
    if (this.stopped) return;
    const cleared = this.clearGateIfStale();
    const gateFree = !(this.agentRunning || this.sending || this.retrying);
    if ((cleared || gateFree) && this.deferredActions.length > 0) {
      this.processNextDeferred();
    }
    // Backstop for notifications parked by notifyJobStatus: a turn that ends
    // without reaching processTurnEnd (missed agent_end, session swap) would
    // otherwise strand them forever.
    this.drainPendingNotifications();
  }

  /**
   * Deliver notifications parked while the target session was mid-turn. No-op
   * until pi authoritatively reports idle, so a drain that fires during a turn
   * re-parks nothing and simply waits for the next one.
   */
  private drainPendingNotifications(): void {
    if (this.stopped || this.pendingNotifications.length === 0) return;
    if (this.piReportsIdle() === false) return;
    const queued = this.pendingNotifications;
    this.pendingNotifications = [];
    for (const n of queued) {
      console.log(
        `[scheduler] notify resumed (agent idle) customType=${n.customType} jobId=${n.job.id}`
      );
      this.deliverNotification(n.job, n.customType, n.text, n.details);
    }
  }

  private async executeJobIfLeader(job: CronJob): Promise<void> {
    // L2: a retired instance dispatches nothing. Its timers should already be
    // gone, but a tick can also arrive from a cron callback that fired just
    // before stop().
    if (this.stopped) return;
    // Authoritative recovery: if the mirror says "busy" but pi reports idle past
    // the grace window, the agent_start/end events were missed — clear the stale
    // flags so this fire proceeds on time instead of deferring forever.
    //
    // Runs BEFORE the subprocess short-circuits below, not just on the main-send
    // path: `enqueueOrRunSubprocess` gates on the very same `sending`/`retrying`
    // mirror, and parks the job on the module-scope `subprocessQueue` when it
    // reads busy — without touching storage, emitting output, or logging. A gate
    // stuck by a cross-context send (whose agent_end lands on a *different*
    // session's extension runner, so this instance never sees it) therefore made
    // command/dedicated jobs vanish silently and permanently, while ordinary
    // jobs recovered here on their next tick.
    this.clearGateIfStale();
    // Command jobs run from the system crontab; nothing in pi fires them.
    if (job.command) return;
    if (job.dedicatedContext || job.standalone) {
      // Runs in an isolated subprocess — does not block the main agent, but
      // is host-serialized against other dedicated/command runs to keep API
      // load and shared-file contention under control. `standalone` jobs use
      // the same path; they additionally capture the session file for replay/
      // enter and surface a persistent report indicator on completion.
      this.enqueueOrRunSubprocess("dedicated", job);
      return;
    }
    // Defer if our event-mirrored flags say busy, OR if pi authoritatively reports
    // it is streaming. The mirror flags (agentRunning/sending/retrying) can diverge
    // from pi's real isStreaming — agent_end is suppressed on overflow recovery,
    // events are missed in RPC/multi-context turns, or arrive out of order — and
    // when the mirror reads "idle" mid-task the send lands as a steering message
    // that hijacks the user's turn (or is silently dropped by the fire-and-forget
    // ExtensionAPI wrapper). pi.isIdle() (=!isStreaming) is the authoritative signal
    // and stays true for the whole multi-tool task. piReportsIdle() returns
    // undefined on runtimes without isIdle, so legacy behaviour is preserved.
    if (this.agentRunning || this.retrying || this.sending || this.piReportsIdle() === false || isSubprocessSlotBusy()) {
      // Block new sends while the agent is active or a send/retry is in-flight, or
      // while a dedicated subprocess is running — scheduled main-session
      // sends and subprocess jobs are mutually exclusive (only one scheduled job
      // runs at a time). Drained when the subprocess finishes (drainSubprocessQueue).
      if (!this.deferredActions.some((a) => a.type === "send" && a.job.id === job.id)) {
        this.deferredActions.push({ type: "send", job });
      }
      return;
    }
    // Claim the in-flight slot synchronously before the first await so that
    // other executeJobIfLeader calls queued in the same event-loop turn (e.g.
    // multiple missed jobs firing at startup) see sending=true and defer.
    this.sending = true;
    // Anchor the gate-recovery grace window at claim time, BEFORE awaiting
    // leadership. Otherwise, on a runtime that reports idle, a second job firing
    // during the acquireLeadership() await runs clearGateIfStale(), sees isIdle
    // with a stale (0) lastSendAt past the grace window, and wrongly clears this
    // just-claimed gate — so both jobs send and collide. executeJob refreshes this
    // once the send actually goes out.
    this.lastSendAt = Date.now();
    const isLeader = await this.acquireLeadership();
    // L2: acquireLeadership sleeps up to a second, and it is the only unguarded
    // await on this path — a tick landing within that second of a session swap
    // would otherwise resume here and send through an invalidated `pi`. Release
    // the gate but do NOT drive the deferred queue: stop() already cleared it and
    // re-driving it is precisely what we're avoiding.
    if (this.stopped) {
      this.sending = false;
      return;
    }
    if (!isLeader) {
      this.sending = false;
      this.processNextDeferred();
      return;
    }
    await this.executeJob(job);
  }

  private async executeJob(job: CronJob): Promise<void> {
    // L2: second line of defense for the leadership race above, and cover for any
    // direct entry into executeJob.
    if (this.stopped) {
      this.sending = false;
      return;
    }
    // Final guard after leadership wait: if the agent started (or pi reports it is
    // streaming) while we waited, defer instead of racing against isStreaming and
    // producing an error. The piReportsIdle() re-check here closes the window
    // between the gate check in executeJobIfLeader and this actual send. Also
    // re-defer if a subprocess launched during the leadership wait — scheduled
    // main-session sends never overlap a running subprocess.
    if (this.agentRunning || this.piReportsIdle() === false || isSubprocessSlotBusy()) {
      this.sending = false;
      if (!this.deferredActions.some((a) => a.type === "send" && a.job.id === job.id)) {
        this.deferredActions.unshift({ type: "send", job });
      }
      return;
    }

    console.log(`Executing scheduled prompt: ${job.name} (${job.id})`);

    let sendCompleted = false;
    try {
      this.storage.updateJob(job.id, { lastStatus: "running", runnerPid: process.pid, runStartedAt: new Date().toISOString() });
      this.emitChange({ type: "fire", job });

      const displayMessage = {
        customType: "scheduled_prompt",
        content: [{ type: "text" as const, text: job.prompt }],
        display: true,
        details: { jobId: job.id, jobName: job.name, prompt: job.prompt },
      };
      const wrappedPrompt = SCHEDULED_PROMPT_PREFIX + job.prompt;

      const piAny = this.pi as any;
      const targetContext = this.foreignContext(job);

      // deliverAs "followUp" is a safety net for the residual race the gate can't
      // fully close: pi's own prompt() re-checks isStreaming between our
      // isIdle()-based gate and the point it starts the turn (a TOCTOU window), and
      // agent_start/end can be missed in RPC/multi-context mode. When pi finds
      // itself streaming at that check, "followUp" makes it QUEUE the prompt and run
      // it once the current turn winds down — instead of throwing the fire-and-forget
      // "Agent is already processing" error and silently dropping the message. When
      // pi is idle (the normal case) deliverAs is ignored and this starts a fresh turn.
      const sendOptions = sendOptionsFor(job);

      if (targetContext !== undefined) {
        // Registered first: the target session may be created, run and settle
        // without this instance hearing about it.
        contextRuns.set(job.id, {
          jobId: job.id,
          context: targetContext,
          prompt: job.prompt,
          startTime: new Date().toISOString(),
          sender: this,
          messages: [],
        });
        this.contextSendJobId = job.id;
        piAny.sendMessageToContext(targetContext, displayMessage);
        piAny.sendUserMessageToContext(targetContext, wrappedPrompt, sendOptions);
      } else {
        this.pi.sendMessage(displayMessage);
        this.pi.sendUserMessage(wrappedPrompt, sendOptions);
      }
      // Both send calls succeeded — an agent turn is now in flight (or queued as a
      // follow-up). sending will be cleared by notifyAgentSettled/notifyAgentEnd.
      sendCompleted = true;
      this.lastSendAt = Date.now();

      if (targetContext === undefined) {
        // Track which job's message is now at the tail of context.
        this.contextTailJobId = job.id;
        this.currentTurnJobId = job.id;
        this.currentTurnStartTime = new Date().toISOString();
      }

      if (job.guaranteed && targetContext !== undefined) {
        // Confirmed by the target session's own events, see finishContextRun().
        this.storage.updateJob(job.id, { lastStatus: "sent" });
      } else if (job.guaranteed) {
        // Defer the success/lastRun update until agent_end confirms the model processed
        // the prompt. For once-jobs this also prevents premature removal from storage.
        this.storage.updateJob(job.id, { lastStatus: "sent" });
        this.pendingGuaranteedOnce.push(job.id);

        // Watchdog: if agent_end is suppressed (e.g. compaction), sending would stay
        // true forever. Reset after a timeout so guaranteed jobs can be retried.
        this.sendingWatchdog = setTimeout(() => {
          this.sendingWatchdog = null;
          console.warn(`[scheduler] Watchdog: no agent_end after ${this.SENDING_WATCHDOG_MS / 1000}s for job ${job.id} — resetting state`);
          this.sending = false;
          this.agentRunning = false;
          this.currentTurnIsScheduled = true;
          const stuckJobId = this.pendingGuaranteedOnce.shift();
          if (stuckJobId) {
            const current = this.storage.getJob(stuckJobId);
            if (current && current.enabled && current.guaranteed) {
              this.storage.updateJob(stuckJobId, { lastStatus: "error" });
              this.emitChange({ type: "error", jobId: stuckJobId, error: "No response received (retrying in 10m)" });
              this.scheduleRetryTimer(stuckJobId);
            }
          }
          this.processNextDeferred();
        }, this.SENDING_WATCHDOG_MS);
      } else if (job.type === "once") {
        this.storage.removeJob(job.id);
        this.emitChange({ type: "remove", jobId: job.id });
      } else {
        const nextRun = this.getNextRun(job.id);
        this.storage.updateJob(job.id, {
          lastRun: new Date().toISOString(),
          lastStatus: "success",
          runCount: job.runCount + 1,
          nextRun: nextRun?.toISOString(),
        });
        this.emitChange({ type: "fire", job });
      }
    } catch (error) {
      if (!sendCompleted) {
        contextRuns.delete(job.id);
        this.contextSendJobId = null;
      }
      // L3: a stale ctx means assertActive() threw before the send reached the
      // session — the job did not run, so don't bump lastRun/lastStatus and don't
      // arm a guaranteed retry on this dead instance. The live session's start()
      // triage owns the job now. (Deliberately no processNextDeferred(): stop()
      // already cleared that queue.) The non-stale synchronous-throw case below is
      // a genuine failure and keeps its retry.
      if (isStaleCtxError(error)) {
        console.warn(`[scheduler] job ${job.id} send skipped: stale ctx after session replacement`);
        this.sending = false;
        this.rollbackRunClaim(job);
        return;
      }
      console.error(`Failed to execute job ${job.id}:`, error);
      const errMsg = error instanceof Error ? error.message : String(error);

      if (!sendCompleted) {
        // The send threw synchronously (e.g. pi binding missing). Pi-mono's real
        // sendUserMessage wrapper is fire-and-forget and never throws synchronously,
        // so this branch only catches setup-time bugs. The agent-busy race is
        // avoided architecturally in processNextDeferred (setTimeout(0)).
        this.sending = false;
        this.processNextDeferred();
      }

      if (job.guaranteed) {
        this.storage.updateJob(job.id, {
          lastRun: new Date().toISOString(),
          lastStatus: "error",
        });
        this.emitChange({ type: "error", jobId: job.id, error: `${errMsg} (retrying in 10m)` });

        const retry = setTimeout(() => {
          this.retries.delete(job.id);
          const current = this.storage.getJob(job.id);
          if (current && current.enabled && current.guaranteed) {
            void this.executeJobIfLeader(current);
          }
        }, GUARANTEED_RETRY_DELAY_MS);
        this.retries.set(job.id, retry);
      } else {
        this.storage.updateJob(job.id, {
          lastRun: new Date().toISOString(),
          lastStatus: "error",
          ...(job.type === "once" && { enabled: false }),
        });
        this.emitChange({ type: "error", jobId: job.id, error: errMsg });
      }
    }
  }

  /**
   * Schedule a 10-minute retry timer for a guaranteed job.
   * When the timer fires, calls triggerRetry() unless another retry is in-flight,
   * in which case the job is deferred until the active retry resolves.
   */
  private scheduleRetryTimer(jobId: string): void {
    // L1: same rule as scheduleJob. Guarding here covers every call site at once
    // — several of them (the subprocess completion paths, triggerRetry's catches)
    // are reachable after stop(), where `this.retries` has already been drained
    // and a fresh 10-minute timer would re-fire against a stale `pi` for the life
    // of the host process. A retired instance's retries belong to the live
    // scheduler, which picks them up via its own missed-job triage on start().
    if (this.stopped) return;
    // Cancel any pending retry for this job before creating a new one.
    // Without this, scheduleRetryTimer being called twice (e.g. once from start()
    // for an error-state job and again after a fresh failure of the same job)
    // would leave both timers active. Both fire in succession — the first triggers
    // a retry, and the second fires shortly after, kicking off another retry as
    // soon as the first's inFlightDedicated guard clears. Net effect: the user
    // sees back-to-back duplicate runs of the same scheduled prompt.
    const existing = this.retries.get(jobId);
    if (existing) {
      clearTimeout(existing);
    }
    const retry = setTimeout(() => {
      this.retries.delete(jobId);
      // Defer if the event-mirror flags say busy OR pi authoritatively reports it
      // is streaming. Matching the send-path gate (executeJobIfLeader): the mirror
      // flags can be stale-clear when agent_start/end are missed in
      // RPC/multi-context mode, so without the piReportsIdle() check a retry would
      // fire retryLastTurn()/sendUserMessage() into a busy agent.
      if (this.agentRunning || this.retrying || this.sending || this.piReportsIdle() === false || isSubprocessSlotBusy()) {
        const current = this.storage.getJob(jobId);
        if (current && current.enabled && current.guaranteed) {
          if (!this.deferredActions.some((a) => a.type === "retry" && a.jobId === jobId)) {
            this.deferredActions.push({ type: "retry", jobId });
          }
        }
        return;
      }
      this.triggerRetry(jobId);
    }, GUARANTEED_RETRY_DELAY_MS);
    this.retries.set(jobId, retry);
  }

  /**
   * Initiate a retry for a guaranteed once-job.
   * Uses retryLastTurn() when the context tail still belongs to this job (clean retry,
   * no duplicate user message), otherwise falls back to a fresh sendUserMessage.
   */
  private triggerRetry(jobId: string): void {
    // L2: a retired instance must not retry. This is also the only thing standing
    // between a stale `pi` and `retryLastTurn()` below, which — unlike every other
    // ExtensionAPI action — is NOT guarded by pi-mono's assertActive(). It would
    // therefore not throw; it would silently drive the disposed session's bound
    // handler while we recorded the retry as having happened.
    if (this.stopped) return;
    const current = this.storage.getJob(jobId);
    if (!current || !current.enabled || !current.guaranteed) return;

    // Command jobs retry inside cron-run.ts, not here.
    if (current.command) return;
    // `standalone` belongs here too: it runs in a subprocess exactly like
    // `dedicatedContext` (see executeJobIfLeader, runJobNow and start()'s triage,
    // which all test both flags). Omitting it sent a failed standalone retry down
    // the main-session path below, injecting the job prompt into the user's live
    // turn with no report and no session file.
    if (current.dedicatedContext || current.standalone) {
      this.enqueueOrRunSubprocess("dedicated", current);
      return;
    }

    // Final gate before a main-session retry: if the agent is active (mirror flags)
    // or pi authoritatively reports it is streaming, re-defer rather than firing
    // retryLastTurn()/sendUserMessage() into a busy agent. Closes the window
    // between the drain decision and this actual send. (Subprocess retries above
    // are host-serialized separately and intentionally bypass this.) Also re-defer
    // while a subprocess is running so a main-session retry never overlaps it.
    if (this.agentRunning || this.sending || this.retrying || this.piReportsIdle() === false || isSubprocessSlotBusy()) {
      if (!this.deferredActions.some((a) => a.type === "retry" && a.jobId === jobId)) {
        this.deferredActions.push({ type: "retry", jobId });
      }
      return;
    }

    // Everything below replays or sends in our own session, which is merely the one
    // that started last. A job for another context has to go there again.
    if (this.foreignContext(current) !== undefined) {
      void this.executeJobIfLeader(current);
      return;
    }

    this.retrying = true;
    this.retryingJobId = jobId;
    this.currentTurnJobId = jobId;
    this.currentTurnStartTime = new Date().toISOString();
    this.lastSendAt = Date.now();

    if (this.contextTailJobId === jobId) {
      // Context ends with this job's error message — use retryLastTurn for a clean replay.
      try {
        this.pi.retryLastTurn();
      } catch (error) {
        // retryLastTurn() threw (e.g. context changed unexpectedly) — reset and retry later.
        this.retrying = false;
        this.retryingJobId = null;
        // L3: a stale ctx means the retry never reached the session, so it isn't a
        // failed attempt. Leave the job's status alone and let the live scheduler
        // own it; recording an error here would consume the guaranteed budget for
        // something that never ran.
        if (isStaleCtxError(error)) {
          console.warn(`[scheduler] retry for job ${jobId} skipped: stale ctx after session replacement`);
          return;
        }
        console.error(`retryLastTurn failed for job ${jobId}:`, error);
        this.storage.updateJob(jobId, { lastStatus: "error" });
        this.scheduleRetryTimer(jobId);
      }
    } else {
      // Context has changed since the failure (another job fired in between).
      // Re-send as a new user message; it will appear twice in context but at least runs.
      try {
        this.pi.sendMessage({
          customType: "scheduled_prompt",
          content: [{ type: "text", text: current.prompt }],
          display: true,
          details: { jobId: current.id, jobName: current.name, prompt: current.prompt },
        });
        this.pi.sendUserMessage(
          SCHEDULED_PROMPT_PREFIX + current.prompt,
          // Same options as the original send, prefill included: a retried run
          // deserves the approach the job was configured with. The retryLastTurn
          // branch above cannot be primed — it replays the existing turn rather
          // than starting a new one — which is fine, priming being an optimization.
          sendOptionsFor(current)
        );
        this.contextTailJobId = jobId;
      } catch (error) {
        this.retrying = false;
        this.retryingJobId = null;
        // L3: see the retryLastTurn branch above — never ran, so never failed.
        if (isStaleCtxError(error)) {
          console.warn(`[scheduler] retry re-send for job ${jobId} skipped: stale ctx after session replacement`);
          return;
        }
        const errMsg = error instanceof Error ? error.message : String(error);
        console.error(`Failed to re-send job ${jobId}:`, error);
        this.storage.updateJob(jobId, { lastStatus: "error" });
        this.emitChange({ type: "error", jobId, error: `${errMsg} (retrying in 10m)` });
        this.scheduleRetryTimer(jobId);
      }
    }
  }

  /**
   * Emit a subprocess-job status readout (begin / end / command_end) to the user.
   *
   * These are pure status about a child process the host agent plays no part in.
   * They must be *shown* without ever becoming something the agent answers.
   *
   * That distinction is why the bound-session path uses `pi.appendEntry` rather
   * than `pi.sendMessage`. A custom *message* is an agent message: pi-mono's
   * `convertToLlm` maps every `role: "custom"` entry to a plain `role: "user"`
   * message (no marker, no `excludeFromContext` — that flag exists only for
   * bashExecution), and `sendCustomMessage` routes it to `agent.steer()` whenever
   * the agent happens to be streaming. The agent loop then drains the steering
   * queue after the turn and keeps looping because a pending message is present —
   * so "[Scheduled Prompt] Processing ended." arrived as a user turn and the agent
   * dutifully replied to it. Neither `display` nor `triggerTurn` prevents that:
   * the first only controls rendering, the second only controls starting a *new*
   * turn while idle.
   *
   * A custom *entry* is a session entry, not an agent message. `appendEntry` never
   * touches `agent.state.messages`, so it can't reach the LLM context or the
   * steering queue, and the TUI splices it in ahead of the streaming component —
   * it renders inline mid-turn instead of being parked. (That parking is what ruled
   * out `deliverAs: "nextTurn"`, the previous candidate fix: pi-mono holds those in
   * `_pendingNextTurnMessages` and emits nothing until the next user prompt drains
   * the queue, so with a sticky-true agentRunning every reminder vanished silently.)
   *
   * Known gap: `appendEntry` has no `...ToContext` variant, and rpc-mode ignores
   * the `entry_appended` event entirely — only interactive-mode renders entries.
   * So jobs targeting another RPC context (the Signal bridge path) must keep using
   * `sendMessageToContext`, and remain subject to the steering behaviour above.
   */
  private notifyJobStatus(
    job: CronJob,
    customType: string,
    text: string,
    details: Record<string, unknown>
  ): void {
    // A dedicated subprocess is deliberately left running across a session swap
    // (stop(): "aborting them defeats the entire purpose of dedicated context"),
    // so a run routinely finishes on an instance that has since been retired.
    // Our own `pi` is invalidated by then and would throw stale-ctx.
    //
    // For a bound-session notification that is the end of it: it is a status
    // line about the prior session's run, which the new session has no use for.
    // A context-targeted one is different — it is bound for a *separate*, still
    // live RPC context (the Signal bridge path), and the chat should receive the
    // report regardless of which pi session happened to be current when the
    // subprocess exited. Dropping those is how a standalone job could run to
    // completion, store its report, raise the "reports available" indicator, and
    // still post nothing. Hand it to the live scheduler and its valid `pi`;
    // that instance is not stopped, so it takes the normal path below.
    if (this.stopped) {
      const live = activeScheduler && !activeScheduler.stopped ? activeScheduler : null;
      if (live && live !== this && job.targetContext) {
        live.notifyJobStatus(job, customType, text, details);
      }
      return;
    }

    const piAny = this.pi as any;
    const notifyToContext =
      Boolean(job.targetContext) && typeof piAny.sendMessageToContext === "function";
    const target = notifyToContext ? job.targetContext : "<bound-session>";
    console.log(
      `[scheduler] notify emit customType=${customType} jobId=${job.id} target=${target}`
    );

    // A context-targeted notification only reaches the RPC client as the
    // message_start/message_end pair pi emits when the target session is idle.
    // Fire it mid-turn and pi steers it into the agent instead: it surfaces late
    // if the turn carries it, and not at all if the run is already unwinding —
    // which is how command-mode reminders (`command=true`, e.g. `echo`) bound for
    // the Signal bridge went missing. Park it and deliver once the turn settles.
    // piReportsIdle() is undefined on runtimes without isIdle; only an explicit
    // `false` defers, so legacy behaviour is unchanged.
    if ((notifyToContext || this.targetIsOwnSession(job)) && this.piReportsIdle() === false) {
      this.pendingNotifications.push({ job, customType, text, details });
      console.log(
        `[scheduler] notify deferred (agent busy) customType=${customType} jobId=${job.id} target=${target}`
      );
      return;
    }

    this.deliverNotification(job, customType, text, details);
  }

  /**
   * The context session a job's prompt has to be routed to, or undefined when it
   * runs in our own session.
   *
   * When the job's target is this very session there is nothing to route, so
   * prefer the local send. The *ToContext wrappers are always present on the
   * ExtensionAPI and return void, but the underlying handlers are only bound in
   * some modes — so `typeof === "function"` passes even when the call is a silent
   * no-op, and the whole scheduled turn disappears with no error. That is what
   * stopped daily prompts firing (`[extensions] sendUserMessageToContext(…)
   * dropped: not bound by this mode`).
   */
  private foreignContext(job: CronJob): string | undefined {
    if (!job.targetContext || !this.hasContextSessions || this.targetIsOwnSession(job)) return undefined;
    const pi = this.pi as unknown as Record<string, unknown>;
    const canRoute = typeof pi.sendMessageToContext === "function" && typeof pi.sendUserMessageToContext === "function";
    return canRoute ? job.targetContext : undefined;
  }

  /**
   * Whether this job's target context is the session we are running in. Job
   * `targetContext` is captured from `ctx.context` when the job is created, and
   * `pi.getSessionName()` returns that same name for a context session, so the
   * two match for every job created in this session. Returns false on runtimes
   * without getSessionName, preserving the previous routing.
   */
  private targetIsOwnSession(job: CronJob): boolean {
    if (!job.targetContext) return false;
    const fn = (this.pi as { getSessionName?: () => string | undefined }).getSessionName;
    if (typeof fn !== "function") return false;
    try {
      return fn.call(this.pi) === job.targetContext;
    } catch {
      return false;
    }
  }

  /**
   * Deliver a notification that has already cleared the busy check in
   * notifyJobStatus (or was parked by it and drained once the turn settled).
   */
  private deliverNotification(
    job: CronJob,
    customType: string,
    text: string,
    details: Record<string, unknown>
  ): void {
    if (this.stopped) return;

    const piAny = this.pi as any;
    const notifyToContext =
      Boolean(job.targetContext) && typeof piAny.sendMessageToContext === "function";

    try {
      if (this.targetIsOwnSession(job)) {
        // The job was created in this very session (targetContext is captured
        // from ctx.context at creation), so there is nothing to route: emit here
        // and pi tags the event with this session's context name, which is what
        // the RPC client keys on. Preferred over sendMessageToContext because
        // that handler is only bound in some modes and its ExtensionAPI wrapper
        // returns void either way — an unbound runtime swallows the send with no
        // error, which is exactly how command-mode reminders went missing. The
        // scheduled-prompt path has always had this same-session fallback; the
        // notify path did not.
        this.pi.sendMessage({
          customType,
          content: [{ type: "text" as const, text }],
          display: true,
          details,
        });
      } else if (notifyToContext) {
        piAny.sendMessageToContext(job.targetContext, {
          customType,
          content: [{ type: "text" as const, text }],
          display: true,
          details,
        });
      } else if (typeof piAny.appendEntry === "function") {
        // `text` is carried alongside the details so the persisted session file
        // stays legible on its own; the entry renderer builds from the details.
        piAny.appendEntry(customType, { ...details, text });
      } else {
        // Older pi builds without appendEntry: fall back to the message path.
        this.pi.sendMessage({
          customType,
          content: [{ type: "text" as const, text }],
          display: true,
          details,
        });
      }
    } catch (err) {
      // Defense in depth: if the ctx went stale between the `stopped` check and
      // the send (or pi-mono invalidates without firing session_shutdown first),
      // don't propagate — it would surface as an uncaught exception from the cron
      // tick.
      const message = err instanceof Error ? err.message : String(err);
      if (isStaleCtxError(err)) {
        console.warn(
          `[scheduler] notify dropped (stale ctx) customType=${customType} jobId=${job.id}`
        );
        return;
      }
      console.warn(
        `[scheduler] notify threw customType=${customType} jobId=${job.id}: ${message}`
      );
      throw err;
    }
  }

  private async executeDedicatedJob(job: CronJob): Promise<void> {
    // Cross-instance dedup: if a prior scheduler already has this job in
    // flight (e.g. survived a /new), don't fire a duplicate subprocess.
    if (inFlightDedicated.has(job.id)) return;
    // L2: retired — the run belongs to the live scheduler, not to us. Bailing
    // without handing off would silently drop the job.
    if (this.stopped) {
      this.handOffSubprocessJob("dedicated", job.id, { snapshot: job });
      return;
    }

    const startTime = new Date().toISOString();
    const controller = new AbortController();
    inFlightDedicated.set(job.id, {
      controller,
      jobId: job.id,
      jobName: job.name,
      prompt: job.prompt,
      startTime,
    });

    // Dedicated-job begin/end notifications must NEVER feed the running agent
    // the dedicated job's prompt — otherwise the host agent picks it up and
    // re-runs the same workflow, defeating the entire point of dedicated context.
    // Two invariants keep that true: the prompt is kept out of `content[0].text`
    // and exposed only via `details.prompt` (the renderer reads from details),
    // and notifyJobStatus() delivers via `appendEntry` on the bound session so
    // nothing here enters the agent's message list at all. See notifyJobStatus().
    const notify = (customType: string, text: string, details: Record<string, unknown>) =>
      this.notifyJobStatus(job, customType, text, details);

    notify(
      "scheduled_prompt_begin",
      `[Scheduled Prompt] dedicated subprocess begin: ${job.name}`,
      { jobId: job.id, jobName: job.name, prompt: job.prompt, startTime: startTime }
    );

    this.storage.updateJob(job.id, { lastStatus: "running", runnerPid: process.pid, runStartedAt: startTime });
    this.emitChange({ type: "fire", job });

    const wrappedPrompt = SCHEDULED_PROMPT_PREFIX + job.prompt;

    let status: "success" | "error" = "success";
    let output = "";
    let blocks: RunOutputBlock[] | undefined;
    let sessionFilePath: string | undefined;
    let tailSnippet: string | undefined;
    let staleCtx = false;
    const startMs = Date.now();

    try {
      const invocation = resolvePiInvocation([
        "--mode", "json",
        "-p",
        "--session-dir", DEDICATED_SESSION_DIR,
        // Primes the child's first (and, for -p, only) turn: the model continues
        // this sentence as the opening of its reasoning. Endpoints that cannot
        // carry replayable reasoning drop it, so the run is unaffected there.
        ...(job.prefill ? ["--prefill-thinking", job.prefill] : []),
        wrappedPrompt,
      ]);
      const result = await this.exec(invocation.command, invocation.args, {
        // Spawn in the store's project dir so the child's own CronStorage and
        // leader.pid resolve to the same files as ours.
        cwd: this.storage.getCwd(),
        signal: controller.signal,
        timeout: DEDICATED_JOB_TIMEOUT_MS,
        maxBuffer: SUBPROCESS_MAX_OUTPUT_CHARS,
      });
      const durationS = Math.round((Date.now() - startMs) / 1000);
      const formatted = formatDedicatedRunOutput(
        result.stdout, result.stderr, result.code, result.killed, durationS, result.truncated ?? false
      );
      output = formatted.output;
      blocks = formatted.blocks;
      tailSnippet = formatted.tailSnippet;
      // Capture the subprocess session file so a `standalone` run can be entered
      // for follow-ups later. Cheap and harmless for plain dedicated runs too.
      sessionFilePath = resolveDedicatedSessionFile(formatted.sessionId) ?? undefined;
      // A successful pi --mode json run always emits an agent_end event with at least one
      // assistant message containing text. If we didn't see that, treat as failure even
      // when the exit code is 0 (timeout-killed processes resolve with code 0 sometimes).
      // `pi --mode json` also exits with 0 when the model request failed.
      status = result.code === 0 && !result.killed && formatted.hasAgentEnd && !formatted.modelFailed ? "success" : "error";
    } catch (error) {
      if ((error as Error & { name?: string }).name === "AbortError") {
        // Aborted (host quit or stale-slot watchdog eviction) — exit without
        // updating storage, but still free + drain the slot so a queued job
        // can dispatch instead of stalling behind this aborted run.
        inFlightDedicated.delete(job.id);
        this.drainSubprocessQueue();
        return;
      }
      if (isStaleCtxError(error)) {
        // Nothing was spawned: the guard runs before the spawn, so this is a
        // "could not start", not a "started and failed". Flag it and bail below —
        // recording it produced the phantom
        // "[exit=? killed=? duration=0s] [error] ... ctx is stale" reports. Set a
        // flag rather than returning here so the `finally` still frees the slot.
        staleCtx = true;
      } else {
        const durationS = Math.round((Date.now() - startMs) / 1000);
        const errMsg = error instanceof Error ? error.message : String(error);
        output = `[exit=? killed=? duration=${durationS}s]\n[error]\n${errMsg}`;
        status = "error";
      }
    } finally {
      inFlightDedicated.delete(job.id);
    }

    if (staleCtx) {
      // Return before the run record, the once/recurring status writes, the
      // resync and the end notification. Net effect: no report in the review
      // queue, no phantom failure on the widget, no consumed guaranteed retry —
      // the job is simply still missed, and the live scheduler runs it.
      console.warn(
        `[scheduler] dedicated job "${job.name}" (${job.id}) never started: stale ctx after ` +
          `session replacement — rolling back and handing off to the live scheduler`
      );
      this.rollbackRunClaim(job);
      this.handOffSubprocessJob("dedicated", job.id, { snapshot: job });
      return;
    }

    const runId = this.captureRunRecordFromOutput(job, output, status, startTime, {
      standalone: job.standalone ?? false,
      sessionFilePath,
      blocks,
    });

    if (job.type === "once") {
      if (status === "success" || !job.guaranteed) {
        this.storage.removeJob(job.id);
        this.emitChange({ type: "remove", jobId: job.id });
      } else {
        this.storage.updateJob(job.id, { lastStatus: "error" });
        this.emitChange({ type: "error", jobId: job.id, error: "Subprocess error (retrying in 10m)" });
        this.scheduleRetryTimer(job.id);
      }
    } else {
      const nextRun = this.getNextRun(job.id);
      this.storage.updateJob(job.id, {
        lastRun: new Date().toISOString(),
        lastStatus: status,
        runCount: job.runCount + 1,
        nextRun: nextRun?.toISOString(),
      });
      this.emitChange({ type: "fire", job });
      // Recurring guaranteed jobs that fail need a retry timer too — without this,
      // a failed daily/hourly job has no recovery path until its next natural cron tick.
      if (status === "error" && job.guaranteed) {
        this.scheduleRetryTimer(job.id);
      }
    }

    // The dedicated child may have added/removed jobs via schedule_prompt;
    // those writes hit storage but not this scheduler. Reconcile timers now
    // so any new jobs actually fire and any removed ones stop holding state.
    this.resyncTimersFromStorage();

    const hint = status === "error" ? detectFailureHint(output, tailSnippet) : null;
    const replayId = runId ?? job.id;
    const endText = hint
      ? `[Scheduled Prompt] Processing ended (failed). See /schedule-prompt replay ${replayId} to review.\n⚠️ Likely cause: ${hint}`
      : `[Scheduled Prompt] Processing ended. See /schedule-prompt replay ${replayId} to review.`;
    notify(
      "scheduled_prompt_end",
      endText,
      {
        jobId: job.id,
        runId: replayId,
        jobName: job.name,
        status,
        // The run's closing answer, carried on the notification so a host that
        // can't reach run history — the Signal bridge, which sees only the RPC
        // event stream — can publish the result without the transcript. Absent
        // when the run produced no assistant text; consumers must treat that as
        // "nothing to publish", not as an empty message.
        finalText: finalAssistantText(blocks) ?? undefined,
        failureHint: hint ?? undefined,
        startTime,
        endTime: new Date().toISOString(),
      }
    );

    // If the user (or a parallel code path) requested a manual retry while this
    // run was in flight, fire it now. The retry intent is module-scoped so it
    // survives a session swap that happened while the run was hanging. Prefer
    // the latest version from storage (in case the prompt/schedule was edited
    // mid-run); fall back to the in-memory snapshot, since once-jobs are
    // removed from storage on success.
    if (pendingDedicatedRetriesGlobal.has(job.id)) {
      pendingDedicatedRetriesGlobal.delete(job.id);
      // Route through the live scheduler rather than `this` — same reason
      // drainSubprocessQueue does: this continuation runs after an awaited exec
      // that may have straddled a session swap, so `this.pi` (and, for the
      // pre-exec.ts code, the spawn itself) can already be stale. "front" keeps
      // the user-requested retry ahead of ordinary queued work.
      this.handOffSubprocessJob("dedicated", job.id, { priority: "front", snapshot: job });
      return;
    }

    // Slot is free — drain the next queued job (if any). This is what keeps
    // jobs whose schedules collided from running in parallel: rather than
    // both spawning subprocesses simultaneously, the second one waits in the
    // queue and starts here.
    this.drainSubprocessQueue();
  }

  private captureRunRecordFromOutput(
    job: CronJob,
    output: string,
    status: "success" | "error",
    startTime: string | null,
    extra?: { standalone?: boolean; sessionFilePath?: string; blocks?: RunOutputBlock[] }
  ): string {
    const endTime = new Date().toISOString();
    return this.storage.addRunRecord({
      jobId: job.id,
      jobName: job.name,
      jobPrompt: job.prompt,
      schedule: job.schedule,
      jobType: job.type,
      startTime: startTime ?? endTime,
      endTime,
      output,
      blocks: extra?.blocks,
      status,
      standalone: extra?.standalone ?? false,
      sessionFilePath: extra?.sessionFilePath,
    });
  }

  /**
   * Undo the `lastStatus: "running"` claim written at the top of a run that never
   * actually started (pi-mono refused the call because our ctx is stale).
   *
   * `job` is the caller's pre-run snapshot, so `job.lastStatus` is the value from
   * before the attempt. Restoring it — and clearing the run-ownership fields —
   * leaves the job exactly as `recoverStaleRunningJobs()` and start()'s `isMissed`
   * triage saw it before: no "error" status, no `lastRun`/`runCount` bump, no run
   * record, and no consumed `guaranteed` retry. The job is simply still missed.
   */
  private rollbackRunClaim(job: CronJob): void {
    this.storage.updateJob(job.id, {
      lastStatus: job.lastStatus,
      runnerPid: undefined,
      runStartedAt: undefined,
    });
    const rolled = this.storage.getJob(job.id);
    if (rolled) this.emitChange({ type: "update", job: rolled });
  }

  private captureRunRecord(
    job: CronJob,
    messages: readonly unknown[],
    status: "success" | "error",
    startTime: string | null
  ): void {
    const endTime = new Date().toISOString();
    const blocks = this.extractTurnBlocks(messages, job.prompt);
    const record: Omit<RunRecord, "id"> = {
      jobId: job.id,
      jobName: job.name,
      jobPrompt: job.prompt,
      schedule: job.schedule,
      jobType: job.type,
      startTime: startTime ?? endTime,
      endTime,
      output: capOutputText(renderBlocksToText(blocks), RUN_OUTPUT_MAX_BYTES),
      blocks: capBlocks(blocks, RUN_OUTPUT_MAX_BYTES),
      status,
    };
    this.storage.addRunRecord(record);
  }

  private extractTurnBlocks(messages: readonly unknown[], jobPrompt: string): RunOutputBlock[] {
    const msgs = messages as Array<Record<string, unknown>>;
    // Find the last user message containing our scheduled prompt (identifies turn start)
    let turnStartIdx = -1;
    for (let i = msgs.length - 1; i >= 0; i--) {
      if (msgs[i]["role"] === "user") {
        const c = msgs[i]["content"];
        const text =
          typeof c === "string"
            ? c
            : Array.isArray(c)
            ? (c as Array<Record<string, unknown>>)
                .filter((b) => b["type"] === "text")
                .map((b) => b["text"] as string)
                .join("")
            : "";
        if (text.includes(jobPrompt)) {
          turnStartIdx = i;
          break;
        }
      }
    }
    // Render every message after the turn start: thinking, text, tool calls, tool results.
    const startIdx = turnStartIdx >= 0 ? turnStartIdx + 1 : 0;
    const slice = msgs.slice(startIdx);
    return messagesToBlocks(slice);
  }

  /**
   * Advance after a scheduled main-session turn has settled. Drains the main
   * deferred queue AND the subprocess queue, because a dedicated/command job may
   * have been waiting purely on this turn (the two scheduled domains are mutually
   * exclusive). Must be called only after `retrying` is resolved, so a subprocess
   * never launches while a retry is still marked in-flight. Mutual exclusion means
   * only one of the two actually launches; on a same-tick tie the subprocess wins
   * synchronously and the main send re-defers one macrotask later.
   */
  private advanceAfterTurn(): void {
    this.processNextDeferred();
    this.drainSubprocessQueue();
    // Next macrotask, for the same reason processNextDeferred defers: this can
    // run from inside notifyAgentEnd while pi is still emitting, so isStreaming
    // has not cleared yet and drainPendingNotifications would see "busy" and
    // no-op. The queue survives either way — recoverDeferredIfIdle is the
    // backstop — but draining promptly is the point.
    setTimeout(() => this.drainPendingNotifications(), 0);
  }

  private processNextDeferred(): void {
    // L1: don't dequeue or arm anything on a retired instance. The handle below
    // is tracked in `deferralTimers` and cleared by stop(), so this is mostly
    // belt-and-braces — but a stopped scheduler has no business draining a queue
    // whose actions all resolve to sends through a stale `pi`.
    if (this.stopped) return;
    const action = this.deferredActions.shift();
    if (!action) return;

    // Defer to the next macrotask. processNextDeferred runs from inside our
    // notifyAgentEnd, which executes WHILE pi is still emitting agent_end —
    // pi's finishRun() (which clears isStreaming) runs only after the entire
    // microtask chain unwinds. If we ran the send synchronously through
    // microtasks, sendUserMessage would race pi's still-true isStreaming flag
    // and pi would surface the failure as `Extension "<runtime>" error`.
    // setTimeout(0) puts us in the next macrotask, after finishRun.
    const timer = setTimeout(() => {
      this.deferralTimers.delete(timer);
      if (this.stopped) return;
      if (action.type === "send") {
        void this.executeJobIfLeader(action.job);
      } else {
        this.triggerRetry(action.jobId);
      }
    }, 0);
    this.deferralTimers.add(timer);
  }

  private emitChange(event: CronChangeEvent): void {
    // `pi.events` is a PER-SESSION EventBus: pi-mono builds a fresh
    // DefaultResourceLoader (hence a fresh createEventBus()) for every
    // AgentSession, and re-invokes the extension factory so index.ts and the
    // widget re-subscribe to the new bus. A run completing on a retired instance
    // would otherwise publish to a bus with zero subscribers — which is why a
    // standalone report finishing across a /new never raised the "reports
    // available" indicator or refreshed the widget until some later, unrelated
    // event. Routing to the live scheduler's bus is safe: events.emit is not
    // assertActive-guarded, and pi-mono's EventBus wraps handlers in try/catch, so
    // emit can't throw. When activeScheduler === this (the normal case) this is
    // byte-identical to before; mid-swap (null) it falls back to our own bus.
    const bus = (activeScheduler ?? this).pi.events;
    bus.emit("cron:change", event);
  }

  // --- Static helpers ---

  static validateCronExpression(expression: string): { valid: boolean; error?: string } {
    const fields = expression.trim().split(/\s+/);
    if (fields.length !== 6) {
      return {
        valid: false,
        error: `Cron expression must have 6 fields (second minute hour dom month dow), got ${fields.length}. Example: "0 * * * * *" for every minute`,
      };
    }

    try {
      new Cron(expression, () => {});
      return { valid: true };
    } catch (error) {
      return {
        valid: false,
        error: error instanceof Error ? error.message : "Invalid cron expression",
      };
    }
  }

  static parseRelativeTime(delta: string): string | null {
    const match = delta.match(/^\+(\d+)(s|m|h|d)$/);
    if (!match) return null;

    const value = parseInt(match[1], 10);
    const unit = match[2];

    const msMap: Record<string, number> = {
      s: 1000,
      m: 60 * 1000,
      h: 60 * 60 * 1000,
      d: 24 * 60 * 60 * 1000,
    };

    return new Date(Date.now() + value * msMap[unit]).toISOString();
  }

  static parseInterval(interval: string): number | null {
    const match = interval.match(/^(\d+)(s|m|h|d)$/);
    if (!match) return null;

    const value = parseInt(match[1], 10);
    const unit = match[2];

    const multipliers: Record<string, number> = {
      s: 1000,
      m: 60 * 1000,
      h: 60 * 60 * 1000,
      d: 24 * 60 * 60 * 1000,
    };

    return value * multipliers[unit];
  }
}

function endsInModelError(messages: readonly unknown[]): boolean {
  // Only the most recent assistant message reflects this turn's outcome.
  // Why: scanning the whole history would flag every successful turn as failed
  // once any earlier turn in the session had errored (e.g. an LLM-not-ready
  // failure at session start), triggering bogus retries that then call
  // retryLastTurn() against a successful "stop" message.
  for (let i = messages.length - 1; i >= 0; i--) {
    const m = messages[i];
    if (
      typeof m === "object" &&
      m !== null &&
      (m as Record<string, unknown>)["role"] === "assistant"
    ) {
      return (m as Record<string, unknown>)["stopReason"] === "error";
    }
  }
  return false;
}

/**
 * Format a dedicated subprocess run for storage as `RunRecord.output`.
 * Always emits a diagnostic header so empty/timeout runs aren't blank.
 * Parses `pi --mode json` JSONL stdout to render thinking, tool calls, and tool results.
 */
export function formatDedicatedRunOutput(
  stdout: string,
  stderr: string,
  code: number,
  killed: boolean,
  durationS: number,
  truncated = false
): { output: string; blocks: RunOutputBlock[]; hasAgentEnd: boolean; modelFailed: boolean; sessionId: string | null; tailSnippet: string } {
  const header = `[exit=${code} killed=${killed} duration=${durationS}s]` + (truncated ? " [truncated=true]" : "");
  const events: Array<Record<string, unknown>> = [];
  let hasAgentEnd = false;
  let modelFailed = false;
  // The first JSON line in `pi --mode json` is the session header
  // ({ type: "session", id, ... }). Capture its id so the caller can locate
  // the on-disk session file (`<session-dir>/*_${id}.jsonl`) for enter/replay.
  let sessionId: string | null = null;

  for (const line of stdout.split("\n")) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    try {
      const event = JSON.parse(trimmed) as Record<string, unknown>;
      events.push(event);
      if (event["type"] === "agent_end") hasAgentEnd = true;
      if (sessionId === null && event["type"] === "session" && typeof event["id"] === "string") {
        sessionId = event["id"] as string;
      }
    } catch {
      // Non-JSON line — likely a startup banner or error; ignored for rendering.
    }
  }

  const sections: string[] = [header];

  // Prefer the agent_end snapshot (full messages array) when present.
  let messagesToRender: ReadonlyArray<Record<string, unknown>> | null = null;
  for (let i = events.length - 1; i >= 0; i--) {
    const ev = events[i];
    if (ev["type"] === "agent_end" && Array.isArray(ev["messages"])) {
      messagesToRender = ev["messages"] as Array<Record<string, unknown>>;
      modelFailed = endsInModelError(messagesToRender);
      break;
    }
  }

  // Fall back to reconstructing message state from message_*/turn_end events
  // when the stream was cut off before agent_end (e.g. timeout kill).
  //
  // Every `message_update` belongs to the message the last `message_start` opened,
  // so updates are folded into that one open message rather than pushed: pushing
  // per event once turned a timed-out run with 5000+ thinking deltas into 27 MB
  // of duplicated `[thinking]` blocks.
  //
  // Current pi sends only the delta (`assistantMessageEvent`) on `message_update`;
  // the open message is rebuilt from it (see applyAssistantMessageEvent). Older pi
  // sent a cumulative `message` snapshot instead, which simply replaces the open
  // message.
  if (!messagesToRender) {
    const closedMessages: Array<Record<string, unknown>> = [];
    let openMessage: Record<string, unknown> | null = null;
    let partialToolArgs = new Map<number, string>();
    // Whether a message_end has closed a message since the current turn began.
    let closedThisTurn = false;
    for (const ev of events) {
      const t = ev["type"];
      if (t === "message_start") {
        if (openMessage) closedMessages.push(openMessage);
        const m = ev["message"] as Record<string, unknown> | undefined;
        openMessage = m ? copyMessage(m) : null;
        partialToolArgs = new Map();
      } else if (t === "message_update") {
        const m = ev["message"] as Record<string, unknown> | undefined;
        const delta = ev["assistantMessageEvent"] as Record<string, unknown> | undefined;
        if (m) {
          openMessage = m; // legacy: latest snapshot of the same message
        } else if (delta) {
          openMessage ??= { role: "assistant", content: [] };
          openMessage = applyAssistantMessageEvent(openMessage, delta, partialToolArgs);
        }
      } else if (t === "message_end") {
        const m = ev["message"] as Record<string, unknown> | undefined;
        if (m) closedMessages.push(m);
        else if (openMessage) closedMessages.push(openMessage);
        openMessage = null;
        closedThisTurn = true;
      } else if (t === "turn_start") {
        closedThisTurn = false;
      } else if (t === "turn_end") {
        // turn_end repeats the turn's assistant message and tool results. Use them
        // only when the turn's own message_end events were dropped; otherwise they
        // are already in closedMessages, and every finished turn renders twice.
        if (!closedThisTurn) {
          const m = ev["message"] as Record<string, unknown> | undefined;
          if (m) closedMessages.push(m);
          const toolResults = ev["toolResults"];
          if (Array.isArray(toolResults)) {
            for (const tr of toolResults as Array<Record<string, unknown>>) {
              closedMessages.push(tr);
            }
          }
        }
        closedThisTurn = false;
      }
    }
    if (openMessage) closedMessages.push(openMessage);
    if (closedMessages.length > 0) messagesToRender = closedMessages;
  }

  let blocks: RunOutputBlock[] = [];
  if (messagesToRender && messagesToRender.length > 0) {
    blocks = messagesToBlocks(messagesToRender);
    const rendered = renderBlocksToText(blocks);
    if (rendered) sections.push(rendered);
  } else if (stdout.trim().length > 0 && events.length === 0) {
    // No JSON parsed at all — store raw stdout (legacy `pi -p` mode or unexpected output).
    sections.push(stdout.trim());
  }

  if (stderr.trim().length > 0) {
    sections.push(`[stderr]\n${stderr.trim()}`);
  }

  let output = sections.join("\n\n");
  // Extracted before the head-preserving cap below, which discards the tail —
  // exactly the part needed to see what a killed/looping run was doing last.
  const tailSnippet = extractOutputTail(output);
  output = capOutputText(output, RUN_OUTPUT_MAX_BYTES);
  return {
    output,
    blocks: capBlocks(blocks, RUN_OUTPUT_MAX_BYTES),
    hasAgentEnd,
    modelFailed,
    sessionId,
    tailSnippet,
  };
}

/** Copy a message deeply enough that applying deltas never mutates the parsed event. */
function copyMessage(message: Record<string, unknown>): Record<string, unknown> {
  const content = message["content"];
  return {
    ...message,
    content: Array.isArray(content)
      ? content.map((block) => (block && typeof block === "object" ? { ...(block as object) } : block))
      : content,
  };
}

/**
 * Apply one streaming `assistantMessageEvent` from `pi --mode json` to the open
 * assistant message and return it. The wire format carries deltas only, so this is
 * how a run killed mid-stream still shows what the model had produced.
 *
 * `*_end`, `done` and `error` carry the finished block or message and replace what
 * the deltas built. Tool-call arguments stream as partial JSON text, accumulated in
 * `partialToolArgs` (per content index) and shown parsed once they parse, raw before.
 */
export function applyAssistantMessageEvent(
  message: Record<string, unknown>,
  event: Record<string, unknown>,
  partialToolArgs: Map<number, string>
): Record<string, unknown> {
  const type = event["type"];
  if (type === "done" && event["message"] && typeof event["message"] === "object") {
    return event["message"] as Record<string, unknown>;
  }
  if (type === "error" && event["error"] && typeof event["error"] === "object") {
    return event["error"] as Record<string, unknown>;
  }

  const index = event["contentIndex"];
  if (typeof index !== "number" || !Number.isInteger(index) || index < 0) return message;
  if (!Array.isArray(message["content"])) message["content"] = [];
  const content = message["content"] as Array<Record<string, unknown>>;
  // No holes: messagesToBlocks reads every entry. Empty text blocks render as nothing.
  while (content.length < index) content.push({ type: "text", text: "" });

  // Returns the block at `index`, (re)starting it when it is missing or of another kind.
  const blockOf = (kind: "text" | "thinking"): Record<string, unknown> => {
    const existing = content[index];
    if (existing && existing["type"] === kind && typeof existing[kind] === "string") return existing;
    const block = { type: kind, [kind]: "" };
    content[index] = block;
    return block;
  };
  const delta = typeof event["delta"] === "string" ? (event["delta"] as string) : "";

  switch (type) {
    case "text_start":
      blockOf("text");
      break;
    case "text_delta":
      blockOf("text")["text"] += delta;
      break;
    case "text_end":
      if (typeof event["content"] === "string") blockOf("text")["text"] = event["content"];
      break;
    case "thinking_start":
      blockOf("thinking");
      break;
    case "thinking_delta":
      blockOf("thinking")["thinking"] += delta;
      break;
    case "thinking_end":
      if (typeof event["content"] === "string") blockOf("thinking")["thinking"] = event["content"];
      break;
    case "toolcall_start":
      partialToolArgs.set(index, "");
      content[index] = {
        type: "toolCall",
        id: event["id"],
        name: typeof event["toolName"] === "string" ? event["toolName"] : "?",
        arguments: {},
      };
      break;
    case "toolcall_delta": {
      const json = (partialToolArgs.get(index) ?? "") + delta;
      partialToolArgs.set(index, json);
      const existing = content[index];
      const block = existing && existing["type"] === "toolCall" ? existing : { type: "toolCall", name: "?" };
      try {
        block["arguments"] = JSON.parse(json);
      } catch {
        block["arguments"] = json;
      }
      content[index] = block;
      break;
    }
    case "toolcall_end":
      partialToolArgs.delete(index);
      if (event["toolCall"] && typeof event["toolCall"] === "object") {
        content[index] = event["toolCall"] as Record<string, unknown>;
      }
      break;
  }
  return message;
}

/**
 * Last few lines of a run's output, further clamped to a byte budget, for
 * surfacing "what was the agent doing right before it got killed" inside a
 * failure hint — without risking dumping MBs of duplicated content back into
 * a chat notification.
 */
export function extractOutputTail(
  output: string,
  maxLines: number = TAIL_MAX_LINES,
  maxBytes: number = TAIL_MAX_BYTES
): string {
  const trimmed = output.replace(/\s+$/, "");
  if (!trimmed) return "";
  const lines = trimmed.split("\n").slice(-maxLines).join("\n");
  const buf = Buffer.from(lines, "utf8");
  if (buf.length <= maxBytes) return lines;
  let start = buf.length - maxBytes;
  while (start < buf.length && (buf[start] & 0xc0) === 0x80) start++; // don't split a UTF-8 codepoint
  return buf.subarray(start).toString("utf8");
}

/**
 * Locate the on-disk session JSONL written by a dedicated subprocess, given the
 * session id parsed from its JSON output. Session files are named
 * `${fileTimestamp}_${id}.jsonl`, so we scan the dedicated session dir for the
 * single entry ending `_${id}.jsonl`. Returns the absolute path, or null if the
 * id is missing or no matching file exists. Best-effort: any fs error → null.
 */
function resolveDedicatedSessionFile(sessionId: string | null): string | null {
  if (!sessionId) return null;
  try {
    const suffix = `_${sessionId}.jsonl`;
    const match = fs.readdirSync(DEDICATED_SESSION_DIR).find((name) => name.endsWith(suffix));
    return match ? path.join(DEDICATED_SESSION_DIR, match) : null;
  } catch {
    return null;
  }
}

/**
 * Inspect a rendered run output for known failure signatures and return a short
 * actionable hint describing the likely cause. Returns null if no match.
 *
 * Patterns target the things that have actually broken dedicated runs in practice:
 * pi-guardrails path-access blocks (often the bash tool tries to write to /tmp for
 * truncated output and the non-interactive subprocess can't answer the prompt),
 * read-only filesystems, model/connection errors, and unrecognized agent stalls.
 */
export function detectFailureHint(output: string, tailSnippet?: string): string | null {
  // pi-guardrails path-access denial. Two flavours: explicit "no UI to confirm"
  // (mode=ask in a non-interactive subprocess) and the generic block string.
  const noUiMatch = output.match(/Access to ([^\s]+) is blocked \(outside working directory, no UI to confirm\)/);
  if (noUiMatch) {
    return `pi-guardrails blocked access to ${noUiMatch[1]} (no UI to confirm in dedicated subprocess). Add the path to \`pathAccess.allowedPaths\` in ~/.pi/agent/extensions/guardrails.json.`;
  }
  const blockedMatch = output.match(/Access to ([^\s]+) is blocked \(outside working directory\)/);
  if (blockedMatch) {
    return `pi-guardrails blocked access to ${blockedMatch[1]}. Add the path to \`pathAccess.allowedPaths\` in ~/.pi/agent/extensions/guardrails.json or set \`pathAccess.mode\` to "allow".`;
  }
  if (/Read-only file system/.test(output)) {
    return `subprocess reported "Read-only file system" — the dedicated job's writes were rejected. Check sandboxing (bwrap/firejail/etc.) on the pi binary path.`;
  }
  // pi-resmgr stopped the run because it did not get the model; it says why on stderr.
  const noModelMatch = output.match(/\[pi-resmgr\] Stopped: (.+)/);
  if (noModelMatch) return noModelMatch[1];
  if (/Connection error\.|ECONNREFUSED|ENETUNREACH|ETIMEDOUT/.test(output)) {
    return `network/connection error talking to the model provider. Likely transient — the next 10-min retry should clear it.`;
  }
  if (/killed=true/.test(output)) {
    const tail = (tailSnippet ?? extractOutputTail(output)).trim();
    const tailSection = tail ? `\n\nLast output before kill:\n${tail}` : "";

    if (/\[truncated=true\]/.test(output)) {
      return (
        `subprocess produced more than the ${SUBPROCESS_MAX_OUTPUT_MB}MB output cap and was killed — ` +
        `not a time-based timeout. This can happen either from a genuine repeating loop, or (more ` +
        `commonly) from a single large tool-call argument (e.g. rewriting a big file): pi's JSON ` +
        `streaming protocol re-sends the full growing snapshot on every token, so even a healthy, ` +
        `non-looping run can trip this cap on one big edit. Check the tail below: repeated near-identical ` +
        `content points to a loop; a single large argument cut off mid-stream points to the snapshot-resend case.${tailSection}`
      );
    }

    const durationMatch = output.match(/duration=(\d+)s/);
    const durationS = durationMatch ? parseInt(durationMatch[1], 10) : null;
    const thresholdS = DEDICATED_JOB_TIMEOUT_MIN * 60;

    if (durationS !== null && durationS >= thresholdS - TIMEOUT_PROXIMITY_TOLERANCE_S) {
      return `subprocess hit the ${DEDICATED_JOB_TIMEOUT_MIN}-minute timeout without finishing. Either the prompt is too large for one turn, or the agent got stuck in a loop.${tailSection}`;
    }
    if (durationS !== null) {
      return (
        `subprocess was killed after only ${durationS}s — well short of the ${DEDICATED_JOB_TIMEOUT_MIN}-minute ` +
        `timeout, so the timeout is not the cause. Likely an abort signal terminated it early; check for a ` +
        `session restart or the stale-subprocess watchdog around this run's Started/Ended times.${tailSection}`
      );
    }
    return `subprocess was killed (killed=true) but its runtime couldn't be parsed from the output; check Started/Ended and stderr before assuming a ${DEDICATED_JOB_TIMEOUT_MIN}-minute timeout.${tailSection}`;
  }
  return null;
}

/**
 * Convert a flat message array into structured output blocks. This is the core
 * of the transcript renderer: it preserves the role/kind of each piece so that
 * review/replay can re-render them as themed components. `renderBlocksToText`
 * flattens the result back into the legacy bracket-labeled string, and
 * `renderMessages` composes the two for backward-compatible callers.
 */
export function messagesToBlocks(
  messages: ReadonlyArray<Record<string, unknown>>
): RunOutputBlock[] {
  const blocks: RunOutputBlock[] = [];
  for (const m of messages) {
    const role = m["role"];
    if (role === "user") {
      const text = stringifyContent(m["content"]);
      if (text) blocks.push({ kind: "user", text });
    } else if (role === "assistant") {
      const content = m["content"];
      if (Array.isArray(content)) {
        for (const block of content as Array<Record<string, unknown>>) {
          const bt = block["type"];
          if (bt === "text" && typeof block["text"] === "string" && (block["text"] as string).trim()) {
            blocks.push({ kind: "assistant", text: (block["text"] as string).trim() });
          } else if (bt === "thinking" && typeof block["thinking"] === "string" && (block["thinking"] as string).trim()) {
            blocks.push({ kind: "thinking", text: (block["thinking"] as string).trim() });
          } else if (bt === "toolCall") {
            const name = block["name"] as string | undefined;
            const args = block["arguments"];
            const argsText = args === undefined ? "" : (() => {
              try {
                const json = JSON.stringify(args);
                return json.length > 500 ? json.slice(0, 500) + "…" : json;
              } catch {
                return String(args);
              }
            })();
            blocks.push({ kind: "toolCall", name: name ?? "?", args: argsText });
          }
        }
      } else if (typeof content === "string" && content.trim()) {
        blocks.push({ kind: "assistant", text: content.trim() });
      }
    } else if (role === "toolResult") {
      const name = m["toolName"] as string | undefined;
      const text = stringifyContent(m["content"]);
      const isError = m["isError"] === true;
      const truncated = text.length > 1000 ? text.slice(0, 1000) + "…" : text;
      blocks.push({ kind: "toolResult", name: name ?? "?", isError, text: truncated });
    }
  }
  return blocks;
}

/**
 * Flatten structured blocks into the legacy human-readable transcript string
 * (`[assistant]`/`[thinking]`/`[tool: …]`/`[result: …]`). Kept byte-identical to
 * the previous `renderMessages` output so notifications, failure-hint detection,
 * and existing tests are unaffected.
 */
/**
 * The assistant's closing message of a run — what a standalone job actually
 * produced, as opposed to the transcript of how it got there.
 *
 * Reads the last `assistant` block rather than the last block outright: a run
 * normally ends on a toolResult or a thinking block, and the visible answer is
 * the assistant turn behind it. Returns null when the run produced no assistant
 * text at all (timeout kill, immediate error), which callers treat as "nothing
 * worth forwarding" rather than as an empty message.
 */
export function finalAssistantText(blocks: ReadonlyArray<RunOutputBlock> | undefined): string | null {
  if (!blocks) return null;
  for (let i = blocks.length - 1; i >= 0; i--) {
    const block = blocks[i];
    if (block.kind !== "assistant") continue;
    const text = block.text.trim();
    if (text) return text;
  }
  return null;
}

export function renderBlocksToText(blocks: ReadonlyArray<RunOutputBlock>): string {
  const parts: string[] = [];
  for (const b of blocks) {
    switch (b.kind) {
      case "user":
        parts.push(`[user]\n${b.text}`);
        break;
      case "assistant":
        parts.push(`[assistant]\n${b.text}`);
        break;
      case "thinking":
        parts.push(`[thinking]\n${b.text}`);
        break;
      case "toolCall":
        parts.push(`[tool: ${b.name}] ${b.args}`);
        break;
      case "toolResult":
        parts.push(`[result: ${b.name}${b.isError ? " (error)" : ""}]\n${b.text}`);
        break;
    }
  }
  return parts.join("\n\n");
}

/**
 * Serialized size of a single block, used by both caps below.
 */
function blockSize(b: RunOutputBlock): number {
  return b.kind === "toolCall" ? b.name.length + b.args.length : b.text.length;
}

/**
 * Take the last `maxChars` code units of a string without splitting a surrogate
 * pair (which would leave a lone half and render as U+FFFD).
 */
function sliceTail(text: string, maxChars: number): string {
  if (text.length <= maxChars) return text;
  let start = text.length - maxChars;
  const code = text.charCodeAt(start);
  if (code >= 0xdc00 && code <= 0xdfff) start++; // don't start on a low surrogate
  return text.slice(start);
}

/** Mirror of `sliceTail` for the head: never end on a lone high surrogate. */
function sliceHead(text: string, maxChars: number): string {
  if (text.length <= maxChars) return text;
  let end = maxChars;
  const code = text.charCodeAt(end - 1);
  if (code >= 0xd800 && code <= 0xdbff) end--; // don't end on a high surrogate
  return text.slice(0, end);
}

/**
 * Bound the flat `output` string, keeping both ends and eliding the middle.
 *
 * The head matters (it carries the `[exit=… killed=… duration=…s]` diagnostic
 * header that `summarizeIncompleteRun`/`detectFailureHint` parse, plus the
 * opening of the transcript); the tail matters more (the run's conclusion). A
 * head-only cap silently discarded the latter.
 */
export function capOutputText(output: string, maxBytes: number): string {
  if (output.length <= maxBytes) return output;
  const tailBudget = Math.floor(maxBytes * OUTPUT_TAIL_BUDGET_FRACTION);
  const headBudget = maxBytes - tailBudget;
  const head = sliceHead(output, headBudget);
  const tail = sliceTail(output, tailBudget);
  const omitted = output.length - head.length - tail.length;
  return (
    `${head}\n\n[output truncated; full size = ${output.length} bytes, ` +
    `${omitted} bytes omitted from the middle — the end of the run is preserved below]\n\n${tail}`
  );
}

/**
 * Bound the serialized size of a block array, mirroring `capOutputText`'s cap on
 * the flat `output` string, so persisted storage stays bounded even for runaway
 * agents that emit multi-MB thinking traces.
 *
 * Keeps the *head* and the *tail* of the transcript and elides the middle,
 * weighted toward the tail (see `OUTPUT_TAIL_BUDGET_FRACTION`): for a long
 * standalone run the concluding blocks are the report's actual payload, and the
 * previous head-only cap dropped exactly those.
 */
export function capBlocks(blocks: ReadonlyArray<RunOutputBlock>, maxBytes: number): RunOutputBlock[] {
  let total = 0;
  for (const b of blocks) total += blockSize(b);
  if (total <= maxBytes) return [...blocks];

  const tailBudget = Math.floor(maxBytes * OUTPUT_TAIL_BUDGET_FRACTION);

  // Walk backwards, taking whole blocks while they fit the tail budget.
  let tailStart = blocks.length;
  let tailUsed = 0;
  for (let i = blocks.length - 1; i >= 0; i--) {
    const size = blockSize(blocks[i]);
    if (tailUsed + size > tailBudget) break;
    tailUsed += size;
    tailStart = i;
  }

  // A single final block larger than the whole tail budget (e.g. one enormous
  // summary message) would otherwise leave the tail empty and lose the ending
  // entirely — keep that block's own tail instead.
  let clampedLast: RunOutputBlock | null = null;
  if (tailStart === blocks.length) {
    const last = blocks[blocks.length - 1];
    tailStart = blocks.length - 1;
    if (last.kind === "toolCall") {
      clampedLast = { ...last, args: `…${sliceTail(last.args, Math.max(0, tailBudget - last.name.length))}` };
    } else {
      clampedLast = { ...last, text: `…${sliceTail(last.text, tailBudget)}` };
    }
    tailUsed = tailBudget;
  }

  // Fill the remaining budget from the head, forwards.
  const headBudget = maxBytes - tailUsed;
  const head: RunOutputBlock[] = [];
  let headUsed = 0;
  for (let i = 0; i < tailStart; i++) {
    const size = blockSize(blocks[i]);
    if (headUsed + size > headBudget) break;
    headUsed += size;
    head.push(blocks[i]);
  }

  const omitted = tailStart - head.length;
  const tail = clampedLast ? [clampedLast] : blocks.slice(tailStart);
  if (omitted <= 0) return [...head, ...tail];
  const plural = omitted === 1 ? "" : "s";
  const where = head.length > 0 ? "from the middle" : "from the start";
  return [
    ...head,
    { kind: "assistant", text: `[output truncated: ${omitted} block${plural} omitted ${where}]` },
    ...tail,
  ];
}

/**
 * Render a flat message array into a human-readable transcript.
 * Used by both `formatDedicatedRunOutput` and the main-session capture path.
 */
export function renderMessages(messages: ReadonlyArray<Record<string, unknown>>): string {
  return renderBlocksToText(messagesToBlocks(messages));
}

function stringifyContent(content: unknown): string {
  if (typeof content === "string") return content.trim();
  if (Array.isArray(content)) {
    return (content as Array<Record<string, unknown>>)
      .filter((b) => b["type"] === "text" && typeof b["text"] === "string")
      .map((b) => (b["text"] as string).trim())
      .filter(Boolean)
      .join("\n");
  }
  return "";
}
