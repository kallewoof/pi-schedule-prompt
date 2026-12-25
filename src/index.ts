/**
 * pi-schedule-prompt — A pi extension for scheduling agent prompts
 *
 * Provides:
 * - A `schedule_prompt` tool for managing scheduled prompts
 * - A widget displaying all scheduled prompts with status
 * - /schedule-prompt command for interactive management
 * - Ctrl+Alt+P shortcut to toggle widget
 * - Persistence via .pi/schedule-prompts.json
 */

import * as fs from "fs";
import type { ExtensionAPI, ReplacedSessionContext, Theme } from "@mariozechner/pi-coding-agent";
import { getMarkdownTheme } from "@mariozechner/pi-coding-agent";
import type { CronJob, RunOutputBlock, RunRecord, SessionShutdownReason } from "./types.js";
import type { Component } from "@mariozechner/pi-tui";
import { Key } from "@mariozechner/pi-tui";
import { Container, Markdown, Text } from "@mariozechner/pi-tui";
import { CronStorage } from "./storage.js";
import { isNasConfigured, placeJob, plan, URL_ENV } from "./nas.js";
import { CronScheduler, getDedicatedActivity, promoteSessionToResumable, noteContextAgentEnd, noteContextSettled } from "./scheduler.js";
import { createCronTool } from "./tool.js";
import { CronWidget } from "./ui/cron-widget.js";
import { formatLocalDateTime, formatRelativeHint, formatSchedule, sortJobsByNextRun } from "./utils.js";
import { nanoid } from "nanoid";

/**
 * Returns the disabled jobs that should be removed on session shutdown.
 * Only one-shot jobs are eligible — recurring (cron/interval) jobs are kept
 * even when disabled, since users often disable them temporarily while
 * investigating failures and silent deletion would destroy that work.
 */
export function pickJobsToAutoCleanup(jobs: ReadonlyArray<CronJob>): CronJob[] {
  return jobs.filter((j) => !j.enabled && j.type === "once");
}

/**
 * Tear down per-session state on `session_shutdown`. The `reason` is forwarded
 * to `scheduler.stop` so it can preserve in-flight dedicated subprocesses
 * across session-replacement events (`/new`, `/fork`, `/resume`, `/reload`)
 * and only abort them when the host process is actually exiting (`"quit"`).
 *
 * Exported for direct unit-testing; the production caller is the closure-
 * scoped handler inside the default export.
 */
export function cleanupSession(
  scheduler: { stop: (opts?: { reason?: SessionShutdownReason }) => void } | undefined,
  widget: { hide: (ctx: any) => void; destroy: () => void } | undefined,
  ctx: any,
  reason: SessionShutdownReason | undefined
): void {
  if (scheduler) scheduler.stop({ reason });
  if (widget) {
    widget.hide(ctx);
    widget.destroy();
  }
}

/**
 * Resolve the target job id for `/schedule-prompt retry [arg]`.
 *
 * Resolution order:
 * 1. Empty arg → most recent run record's jobId.
 * 2. Numeric arg → N-from-end run record's jobId.
 * 3. Non-numeric arg → first match an existing job's `id` (so "retry <jobId>"
 *    works even with no run history); then fall back to substring match in
 *    run history on jobId / jobName / jobPrompt.
 *
 * Returns the resolved jobId, or `null` if nothing matches. The caller looks
 * the job up in storage and reports if it no longer exists.
 */
export function resolveRetryTarget(
  arg: string,
  jobs: ReadonlyArray<CronJob>,
  history: ReadonlyArray<RunRecord>
): string | null {
  if (!arg) {
    return history.length === 0 ? null : history[history.length - 1].jobId;
  }
  if (/^\d+$/.test(arg)) {
    const n = parseInt(arg, 10);
    const idx = history.length - n;
    return idx >= 0 && idx < history.length ? history[idx].jobId : null;
  }
  // 1) Exact current-job id match — lets the user retry by id even with no history.
  const directJob = jobs.find((j) => j.id === arg);
  if (directJob) return directJob.id;
  // 2) Exact run-record jobId match.
  for (let i = history.length - 1; i >= 0; i--) {
    if (history[i].jobId === arg) return history[i].jobId;
  }
  // 3) Substring on history jobName / jobPrompt.
  const lower = arg.toLowerCase();
  for (let i = history.length - 1; i >= 0; i--) {
    const r = history[i];
    if (r.jobName.toLowerCase().includes(lower) || r.jobPrompt.toLowerCase().includes(lower)) {
      return r.jobId;
    }
  }
  // 4) Substring on current job names — useful for jobs that have never run yet.
  const byName = jobs.find((j) => j.name.toLowerCase().includes(lower));
  return byName ? byName.id : null;
}

/**
 * How `CronScheduler.runJobNow` will actually dispatch this job, for the
 * `/schedule-prompt retry` acknowledgement.
 *
 * Must stay in lockstep with runJobNow's branches: `command` → detached cron-run.ts,
 * `dedicatedContext` OR `standalone` → `pi` subprocess, everything else → the
 * live agent session. The point of showing it is to make a wrong dispatch
 * visible, so it must not lie: this previously tested only `dedicatedContext`
 * and so reported both standalone and command jobs as "main session".
 */
export function describeJobDispatch(job: CronJob): string {
  if (job.command) return "cron runner, outside pi";
  if (job.dedicatedContext || job.standalone) return "dedicated subprocess";
  return "main session";
}

/**
 * Resolve a `/schedule-prompt replay [arg]` argument to a stored RunRecord.
 * Mirrors `resolveRetryTarget` semantics so the same arg syntax works in both
 * subcommands. Returns `null` when nothing matches.
 */
export function resolveReplayTarget(
  arg: string,
  history: ReadonlyArray<RunRecord>
): RunRecord | null {
  if (history.length === 0) return null;
  if (!arg) return history[history.length - 1];
  if (/^\d+$/.test(arg)) {
    const n = parseInt(arg, 10);
    const idx = history.length - n;
    return idx >= 0 && idx < history.length ? history[idx] : null;
  }
  // Exact per-run id match first — this is what a notification's replay link
  // actually points at (RunRecord.id, unique per fire).
  for (let i = history.length - 1; i >= 0; i--) {
    if (history[i].id === arg) return history[i];
  }
  // Exact run-record jobId match next — preserves older/external links that
  // only carry the job id (falls back to the newest run for that job).
  for (let i = history.length - 1; i >= 0; i--) {
    if (history[i].jobId === arg) return history[i];
  }
  // Substring match on jobName / jobPrompt (most recent wins).
  const lower = arg.toLowerCase();
  for (let i = history.length - 1; i >= 0; i--) {
    const r = history[i];
    if (r.jobName.toLowerCase().includes(lower) || r.jobPrompt.toLowerCase().includes(lower)) {
      return r;
    }
  }
  return null;
}

/**
 * Wrap text in the theme's normal foreground color for display via `ctx.ui.notify`.
 *
 * `notify(_, "info")` routes to the TUI's `showStatus`, which renders the whole
 * string with `theme.fg("dim", …)` — fine for one-line status, but it makes
 * multi-line report bodies blend into the background. Pre-coloring the body with
 * the high-contrast "text" color overrides that dim wrapper. Falls back to the
 * raw string when no theme is available (e.g. RPC/JSON modes).
 */
function readableNotify(ctx: any, text: string): string {
  const theme = ctx?.ui?.theme;
  return theme && typeof theme.fg === "function" ? theme.fg("text", text) : text;
}

/** Format a RunRecord for display in `/schedule-prompt replay`. */
export function formatReplayRecord(record: RunRecord): string {
  const start = new Date(record.startTime).toLocaleString();
  const end = new Date(record.endTime).toLocaleString();
  return [
    `Job:      ${record.jobName}`,
    `Schedule: ${record.schedule}`,
    `Prompt:   ${record.jobPrompt}`,
    `Type:     ${record.jobType}   Status: ${record.status}`,
    "",
    "─── Output ──────────────────────────────────────────────────────",
    record.output || "(no output captured)",
    "─────────────────────────────────────────────────────────────────",
    "",
    `Started: ${start}`,
    `Ended:   ${end}`,
  ].join("\n");
}

/**
 * Payloads for the three subprocess status readouts. Emitted as the `data` of a
 * custom entry on the bound session, or as the `details` of a custom message on
 * the cross-context RPC path — one shared renderer handles both. `text` is the
 * plain-text form the scheduler also carries so the session file stays legible;
 * the renderers build from the structured fields instead.
 */
export interface BeginDetails {
  jobId: string;
  jobName: string;
  prompt: string;
  startTime?: string;
  text?: string;
}

export interface EndDetails {
  jobId: string;
  runId?: string;
  jobName: string;
  failureHint?: string;
  startTime?: string;
  endTime?: string;
  text?: string;
}

export interface CommandEndDetails {
  jobId: string;
  jobName: string;
  status: "success" | "error";
  exitCode: number | null;
  killed: boolean;
  stdout: string;
  stderr: string;
  startTime?: string;
  endTime?: string;
  text?: string;
}

/**
 * Details payload for a `scheduled_report` custom message. The rich body lives
 * here (not in `content`) so `convertToLlm` — which turns a custom message into
 * a user message using only `content` — never feeds the whole transcript into
 * the model's context. The renderer reads this to build the themed component.
 */
export interface ReportDetails {
  jobName: string;
  schedule: string;
  jobPrompt: string;
  jobType: string;
  status: string;
  /** ISO strings, pre-localized by the caller for display. */
  startTime: string;
  endTime: string;
  /** Structured transcript; absent for older records / command runs. */
  blocks?: RunOutputBlock[];
  /** Flat fallback rendered as markdown when `blocks` is absent. */
  output?: string;
  /** Navigation footer lines (e.g. "N more reports awaiting review …"). */
  navLines?: string[];
}

/**
 * Produce a concise, human-readable explanation for why a run's transcript ends
 * abruptly, derived from the `[exit=… killed=… duration=…s] [truncated=true]`
 * diagnostic header that `formatDedicatedRunOutput` prepends to `output`. The
 * structured `blocks` deliberately omit that header (it isn't part of the
 * conversation), so the report renderer would otherwise show a killed run just
 * stopping mid-tool with no explanation. Returns a banner string; falls back to
 * a generic message when the header carries no usable markers.
 */
export function summarizeIncompleteRun(output: string | undefined): string {
  const head = (output ?? "").split("\n", 1)[0] ?? "";
  const killed = /killed=true/.test(head);
  const truncated = /\[truncated=true\]/.test(head);
  const durMatch = head.match(/duration=(\d+)s/);
  const dur = durMatch ? `${durMatch[1]}s` : null;
  const exitMatch = head.match(/exit=(\d+)/);
  const exit = exitMatch ? exitMatch[1] : null;
  const after = dur ? ` after ${dur}` : "";
  if (killed && truncated) {
    return (
      `This run was terminated${after} because it exceeded the dedicated-subprocess ` +
      `output cap — not a time-based timeout — so the transcript above stops where it ` +
      `was cut off and is incomplete. This is commonly a single large edit: pi's JSON ` +
      `streaming re-sends the whole growing message on every token, so one big tool ` +
      `argument can trip the cap. Use /schedule-prompt enter to open the session, or ` +
      `re-run the job.`
    );
  }
  if (killed) {
    return `This run was terminated${after} before it finished, so the transcript above is incomplete.`;
  }
  if (exit && exit !== "0") {
    return `This run exited with code ${exit}${after}; the transcript above may be incomplete.`;
  }
  return `This run ended with an error; the transcript above may be incomplete.`;
}

/**
 * Build the themed component tree for a report, mirroring how a live session
 * renders assistant text, thinking, and tool activity. `theme` is the live Theme
 * passed to message renderers; `getMarkdownTheme()` supplies the markdown palette
 * bound to the active theme.
 */
export function buildReportComponent(details: ReportDetails, theme: any): Container {
  const container = new Container();
  const mdTheme = getMarkdownTheme();
  const textStyle = { color: (t: string) => theme.fg("text", t) };

  // Header — mirrors formatReplayRecord's field block.
  const statusColor = details.status === "success" ? "success" : "warning";
  container.addChild(new Text(theme.fg("accent", `📋 ${details.jobName}`), 0, 0));
  container.addChild(
    new Text(
      theme.fg("dim", `${details.jobType} · `) +
        theme.fg(statusColor, details.status) +
        theme.fg("dim", `  ·  ${details.schedule}`),
      0,
      0
    )
  );
  container.addChild(new Text(theme.fg("dim", `Prompt: ${details.jobPrompt}`), 0, 0));
  container.addChild(new Text(theme.fg("dim", "─".repeat(60)), 0, 0));

  const blocks = details.blocks;
  if (blocks && blocks.length > 0) {
    for (const b of blocks) {
      switch (b.kind) {
        case "assistant":
          container.addChild(new Markdown(b.text, 0, 0, mdTheme, textStyle));
          break;
        case "thinking":
          container.addChild(
            new Markdown(b.text, 0, 0, mdTheme, {
              color: (t: string) => theme.fg("thinkingText", t),
              italic: true,
            })
          );
          break;
        case "user":
          container.addChild(
            new Markdown(b.text, 0, 0, mdTheme, { color: (t: string) => theme.fg("dim", t) })
          );
          break;
        case "toolCall": {
          const args = b.args.length > 120 ? b.args.slice(0, 120) + "…" : b.args;
          container.addChild(
            new Text(theme.fg("accent", `⚙ ${b.name}`) + (args ? theme.fg("dim", ` ${args}`) : ""), 0, 0)
          );
          break;
        }
        case "toolResult": {
          const oneLine = b.text.replace(/\s*\n\s*/g, " ").trim();
          const clamped = oneLine.length > 200 ? oneLine.slice(0, 200) + "…" : oneLine;
          container.addChild(
            new Text(theme.fg(b.isError ? "warning" : "dim", `  ↳ ${clamped}`), 0, 0)
          );
          break;
        }
      }
    }
  } else {
    // Older record or command run: no structured blocks — render the flat
    // output string as markdown so it still gets emphasis/code formatting.
    container.addChild(new Markdown(details.output || "(no output captured)", 0, 0, mdTheme, textStyle));
  }

  // A run that didn't finish cleanly ends its transcript abruptly (often
  // mid-tool). Surface why here — the diagnostic header lives in `output`, not
  // in `blocks`, so without this the report would just stop with no explanation.
  if (details.status !== "success") {
    container.addChild(new Text("", 0, 0));
    container.addChild(
      new Markdown(`⚠ ${summarizeIncompleteRun(details.output)}`, 0, 0, mdTheme, {
        color: (t: string) => theme.fg("warning", t),
      })
    );
  }

  container.addChild(new Text(theme.fg("dim", "─".repeat(60)), 0, 0));
  container.addChild(
    new Text(theme.fg("dim", `Started: ${details.startTime}   Ended: ${details.endTime}`), 0, 0)
  );
  for (const line of details.navLines ?? []) {
    container.addChild(new Text(theme.fg("dim", line), 0, 0));
  }
  return container;
}

/**
 * Build the `ReportDetails` payload from a stored run record plus the navigation
 * footer lines for the current review/replay position.
 */
export function buildReportDetails(record: RunRecord, navLines: string[]): ReportDetails {
  return {
    jobName: record.jobName,
    schedule: record.schedule,
    jobPrompt: record.jobPrompt,
    jobType: record.jobType,
    status: record.status,
    startTime: new Date(record.startTime).toLocaleString(),
    endTime: new Date(record.endTime).toLocaleString(),
    blocks: record.blocks,
    output: record.output,
    navLines,
  };
}

/**
 * Emit a report to the transcript as a themed `scheduled_report` message when
 * `pi.sendMessage` is available, otherwise fall back to the plain-text transient
 * notification (RPC/print modes). The rich body goes in `details`; `content`
 * carries only a short LLM-visible summary, and `triggerTurn: false` keeps a
 * review/replay from starting a model turn. Returns true if the rich path was used.
 */
function emitReport(
  pi: ExtensionAPI,
  ctx: any,
  record: RunRecord,
  navLines: string[]
): boolean {
  const piAny = pi as any;
  const hasSend = typeof piAny.sendMessage === "function";
  const hasTheme = ctx?.ui?.theme && typeof ctx.ui.theme.fg === "function";
  if (hasSend && hasTheme) {
    const when = new Date(record.endTime).toLocaleString();
    piAny.sendMessage(
      {
        customType: "scheduled_report",
        content: [{ type: "text" as const, text: `Reviewed report: ${record.jobName} (${when})` }],
        display: true,
        details: buildReportDetails(record, navLines),
      },
      { triggerTurn: false }
    );
    return true;
  }
  const nav = navLines.length > 0 ? `\n\n${navLines.join("\n")}` : "";
  ctx.ui.notify(readableNotify(ctx, `${formatReplayRecord(record)}${nav}`), "info");
  return false;
}

async function handleReplay(
  arg: string,
  ctx: any,
  storage: CronStorage,
  refresh: (ctx: any) => void,
  pi: ExtensionAPI
): Promise<void> {
  const history = storage.getRunHistory();
  if (history.length === 0) {
    ctx.ui.notify("No run history available yet — runs are recorded as jobs complete.", "info");
    return;
  }
  const record = resolveReplayTarget(arg, history);
  if (!record) {
    ctx.ui.notify("No matching run found.", "error");
    return;
  }
  emitReport(pi, ctx, record, []);
  // Viewing a standalone report's output clears it from the pending indicator
  // and primes it as the target for a no-arg `enter`.
  if (record.standalone) {
    storage.setLastReplayedReportId(record.id);
    if (!record.acknowledged) {
      storage.acknowledgeRun(record.id);
      refresh(ctx);
    }
  }
}

/**
 * Replay the next unread standalone report (oldest first), mark it read, and
 * remember it as the target for a no-arg `enter`. Lets the user walk the queue
 * with repeated `/schedule-prompt review` calls without naming a target.
 */
async function handleReview(
  ctx: any,
  storage: CronStorage,
  refresh: (ctx: any) => void,
  pi: ExtensionAPI
): Promise<void> {
  const reports = storage.getUnacknowledgedReports();
  if (reports.length === 0) {
    ctx.ui.notify("No reports awaiting review.", "info");
    return;
  }
  const record = reports[0];
  storage.acknowledgeRun(record.id);
  storage.setLastReplayedReportId(record.id);
  refresh(ctx);
  const remaining = reports.length - 1;
  const enterHint = record.sessionFilePath
    ? "/schedule-prompt enter to open this report's session"
    : "";
  const navLines: string[] = [];
  if (remaining > 0) {
    navLines.push(`${remaining} more report${remaining > 1 ? "s" : ""} awaiting review — /schedule-prompt review for the next.`);
  } else {
    navLines.push("That was the last report awaiting review.");
  }
  if (enterHint) navLines.push(enterHint);
  // Renders the report as a themed transcript message when supported; the notify
  // fallback (RPC/print modes) combines body + nav into one slot since pi's
  // notify is a single-slot transient that would otherwise clobber the body.
  emitReport(pi, ctx, record, navLines);
}

/** Format the list of standalone reports awaiting review for `/schedule-prompt reports`. */
export function formatReportsList(reports: ReadonlyArray<RunRecord>): string {
  const lines = [`Reports available (${reports.length}):`, ""];
  for (const r of reports) {
    const when = formatLocalDateTime(new Date(r.endTime));
    const statusMark = r.status === "success" ? "✓" : "⚠";
    lines.push(`${statusMark} ${r.jobName} (${r.jobId})  •  ${when}`);
    const enterable = r.sessionFilePath ? "enter to open · " : "";
    lines.push(`    ${enterable}replay to read · dismiss to clear`);
  }
  lines.push("");
  lines.push("Use: /schedule-prompt enter|replay|dismiss [N|jobId|substring]");
  return lines.join("\n");
}

async function handleReports(ctx: any, storage: CronStorage): Promise<void> {
  const reports = storage.getUnacknowledgedReports();
  if (reports.length === 0) {
    ctx.ui.notify("No reports awaiting review.", "info");
    return;
  }
  ctx.ui.notify(readableNotify(ctx, formatReportsList(reports)), "info");
}

export async function handleEnter(
  arg: string,
  ctx: any,
  storage: CronStorage,
  refresh: (ctx: any) => void
): Promise<void> {
  const reports = storage.getRunHistory().filter((r) => r.standalone);
  if (reports.length === 0) {
    ctx.ui.notify("No standalone report sessions recorded.", "info");
    return;
  }
  let record: RunRecord | null;
  if (arg) {
    record = resolveReplayTarget(arg, reports);
  } else {
    // No target: prefer the last reviewed/replayed report, falling back to the
    // most recent one when nothing has been reviewed yet (or it aged out).
    const lastId = storage.getLastReplayedReportId();
    record = (lastId && reports.find((r) => r.id === lastId)) || resolveReplayTarget("", reports);
  }
  if (!record) {
    ctx.ui.notify("No matching report found.", "error");
    return;
  }
  if (!record.sessionFilePath) {
    ctx.ui.notify(
      `No session file was captured for "${record.jobName}". Use /schedule-prompt replay ${record.jobId} to read its output instead.`,
      "error"
    );
    return;
  }
  if (!fs.existsSync(record.sessionFilePath)) {
    ctx.ui.notify(
      `The session file for "${record.jobName}" no longer exists on disk. Use /schedule-prompt replay ${record.jobId} to read the captured output.`,
      "error"
    );
    return;
  }
  if (typeof ctx.switchSession !== "function") {
    ctx.ui.notify("Entering a report session isn't supported in this mode.", "error");
    return;
  }
  // Promote the dedicated session into the resumable dir so `pi --resume` lists
  // it and it survives a crash or run-history eviction. Best-effort: on failure
  // fall back to entering the segregated file in place.
  let enterPath = record.sessionFilePath;
  try {
    enterPath = promoteSessionToResumable(record.sessionFilePath, ctx.cwd ?? process.cwd());
    storage.setRunRecordSessionPath(record.id, enterPath);
  } catch (e) {
    ctx.ui.notify(
      `Couldn't make this session resumable: ${(e as Error).message}. Entering in place.`,
      "warn"
    );
  }
  // Acknowledge before switching: once switchSession replaces the session this
  // extension instance is torn down, so do the state write first.
  storage.acknowledgeRun(record.id);
  refresh(ctx);
  const name = `${record.jobName} (${formatLocalDateTime(new Date(record.startTime))})`;
  // Name the replacement session so it is identifiable in `pi --resume`. Typed (not `any`)
  // on purpose: this callback used to call a method ReplacedSessionContext never had, and
  // because a throw here propagates out of switchSession — which pi treats as a fatal runtime
  // error and exits the process — `enter` silently killed pi. Keep both guards: the type so
  // the mistake can't recur, the catch so nothing cosmetic can ever take the process down.
  const result = await ctx.switchSession(enterPath, {
    withSession: async (sctx: ReplacedSessionContext) => {
      try {
        sctx.setSessionName(name);
      } catch {
        // Naming is cosmetic — the switch has already happened. Leave it unnamed.
      }
    },
  });
  if (result?.cancelled) {
    ctx.ui.notify("Entering report session cancelled.", "info");
  }
}

async function handleDismiss(
  arg: string,
  ctx: any,
  storage: CronStorage,
  refresh: (ctx: any) => void
): Promise<void> {
  if (!arg || arg === "all") {
    const n = storage.getUnacknowledgedReports().length;
    storage.acknowledgeAllReports();
    refresh(ctx);
    ctx.ui.notify(n > 0 ? `Dismissed ${n} report${n > 1 ? "s" : ""}.` : "No reports to dismiss.", "info");
    return;
  }
  const reports = storage.getRunHistory().filter((r) => r.standalone);
  const record = resolveReplayTarget(arg, reports);
  if (!record) {
    ctx.ui.notify("No matching report found.", "error");
    return;
  }
  storage.acknowledgeRun(record.id);
  refresh(ctx);
  ctx.ui.notify(`Dismissed report: ${record.jobName}.`, "info");
}

/**
 * Format the current dedicated-prompt activity for `/schedule-prompt ps`.
 * Pure helper to keep the command body trivial and testable.
 */
export function formatPsOutput(
  activity: { inFlight: ReadonlyArray<{ jobId: string; jobName: string; prompt: string; startTime: string }>; queuedRetries: ReadonlyArray<string> },
  now: Date = new Date()
): string {
  const { inFlight, queuedRetries } = activity;
  if (inFlight.length === 0 && queuedRetries.length === 0) {
    return "No dedicated prompts running and no retries queued.";
  }
  const lines: string[] = [];
  if (inFlight.length > 0) {
    lines.push(`Running dedicated prompts (${inFlight.length}):`);
    lines.push("");
    for (const e of inFlight) {
      const startedAt = new Date(e.startTime);
      const elapsedS = Math.max(0, Math.round((now.getTime() - startedAt.getTime()) / 1000));
      const elapsed =
        elapsedS < 60
          ? `${elapsedS}s`
          : elapsedS < 3600
          ? `${Math.floor(elapsedS / 60)}m ${elapsedS % 60}s`
          : `${Math.floor(elapsedS / 3600)}h ${Math.floor((elapsedS % 3600) / 60)}m`;
      const promptPreview = e.prompt.length > 80 ? e.prompt.slice(0, 80) + "…" : e.prompt;
      lines.push(`  ▸ ${e.jobName} (${e.jobId})`);
      lines.push(`    Started: ${formatLocalDateTime(startedAt)}  •  Elapsed: ${elapsed}`);
      lines.push(`    Prompt:  ${promptPreview}`);
      lines.push("");
    }
  }
  if (queuedRetries.length > 0) {
    lines.push(`Queued retries (will fire when the running run finishes): ${queuedRetries.join(", ")}`);
  }
  return lines.join("\n").trimEnd();
}

async function handleRetry(
  arg: string,
  ctx: any,
  storage: CronStorage,
  scheduler: CronScheduler
): Promise<void> {
  const jobs = storage.getAllJobs();
  const history = storage.getRunHistory();
  const targetId = resolveRetryTarget(arg, jobs, history);
  if (!targetId) {
    ctx.ui.notify(
      arg
        ? `No job or run matches "${arg}".`
        : "No run history yet — nothing to retry.",
      "error"
    );
    return;
  }
  const job = storage.getJob(targetId);
  if (!job) {
    ctx.ui.notify(`Job ${targetId} no longer exists. Cannot retry.`, "error");
    return;
  }
  // Show the resolved dispatch up front so it's visible in chat history. If
  // the user reports "ran in main session despite dedicatedContext", we can
  // see what the scheduler actually saw at retry time.
  const ctxLabel = describeJobDispatch(job);
  // Fire-and-forget: scheduled_prompt_begin / _end notifications carry the result.
  void scheduler
    .runJobNow(job.id)
    .then((disposition) => {
      if (disposition === "queued") {
        ctx.ui.notify(
          `${job.name} (${job.id}, ${ctxLabel}) is currently running; retry queued — it will fire when the current run finishes.`,
          "info"
        );
      } else {
        ctx.ui.notify(`Retrying ${job.name} (${job.id}, ${ctxLabel})…`, "info");
      }
    })
    .catch((err) => {
      ctx.ui.notify(
        `Retry failed to start: ${err instanceof Error ? err.message : String(err)}`,
        "error"
      );
    });
}

/**
 * The chat a command acts for, which decides about NAS credentials. In a terminal
 * it is typed by whoever owns this machine, so it may act for the job's own chat.
 */
function callerOf(ctx: { mode?: string; context?: string }, job: CronJob): string | undefined {
  return ctx.mode === "tui" ? job.targetContext : ctx.context;
}

/**
 * `/schedule-prompt to-nas`: move existing plain reminders from the crontab to the
 * NAS. Only shows what would happen unless `confirmed`.
 */
export async function handleToNas(
  confirmed: boolean,
  ctx: { mode?: string; context?: string; ui: { notify(message: string, type?: "info" | "warning" | "error"): void } },
  storage: CronStorage,
  scheduler: CronScheduler
): Promise<void> {
  if (!isNasConfigured()) {
    ctx.ui.notify(`${URL_ENV} is not set, so there is no NAS to move reminders to.`, "error");
    return;
  }
  const lines: string[] = [];
  let movable = 0;
  let failed = false;
  for (const job of storage.getAllJobs()) {
    if (!job.command || !job.enabled || job.nasId) continue;
    const caller = callerOf(ctx, job);
    try {
      if (job.type === "once" && new Date(job.schedule).getTime() <= Date.now()) {
        lines.push(`– ${job.name}: stays, its time has passed`);
        continue;
      }
      const planned = plan(job, caller);
      if ("reason" in planned) {
        lines.push(`– ${job.name}: stays, ${planned.reason}`);
        continue;
      }
      movable++;
      if (confirmed) {
        // On the NAS first. Only then does the job lose its crontab entry.
        const { nasId } = await placeJob(job, job, caller);
        storage.updateJob(job.id, { nasId });
        scheduler.updateJob(job.id, { ...job, nasId });
      }
      lines.push(`${confirmed ? "✓" : "→"} ${job.name}: ${confirmed ? "moved to" : "would move to"} the NAS`);
    } catch (error) {
      failed = true;
      lines.push(`✗ ${job.name}: stays in the crontab. ${error instanceof Error ? error.message : String(error)}`);
    }
  }
  if (lines.length === 0) lines.push("There are no command jobs in the crontab.");
  if (!confirmed && movable > 0) lines.push("", "To move them: /schedule-prompt to-nas confirm");
  ctx.ui.notify(lines.join("\n"), failed ? "warning" : "info");
}

export default async function (pi: ExtensionAPI) {
  let storage: CronStorage;
  let scheduler: CronScheduler;
  let widget: CronWidget;
  let widgetVisible = true;
  let storageForVisibility: CronStorage | undefined;
  // The latest interactive session ctx, captured on session_start. Used to drive
  // the persistent "reports available" footer + widget from background events
  // (e.g. a standalone run completing) that don't carry their own ctx.
  let sessionCtx: any;

  /**
   * Recompute the persistent "reports available" indicator: a footer status
   * entry (always visible) plus the widget banner. Safe to call with a stale or
   * absent ctx — the footer write is best-effort.
   */
  const refreshReportIndicator = (ctx: any) => {
    if (!storage) return;
    const n = storage.getUnacknowledgedReports().length;
    try {
      ctx?.ui?.setStatus?.(
        "schedule-reports",
        n > 0 ? `📋 ${n} report${n > 1 ? "s" : ""} available — /schedule-prompt review` : undefined
      );
    } catch {
      // ui may be unavailable (rpc/print modes) or the ctx may be stale after a
      // session swap — the indicator is non-critical, so swallow.
    }
    // Re-render the widget so the banner appears/updates. show() re-evaluates
    // visibility (it now stays visible when reports are pending even with no
    // jobs); only force it when the user hasn't hidden the widget.
    if (widgetVisible && widget && ctx?.ui) {
      widget.show(ctx);
    }
  };

  // A standalone run completing emits a "cron:change"; refresh the indicator
  // against the live session ctx. Subscribed once (not per-session) so it
  // doesn't accumulate across session swaps.
  pi.events.on("cron:change", () => refreshReportIndicator(sessionCtx));

  // Register custom message renderer for scheduled prompts
  pi.registerMessageRenderer("scheduled_prompt", (message, _options, theme) => {
    const details = message.details as { jobId: string; jobName: string; prompt: string } | undefined;
    const jobName = details?.jobName || "Unknown";
    const prompt = details?.prompt || "";

    return new Text(
      theme.fg("accent", `🕐 Scheduled: ${jobName}`) +
      (prompt ? theme.fg("dim", ` → "${prompt}"`) : ""),
      0,
      0
    );
  });

  // The three subprocess status readouts below are emitted as custom *entries*
  // (pi.appendEntry) on the bound session and as custom *messages* only on the
  // cross-context RPC path — see CronScheduler.notifyJobStatus() for why. Both
  // renderer kinds are registered against one shared builder per type: entries so
  // the live path renders, messages so cross-context sends and sessions recorded
  // before the switch still render instead of falling back to raw text.
  // Entry payload arrives as `entry.data`, message payload as `message.details`.
  const registerStatusRenderer = <T>(
    customType: string,
    build: (details: T | undefined, theme: Theme) => Component
  ) => {
    pi.registerMessageRenderer(customType, (message, _options, theme) =>
      build(message.details as T | undefined, theme)
    );
    pi.registerEntryRenderer(customType, (entry, _options, theme) =>
      build(entry.data as T | undefined, theme)
    );
  };

  registerStatusRenderer<BeginDetails>("scheduled_prompt_begin", (details, theme) => {
    const ts = details?.startTime ? formatLocalDateTime(new Date(details.startTime)) : "";
    return new Text(
      theme.fg("accent", `⏳ [Scheduled Prompt] Processing begins: ${details?.jobName ?? "Unknown"}`) +
      (ts ? theme.fg("dim", ` [${ts}]`) : "") +
      (details?.prompt ? theme.fg("dim", ` → "${details.prompt}"`) : ""),
      0,
      0
    );
  });

  registerStatusRenderer<EndDetails>("scheduled_prompt_end", (details, theme) => {
    const container = new Container();
    const headColor = details?.failureHint ? "warning" : "success";
    const headIcon = details?.failureHint ? "⚠" : "✓";
    const headText = details?.failureHint
      ? `[Scheduled Prompt] Processing ended (failed).`
      : `[Scheduled Prompt] Processing ended.`;
    let timing = "";
    if (details?.startTime && details?.endTime) {
      const startMs = new Date(details.startTime).getTime();
      const endMs = new Date(details.endTime).getTime();
      const durationS = Math.max(0, Math.round((endMs - startMs) / 1000));
      timing = ` [${formatLocalDateTime(new Date(details.endTime))}, ${durationS}s]`;
    } else if (details?.endTime) {
      timing = ` [${formatLocalDateTime(new Date(details.endTime))}]`;
    }
    container.addChild(
      new Text(
        theme.fg(headColor, `${headIcon} ${headText}`) +
          theme.fg("dim", `${timing} See /schedule-prompt replay ${details?.runId ?? details?.jobId ?? ""} to review.`),
        0,
        0
      )
    );
    if (details?.failureHint) {
      container.addChild(new Text(theme.fg("warning", `   ↳ ${details.failureHint}`), 0, 0));
    }
    return container;
  });

  registerStatusRenderer<CommandEndDetails>("scheduled_prompt_command_end", (details, theme) => {
    const container = new Container();
    const success = details?.status === "success";
    const icon = success ? theme.fg("success", "$") : theme.fg("error", "✗");
    const name = details?.jobName ?? "command";
    let durationS = 0;
    if (details?.startTime && details?.endTime) {
      durationS = Math.max(0, Math.round(
        (new Date(details.endTime).getTime() - new Date(details.startTime).getTime()) / 1000
      ));
    }
    const meta = success
      ? `(${durationS}s)`
      : `(exit=${details?.exitCode ?? "?"}${details?.killed ? ", killed" : ""}, ${durationS}s)`;
    container.addChild(new Text(`${icon} ${theme.fg("text", name)} ${theme.fg("dim", meta)}`, 0, 0));
    const stdout = details?.stdout ?? "";
    const stderr = details?.stderr ?? "";
    if (stdout) container.addChild(new Text(stdout, 0, 0));
    if (stderr) container.addChild(new Text(theme.fg("warning", stderr), 0, 0));
    return container;
  });

  // Renders a standalone report (via /schedule-prompt review|replay) into the
  // transcript as a themed transcript: markdown prose, italic thinking, and
  // compact tool rows — reusing pi's own Markdown renderer + theme.
  pi.registerMessageRenderer("scheduled_report", (message, _options, theme) => {
    const details = message.details as ReportDetails | undefined;
    if (!details) return new Text("", 0, 0);
    return buildReportComponent(details, theme);
  });

  // Register the tool once with getter functions.
  // Lazy-init storage/scheduler so the tool works in --mode rpc where session_start never fires.
  const getStorage = () => {
    if (!storage) {
      storage = new CronStorage(process.cwd());
      storageForVisibility = storage;
      widgetVisible = storage.getWidgetVisible();
    }
    return storage;
  };
  const getScheduler = () => {
    if (!scheduler) {
      getStorage(); // ensure storage is initialized first
      scheduler = new CronScheduler(storage, pi);
      scheduler.start();
    }
    return scheduler;
  };
  const tool = createCronTool(getStorage, getScheduler);
  pi.registerTool(tool);

  // --- Session initialization ---

  const initializeSession = (ctx: any) => {
    // Create storage and scheduler
    sessionCtx = ctx;
    storage = new CronStorage(ctx.cwd);
    storageForVisibility = storage;
    widgetVisible = storage.getWidgetVisible();
    scheduler = new CronScheduler(storage, pi);
    scheduler.hasContextSessions = ctx.mode === undefined || ctx.mode === "rpc";
    widget = new CronWidget(storage, scheduler, pi, () => widgetVisible);

    // Load and start all enabled jobs
    scheduler.start();

    // Show widget
    if (widgetVisible) {
      widget.show(ctx);
    }

    // Restore the persistent report indicator from any reports left unread by a
    // previous session (e.g. completed while the app was closed).
    refreshReportIndicator(ctx);
  };

  const cleanupForSession = (ctx: any, reason: SessionShutdownReason | undefined) => {
    cleanupSession(scheduler, widget, ctx, reason);
  };

  const autoCleanupDisabledJobs = () => {
    if (!storage) return;
    const removed = pickJobsToAutoCleanup(storage.getAllJobs());
    for (const job of removed) {
      storage.removeJob(job.id);
    }
    if (removed.length > 0) {
      console.log(`Auto-cleanup: removing ${removed.length} disabled one-shot job(s)`);
    }
  };

  // --- Lifecycle events ---

  pi.on("session_start", async (_event, ctx) => {
    initializeSession(ctx);
  });

  pi.on("session_shutdown", async (event, ctx) => {
    autoCleanupDisabledJobs();
    cleanupForSession(ctx, event.reason as SessionShutdownReason | undefined);
  });

  pi.on("agent_start", async (_event) => {
    if (scheduler) {
      scheduler.notifyAgentStart();
    }
  });

  // The note* calls report on behalf of this session, whichever instance sent the
  // prompt: ours may be retired, or may never have heard of the job.
  pi.on("agent_end", async (event, ctx) => {
    noteContextAgentEnd(ctx.context, event.messages);
    if (scheduler) {
      scheduler.notifyAgentEnd(event.messages);
    }
  });

  // agent_settled fires once the session is fully idle (no continuation, compaction,
  // or retry pending) — unlike agent_end, which fires per-turn while the run is still
  // active. On runtimes that emit it, this is what advances the scheduler (confirm the
  // job, clear the busy gate, drain the next deferred send). Older runtimes never emit
  // it and drive everything from agent_end instead (see CronScheduler.notifyAgentEnd).
  pi.on("agent_settled", async (_event, ctx) => {
    noteContextSettled(ctx.context);
    if (scheduler) {
      scheduler.notifyAgentSettled();
    }
  });

  // --- Register /schedule-prompt command ---

  pi.registerCommand("schedule-prompt", {
    description:
      "Manage scheduled prompts interactively. Subcommands: " +
      "retry [N|jobId|substring] — re-fire a job (defaults to the most recent run); " +
      "replay [N|jobId|substring] — show output of a past run; " +
      "reports — list standalone reports awaiting review; " +
      "to-nas [confirm] — show which plain reminders can move to the NAS, or move them; " +
      "review — replay the next unread report (repeat to walk the queue); " +
      "enter [N|jobId|substring] — open a report's session for follow-ups (no arg = last reviewed); " +
      "dismiss [N|jobId|substring|all] — clear report(s) from the indicator; " +
      "ps — list dedicated prompts currently running or queued.",
    handler: async (args, ctx) => {
      const trimmed = args?.trim() ?? "";
      if (trimmed === "retry" || trimmed.startsWith("retry ")) {
        const subArg = trimmed.slice("retry".length).trim();
        await handleRetry(subArg, ctx, getStorage(), getScheduler());
        return;
      }
      if (trimmed === "replay" || trimmed.startsWith("replay ")) {
        const subArg = trimmed.slice("replay".length).trim();
        await handleReplay(subArg, ctx, getStorage(), refreshReportIndicator, pi);
        return;
      }
      if (trimmed === "reports") {
        await handleReports(ctx, getStorage());
        return;
      }
      if (trimmed === "review" || trimmed.startsWith("review ")) {
        // `review` walks the unread queue; any trailing arg is ignored.
        await handleReview(ctx, getStorage(), refreshReportIndicator, pi);
        return;
      }
      if (trimmed === "enter" || trimmed.startsWith("enter ")) {
        const subArg = trimmed.slice("enter".length).trim();
        await handleEnter(subArg, ctx, getStorage(), refreshReportIndicator);
        return;
      }
      if (trimmed === "dismiss" || trimmed.startsWith("dismiss ")) {
        const subArg = trimmed.slice("dismiss".length).trim();
        await handleDismiss(subArg, ctx, getStorage(), refreshReportIndicator);
        return;
      }
      if (trimmed === "to-nas" || trimmed === "to-nas confirm") {
        await handleToNas(trimmed.endsWith("confirm"), ctx, getStorage(), getScheduler());
        return;
      }
      if (trimmed === "ps") {
        // Touch storage so widget visibility / leader paths match other subcommands;
        // ps itself only reads module-scope state.
        getStorage();
        ctx.ui.notify(formatPsOutput(getDedicatedActivity()), "info");
        return;
      }

      const hasReports = getStorage().getUnacknowledgedReports().length > 0;
      const menu = [
        "View All Jobs",
        "Add New Job",
        "Toggle Job (Enable/Disable)",
        "Remove Job",
        "Cleanup Disabled Jobs",
        "Toggle Widget Visibility",
      ];
      if (hasReports) menu.splice(1, 0, "Review Next Report", "View Reports");
      const action = await ctx.ui.select("Scheduled Prompts", menu);

      if (!action) return;

      if (action === "Review Next Report") {
        await handleReview(ctx, getStorage(), refreshReportIndicator, pi);
        return;
      }
      if (action === "View Reports") {
        await handleReports(ctx, getStorage());
        return;
      }

      const actionMap: Record<string, string> = {
        "View All Jobs": "list",
        "Add New Job": "add",
        "Toggle Job (Enable/Disable)": "toggle",
        "Remove Job": "remove",
        "Cleanup Disabled Jobs": "cleanup",
        "Toggle Widget Visibility": "toggleWidget",
      };
      const actionKey = actionMap[action];

      switch (actionKey) {
        case "list": {
          const jobs = storage.getAllJobs();
          if (jobs.length === 0) {
            ctx.ui.notify("No scheduled prompts configured", "info");
            return;
          }

          const sorted = sortJobsByNextRun(jobs, id => scheduler.getNextRun(id));
          const lines = ["Scheduled prompts:", ""];
          for (const { job, nextRun } of sorted) {
            const status = job.enabled ? "✓" : "✗";
            lines.push(`${status} ${job.name} (${job.id})`);
            lines.push(`  Schedule: ${formatSchedule(job.type, job.schedule)} | Type: ${job.type} | Recurring: ${job.type !== "once" ? "yes" : "no"} | Guaranteed: ${job.guaranteed ? "yes" : "no"} | Dedicated: ${job.dedicatedContext ? "yes" : "no"}`);
            lines.push(`  ${job.command ? "Command ($): " : "Prompt: "}${job.prompt}`);
            if (job.prefill) {
              lines.push(`  Reasoning prefill: ${job.prefill}`);
            }
            if (nextRun) {
              const hint = formatRelativeHint(nextRun);
              lines.push(`  Next run: ${formatLocalDateTime(nextRun)}${hint ? ` (${hint})` : ""}`);
            }
            lines.push(`  Runs: ${job.runCount}`);
            lines.push("");
          }

          ctx.ui.notify(lines.join("\n"), "info");
          break;
        }

        case "add": {
          const name = await ctx.ui.input("Job Name", "Enter a name for this scheduled prompt");
          if (!name) return;

          const typeChoice = await ctx.ui.select("Job Type", [
            "Cron (recurring)",
            "Once (one-shot)",
            "Interval (periodic)",
          ]);
          if (!typeChoice) return;

          const typeMap: Record<string, string> = {
            "Cron (recurring)": "cron",
            "Once (one-shot)": "once",
            "Interval (periodic)": "interval",
          };
          const jobType = typeMap[typeChoice];

          let schedulePrompt: string;
          if (jobType === "cron") {
            schedulePrompt = "Enter cron expression (6-field: sec min hour dom month dow):";
          } else if (jobType === "once") {
            schedulePrompt = "Enter ISO timestamp (e.g., 2026-02-13T10:30:00Z)";
          } else {
            schedulePrompt = "Enter interval (e.g., 5m, 1h, 30s)";
          }

          const schedule = await ctx.ui.input("Schedule", schedulePrompt);
          if (!schedule) return;

          const prompt = await ctx.ui.input("Prompt", "Enter the prompt to execute");
          if (!prompt) return;

          // Validate and create job
          try {
            let intervalMs: number | undefined;
            let validatedSchedule = schedule;

            if (jobType === "interval") {
              const parsed = CronScheduler.parseInterval(schedule);
              intervalMs = parsed !== null ? parsed : undefined;
              if (!intervalMs) {
                ctx.ui.notify("Invalid interval format", "error");
                return;
              }
            } else if (jobType === "once") {
              const date = new Date(schedule);
              if (isNaN(date.getTime())) {
                ctx.ui.notify("Invalid timestamp format", "error");
                return;
              }
              validatedSchedule = date.toISOString();
            } else {
              const validation = CronScheduler.validateCronExpression(schedule);
              if (!validation.valid) {
                ctx.ui.notify(`Invalid cron expression: ${validation.error}`, "error");
                return;
              }
            }

            const job = {
              id: nanoid(10),
              name,
              schedule: validatedSchedule,
              prompt,
              enabled: true,
              type: jobType as any,
              intervalMs,
              createdAt: new Date().toISOString(),
              runCount: 0,
            };

            storage.addJob(job);
            scheduler.addJob(job);
            ctx.ui.notify(`Created scheduled prompt: ${name}`, "info");
          } catch (error: any) {
            ctx.ui.notify(`Error: ${error.message}`, "error");
          }
          break;
        }

        case "toggle": {
          const jobs = storage.getAllJobs();
          if (jobs.length === 0) {
            ctx.ui.notify("No scheduled prompts configured", "info");
            return;
          }

          const jobId = await ctx.ui.select(
            "Select Job to Toggle",
            jobs.map((j) => `${j.enabled ? "✓" : "✗"} ${j.name}`)
          );

          if (!jobId) return;

          // Find job by matching the label
          const selectedIndex = jobs.findIndex(
            (j) => `${j.enabled ? "✓" : "✗"} ${j.name}` === jobId
          );
          const job = selectedIndex >= 0 ? jobs[selectedIndex] : undefined;
          if (job) {
            const newEnabled = !job.enabled;
            try {
              const { nasId } = await placeJob(job, { ...job, enabled: newEnabled }, callerOf(ctx, job));
              storage.updateJob(job.id, { enabled: newEnabled, nasId });
              scheduler.updateJob(job.id, { ...job, enabled: newEnabled, nasId });
              ctx.ui.notify(`${newEnabled ? "Enabled" : "Disabled"} job: ${job.name}`, "info");
            } catch (error: any) {
              ctx.ui.notify(`Error: ${error.message}`, "error");
            }
          }
          break;
        }

        case "remove": {
          const jobs = storage.getAllJobs();
          if (jobs.length === 0) {
            ctx.ui.notify("No scheduled prompts configured", "info");
            return;
          }

          const jobId = await ctx.ui.select(
            "Select Job to Remove",
            jobs.map((j) => j.name)
          );

          if (!jobId) return;

          // Find job by name
          const job = jobs.find((j) => j.name === jobId);
          if (job) {
            const confirmed = await ctx.ui.confirm(
              "Confirm Removal",
              `Remove scheduled prompt "${job.name}"?`
            );

            if (confirmed) {
              try {
                await placeJob(job, undefined, callerOf(ctx, job));
                storage.removeJob(job.id);
                scheduler.removeJob(job.id);
                ctx.ui.notify(`Removed job: ${job.name}`, "info");
              } catch (error: any) {
                ctx.ui.notify(`Error: ${error.message}`, "error");
              }
            }
          }
          break;
        }

        case "cleanup": {
          const jobs = storage.getAllJobs();
          const disabledJobs = jobs.filter((j) => !j.enabled);

          if (disabledJobs.length === 0) {
            ctx.ui.notify("No disabled jobs to clean up", "info");
            return;
          }

          const confirmed = await ctx.ui.confirm(
            "Confirm Cleanup",
            `Remove ${disabledJobs.length} disabled job(s)?`
          );

          if (confirmed) {
            for (const job of disabledJobs) {
              storage.removeJob(job.id);
              scheduler.removeJob(job.id);
            }
            ctx.ui.notify(`Removed ${disabledJobs.length} disabled job(s)`, "info");
          }
          break;
        }

        case "toggleWidget": {
          widgetVisible = !widgetVisible;
          storageForVisibility?.setWidgetVisible(widgetVisible);
          if (widgetVisible) {
            widget.show(ctx);
            ctx.ui.notify("Widget enabled (shows when jobs exist)", "info");
          } else {
            widget.hide(ctx);
            ctx.ui.notify("Widget disabled (hidden)", "info");
          }
          break;
        }
      }
    },
  });

}
