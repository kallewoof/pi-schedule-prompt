import { describe, it, expect, vi, beforeEach } from "vitest";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";

vi.mock("./scheduler.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./scheduler.js")>();
  return { ...actual, promoteSessionToResumable: vi.fn() };
});

import {
  buildReportComponent,
  buildReportDetails,
  summarizeIncompleteRun,
  cleanupSession,
  formatPsOutput,
  formatReplayRecord,
  handleEnter,
  pickJobsToAutoCleanup,
  resolveReplayTarget,
  resolveRetryTarget,
  describeJobDispatch,
} from "./index.js";
import { promoteSessionToResumable } from "./scheduler.js";
import { initTheme } from "@mariozechner/pi-coding-agent";
import type { ReplacedSessionContext } from "@mariozechner/pi-coding-agent";
import type { CronJob, RunRecord, SessionShutdownReason } from "./types.js";

function makeJob(overrides: Partial<CronJob> = {}): CronJob {
  return {
    id: "j",
    name: "n",
    schedule: "s",
    prompt: "p",
    enabled: true,
    type: "once",
    runCount: 0,
    createdAt: new Date().toISOString(),
    ...overrides,
  };
}

describe("pickJobsToAutoCleanup", () => {
  it("returns nothing when all jobs are enabled", () => {
    const jobs = [
      makeJob({ id: "a", type: "once" }),
      makeJob({ id: "b", type: "cron" }),
    ];
    expect(pickJobsToAutoCleanup(jobs)).toEqual([]);
  });

  it("removes disabled one-shot jobs", () => {
    const jobs = [
      makeJob({ id: "a", type: "once", enabled: false }),
      makeJob({ id: "b", type: "once", enabled: true }),
    ];
    expect(pickJobsToAutoCleanup(jobs).map((j) => j.id)).toEqual(["a"]);
  });

  it("PRESERVES disabled recurring (cron) jobs — user disabled it temporarily", () => {
    // Repro: user disables a recurring job to investigate failures, exits pi,
    // returns next day to find the job silently deleted on shutdown.
    const jobs = [makeJob({ id: "a", type: "cron", enabled: false })];
    expect(pickJobsToAutoCleanup(jobs)).toEqual([]);
  });

  it("PRESERVES disabled interval jobs", () => {
    const jobs = [makeJob({ id: "a", type: "interval", enabled: false })];
    expect(pickJobsToAutoCleanup(jobs)).toEqual([]);
  });

  it("removes disabled one-shots while preserving disabled recurring in the same set", () => {
    const jobs = [
      makeJob({ id: "once-disabled", type: "once", enabled: false }),
      makeJob({ id: "cron-disabled", type: "cron", enabled: false }),
      makeJob({ id: "interval-disabled", type: "interval", enabled: false }),
      makeJob({ id: "once-enabled", type: "once", enabled: true }),
      makeJob({ id: "cron-enabled", type: "cron", enabled: true }),
    ];
    expect(pickJobsToAutoCleanup(jobs).map((j) => j.id)).toEqual(["once-disabled"]);
  });
});

function makeRun(overrides: Partial<RunRecord> = {}): RunRecord {
  return {
    id: "r",
    jobId: "j",
    jobName: "Job",
    jobPrompt: "do thing",
    schedule: "s",
    jobType: "cron",
    startTime: new Date().toISOString(),
    endTime: new Date().toISOString(),
    output: "",
    status: "success",
    ...overrides,
  };
}

describe("resolveRetryTarget", () => {
  it("returns the most recent run's jobId when arg is empty", () => {
    const history = [
      makeRun({ jobId: "older" }),
      makeRun({ jobId: "newest" }),
    ];
    expect(resolveRetryTarget("", [], history)).toBe("newest");
  });

  it("returns null when arg is empty and history is empty", () => {
    expect(resolveRetryTarget("", [], [])).toBeNull();
  });

  it("resolves N-from-end with a numeric arg", () => {
    const history = [
      makeRun({ jobId: "j3" }),
      makeRun({ jobId: "j2" }),
      makeRun({ jobId: "j1" }),
    ];
    expect(resolveRetryTarget("1", [], history)).toBe("j1");
    expect(resolveRetryTarget("2", [], history)).toBe("j2");
    expect(resolveRetryTarget("3", [], history)).toBe("j3");
  });

  it("returns null for a numeric arg out of range", () => {
    const history = [makeRun({ jobId: "only" })];
    expect(resolveRetryTarget("5", [], history)).toBeNull();
  });

  it("matches an exact current-job id even when there's no run history", () => {
    const jobs = [
      makeJob({ id: "abcdef1234", type: "cron" }),
    ];
    expect(resolveRetryTarget("abcdef1234", jobs, [])).toBe("abcdef1234");
  });

  it("prefers exact current-job id over substring match", () => {
    // Job "ab" exists; another run record's job name contains "ab" too.
    // The exact id match should win.
    const jobs = [makeJob({ id: "ab", type: "cron", name: "Z" })];
    const history = [
      makeRun({ jobId: "other", jobName: "abacus" }),
    ];
    expect(resolveRetryTarget("ab", jobs, history)).toBe("ab");
  });

  it("falls back to exact run-record jobId when no current job matches", () => {
    const history = [makeRun({ jobId: "ghost-job", jobName: "Removed" })];
    expect(resolveRetryTarget("ghost-job", [], history)).toBe("ghost-job");
  });

  it("does substring match on jobName in run history", () => {
    const history = [
      makeRun({ jobId: "j-old", jobName: "Daily Routine: Payment Check" }),
      makeRun({ jobId: "j-new", jobName: "Daily Routine: Calendar Sync" }),
    ];
    expect(resolveRetryTarget("payment", [], history)).toBe("j-old");
    expect(resolveRetryTarget("calendar", [], history)).toBe("j-new");
  });

  it("does substring match on jobPrompt in run history", () => {
    const history = [makeRun({ jobId: "j", jobPrompt: "Check unread emails" })];
    expect(resolveRetryTarget("unread", [], history)).toBe("j");
  });

  it("falls back to current-job name substring when nothing in history matches", () => {
    // Useful when the user wants to retry a job that's never run yet.
    const jobs = [makeJob({ id: "j1", name: "Daily Backup", type: "cron" })];
    expect(resolveRetryTarget("backup", jobs, [])).toBe("j1");
  });

  it("returns null when arg matches nothing anywhere", () => {
    const jobs = [makeJob({ id: "j1", name: "Foo", type: "cron" })];
    const history = [makeRun({ jobId: "j2", jobName: "Bar" })];
    expect(resolveRetryTarget("nope", jobs, history)).toBeNull();
  });
});

describe("cleanupSession", () => {
  // Regression: when /new fires, the host process keeps running and our
  // dedicated subprocesses should outlive the session swap. cleanupSession
  // must thread the SessionShutdownEvent.reason through to scheduler.stop so
  // the scheduler can decide whether to abort in-flight controllers.
  function makeFakes() {
    const scheduler = { stop: vi.fn() };
    const widget = { hide: vi.fn(), destroy: vi.fn() };
    const ctx = { fake: true };
    return { scheduler, widget, ctx };
  }

  const REPLACE_REASONS: ReadonlyArray<SessionShutdownReason> = [
    "new",
    "fork",
    "resume",
    "reload",
  ];

  it.each(REPLACE_REASONS)("forwards reason '%s' to scheduler.stop", (reason) => {
    const { scheduler, widget, ctx } = makeFakes();
    cleanupSession(scheduler, widget, ctx, reason);
    expect(scheduler.stop).toHaveBeenCalledWith({ reason });
  });

  it("forwards reason 'quit' to scheduler.stop", () => {
    const { scheduler, widget, ctx } = makeFakes();
    cleanupSession(scheduler, widget, ctx, "quit");
    expect(scheduler.stop).toHaveBeenCalledWith({ reason: "quit" });
  });

  it("hides and destroys the widget", () => {
    const { scheduler, widget, ctx } = makeFakes();
    cleanupSession(scheduler, widget, ctx, "new");
    expect(widget.hide).toHaveBeenCalledWith(ctx);
    expect(widget.destroy).toHaveBeenCalledTimes(1);
  });

  it("tolerates an undefined scheduler or widget (lazy-init paths)", () => {
    expect(() => cleanupSession(undefined, undefined, {}, "quit")).not.toThrow();
  });
});

describe("resolveReplayTarget", () => {
  // Mirrors resolveRetryTarget's argument grammar so users only have to learn
  // one syntax for replay/retry. Keep these in sync.
  it("returns null on empty history regardless of arg", () => {
    expect(resolveReplayTarget("", [])).toBeNull();
    expect(resolveReplayTarget("anything", [])).toBeNull();
  });

  it("returns the most recent record when arg is empty", () => {
    const history = [makeRun({ jobId: "old" }), makeRun({ jobId: "new" })];
    expect(resolveReplayTarget("", history)?.jobId).toBe("new");
  });

  it("resolves N-from-end with a numeric arg", () => {
    const history = [
      makeRun({ jobId: "j3" }),
      makeRun({ jobId: "j2" }),
      makeRun({ jobId: "j1" }),
    ];
    expect(resolveReplayTarget("1", history)?.jobId).toBe("j1");
    expect(resolveReplayTarget("3", history)?.jobId).toBe("j3");
  });

  it("returns null for a numeric arg out of range", () => {
    expect(resolveReplayTarget("9", [makeRun({ jobId: "only" })])).toBeNull();
  });

  it("matches an exact run-record jobId", () => {
    const history = [makeRun({ jobId: "abc", jobName: "x" })];
    expect(resolveReplayTarget("abc", history)?.jobId).toBe("abc");
  });

  it("falls back to substring match on jobName / jobPrompt", () => {
    const history = [
      makeRun({ jobId: "j1", jobName: "Daily Backup" }),
      makeRun({ jobId: "j2", jobPrompt: "Check unread emails" }),
    ];
    expect(resolveReplayTarget("backup", history)?.jobId).toBe("j1");
    expect(resolveReplayTarget("unread", history)?.jobId).toBe("j2");
  });

  it("returns null when nothing matches", () => {
    expect(resolveReplayTarget("nope", [makeRun({ jobId: "j1" })])).toBeNull();
  });

  it("matches the exact per-run id over a newer run sharing the same jobId (recurring-job regression)", () => {
    // Mirrors the real incident: a recurring job's first run fails, then an
    // automatic retry (same jobId) succeeds later. The failure notification's
    // replay link carries the *failed* run's own id — it must resolve to that
    // run, not silently fall through to the newer, unrelated successful one.
    const history = [
      makeRun({ id: "run-failed", jobId: "job-1", status: "error" }),
      makeRun({ id: "run-success", jobId: "job-1", status: "success" }),
    ];
    expect(resolveReplayTarget("run-failed", history)?.status).toBe("error");
    expect(resolveReplayTarget("run-success", history)?.status).toBe("success");
  });

  it("falls back to jobId (newest wins) when the arg isn't a known per-run id", () => {
    const history = [
      makeRun({ id: "r1", jobId: "job-1", status: "error" }),
      makeRun({ id: "r2", jobId: "job-1", status: "success" }),
    ];
    expect(resolveReplayTarget("job-1", history)?.status).toBe("success");
  });
});

describe("formatReplayRecord", () => {
  it("renders job header, prompt, output, and timing", () => {
    const record = makeRun({
      jobId: "abcd",
      jobName: "My Job",
      jobPrompt: "do thing",
      schedule: "0 9 * * * *",
      jobType: "cron",
      status: "success",
      output: "[assistant]\nresult here",
    });
    const out = formatReplayRecord(record);
    expect(out).toContain("Job:      My Job");
    expect(out).toContain("Schedule: 0 9 * * * *");
    expect(out).toContain("Prompt:   do thing");
    expect(out).toContain("Status: success");
    expect(out).toContain("result here");
    expect(out).toContain("Started:");
    expect(out).toContain("Ended:");
  });

  it("substitutes a placeholder when output is empty", () => {
    const record = makeRun({ output: "" });
    expect(formatReplayRecord(record)).toContain("(no output captured)");
  });
});

describe("buildReportDetails / buildReportComponent", () => {
  // The block fallback path renders markdown via getMarkdownTheme(), which reads
  // the global theme — initialize it so bold/code tokens don't throw.
  beforeEach(() => {
    initTheme();
  });

  // Minimal theme stub: fg is identity so we can assert on rendered strings.
  const theme = {
    fg: (_color: string, text: string) => text,
    italic: (text: string) => text,
  };

  it("carries the structured blocks into the details payload", () => {
    const record = makeRun({
      jobName: "News",
      blocks: [
        { kind: "assistant", text: "# Report" },
        { kind: "thinking", text: "hmm" },
        { kind: "toolCall", name: "write", args: '{"path":"a"}' },
        { kind: "toolResult", name: "write", isError: false, text: "ok" },
      ],
    });
    const details = buildReportDetails(record, ["nav line"]);
    expect(details.jobName).toBe("News");
    expect(details.blocks).toHaveLength(4);
    expect(details.navLines).toEqual(["nav line"]);
  });

  it("renders blocks through the themed component tree", () => {
    const record = makeRun({
      jobName: "News",
      status: "success",
      blocks: [
        { kind: "assistant", text: "hello world" },
        { kind: "toolCall", name: "write", args: '{"path":"a"}' },
        { kind: "toolResult", name: "write", isError: false, text: "wrote it" },
      ],
    });
    const component = buildReportComponent(buildReportDetails(record, []), theme);
    const rendered = component.render(80).join("\n");
    expect(rendered).toContain("News");
    expect(rendered).toContain("hello world");
    expect(rendered).toContain("⚙ write");
    expect(rendered).toContain("wrote it");
  });

  it("falls back to markdown-rendering the flat output when blocks are absent", () => {
    const record = makeRun({ output: "just **text**", blocks: undefined });
    const component = buildReportComponent(buildReportDetails(record, []), theme);
    const rendered = component.render(80).join("\n");
    expect(rendered).toContain("text");
  });

  it("appends an incomplete-run banner when a killed run ends mid-tool", () => {
    const record = makeRun({
      status: "error",
      output: "[exit=143 killed=true duration=342s] [truncated=true]\n\n[assistant]\nworking…",
      blocks: [
        { kind: "assistant", text: "I will now perform the edits." },
        { kind: "toolCall", name: "edit", args: '{"edits":[{"newText":"x"}]}' },
      ],
    });
    const rendered = buildReportComponent(buildReportDetails(record, []), theme).render(80).join("\n");
    expect(rendered).toContain("⚠");
    expect(rendered).toContain("incomplete");
    expect(rendered).toContain("output cap");
  });

  it("does not add a banner for a successful run", () => {
    const record = makeRun({
      status: "success",
      output: "[exit=0 killed=false duration=10s]\n\n[assistant]\ndone",
      blocks: [{ kind: "assistant", text: "done" }],
    });
    const rendered = buildReportComponent(buildReportDetails(record, []), theme).render(80).join("\n");
    expect(rendered).not.toContain("⚠");
  });
});

describe("summarizeIncompleteRun", () => {
  it("explains an output-cap kill (killed + truncated)", () => {
    const msg = summarizeIncompleteRun("[exit=143 killed=true duration=342s] [truncated=true]");
    expect(msg).toContain("output cap");
    expect(msg).toContain("342s");
    expect(msg).toContain("incomplete");
  });

  it("explains a plain kill without the truncation marker", () => {
    const msg = summarizeIncompleteRun("[exit=143 killed=true duration=100s]");
    expect(msg).toContain("terminated");
    expect(msg).toContain("100s");
    expect(msg).not.toContain("output cap");
  });

  it("reports a non-zero exit code", () => {
    const msg = summarizeIncompleteRun("[exit=2 killed=false duration=5s]");
    expect(msg).toContain("code 2");
  });

  it("falls back to a generic message with no usable header", () => {
    expect(summarizeIncompleteRun(undefined)).toContain("error");
    expect(summarizeIncompleteRun("")).toContain("error");
  });
});

describe("formatPsOutput", () => {
  // The empty-state message is intentionally bland — running ps on a quiet
  // system shouldn't make it look like something is broken.
  it("returns the quiet-system message when nothing is in flight or queued", () => {
    expect(formatPsOutput({ inFlight: [], queuedRetries: [] })).toBe(
      "No dedicated prompts running and no retries queued."
    );
  });

  it("renders an in-flight job with elapsed time", () => {
    const startTime = new Date("2026-05-06T10:00:00Z").toISOString();
    const now = new Date("2026-05-06T10:02:30Z");
    const out = formatPsOutput(
      {
        inFlight: [
          {
            jobId: "j1",
            jobName: "Long Task",
            prompt: "do something useful",
            startTime,
          },
        ],
        queuedRetries: [],
      },
      now
    );
    expect(out).toContain("Running dedicated prompts (1):");
    expect(out).toContain("Long Task (j1)");
    expect(out).toContain("Elapsed: 2m 30s");
    expect(out).toContain("do something useful");
  });

  it("formats hour-scale elapsed time for long-running jobs", () => {
    const startTime = new Date("2026-05-06T08:00:00Z").toISOString();
    const now = new Date("2026-05-06T10:15:00Z");
    const out = formatPsOutput(
      {
        inFlight: [{ jobId: "j", jobName: "X", prompt: "p", startTime }],
        queuedRetries: [],
      },
      now
    );
    expect(out).toContain("Elapsed: 2h 15m");
  });

  it("truncates long prompts in the preview", () => {
    const longPrompt = "a".repeat(200);
    const out = formatPsOutput(
      {
        inFlight: [
          { jobId: "j", jobName: "X", prompt: longPrompt, startTime: new Date().toISOString() },
        ],
        queuedRetries: [],
      },
      new Date()
    );
    expect(out).toContain("…");
    expect(out).not.toContain(longPrompt);
  });

  it("lists queued retries", () => {
    const out = formatPsOutput(
      { inFlight: [], queuedRetries: ["a", "b"] },
      new Date()
    );
    expect(out).toContain("Queued retries");
    expect(out).toContain("a, b");
  });

  it("renders both sections when both are non-empty", () => {
    const out = formatPsOutput(
      {
        inFlight: [
          {
            jobId: "j",
            jobName: "Running",
            prompt: "p",
            startTime: new Date().toISOString(),
          },
        ],
        queuedRetries: ["q1"],
      },
      new Date()
    );
    expect(out).toContain("Running dedicated prompts");
    expect(out).toContain("Queued retries");
  });
});

describe("handleEnter session promotion", () => {
  let sessionFile: string;

  beforeEach(() => {
    vi.mocked(promoteSessionToResumable).mockReset();
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "sched-enter-"));
    sessionFile = path.join(dir, "20260101T000000_abc.jsonl");
    fs.writeFileSync(sessionFile, '{"type":"session","id":"abc"}\n');
  });

  function makeStorage(records: RunRecord[]) {
    return {
      getRunHistory: vi.fn(() => records),
      getLastReplayedReportId: vi.fn(() => undefined),
      setRunRecordSessionPath: vi.fn(),
      acknowledgeRun: vi.fn(),
    } as any;
  }

  function makeCtx() {
    return {
      cwd: "/home/x/proj",
      ui: { notify: vi.fn() },
      switchSession: vi.fn(async () => ({ cancelled: false })),
    };
  }

  /**
   * Stand-in for the ReplacedSessionContext pi hands to `withSession`, covering the slice
   * handleEnter touches. The Pick<> below is load-bearing: it stops compiling if pi ever
   * drops or renames setSessionName. The original version of this fixture invented the
   * method outright, so it kept passing for two months while the real call threw a
   * TypeError that pi converted into a silent process.exit(1).
   */
  function makeReplacedSessionContext() {
    const setSessionName = vi.fn();
    const shape: Pick<ReplacedSessionContext, "setSessionName"> = { setSessionName };
    void shape;
    return { setSessionName };
  }

  it("promotes the session, repoints the record, and switches to the promoted path with a named session", async () => {
    const record = makeRun({ id: "r1", standalone: true, sessionFilePath: sessionFile });
    const storage = makeStorage([record]);
    const ctx = makeCtx();
    vi.mocked(promoteSessionToResumable).mockReturnValue("/promoted/run.jsonl");

    await handleEnter("", ctx, storage, () => {});

    expect(promoteSessionToResumable).toHaveBeenCalledWith(sessionFile, "/home/x/proj");
    expect(storage.setRunRecordSessionPath).toHaveBeenCalledWith("r1", "/promoted/run.jsonl");
    expect(storage.acknowledgeRun).toHaveBeenCalledWith("r1");
    expect(ctx.switchSession).toHaveBeenCalledWith(
      "/promoted/run.jsonl",
      expect.objectContaining({ withSession: expect.any(Function) })
    );

    // withSession names the replacement session. The fixture must only offer what a real
    // ReplacedSessionContext offers — an invented method here is how the original bug
    // (sctx.setSessionName never existed) passed its own test for two months.
    const opts = (ctx.switchSession.mock.calls[0] as unknown[])[1] as {
      withSession: (c: any) => Promise<void>;
    };
    const sctx = makeReplacedSessionContext();
    await opts.withSession(sctx);
    expect(sctx.setSessionName).toHaveBeenCalledWith(expect.stringContaining("Job"));
  });

  it("does not let a failure to name the session escape withSession", async () => {
    const record = makeRun({ id: "r1", standalone: true, sessionFilePath: sessionFile });
    const storage = makeStorage([record]);
    const ctx = makeCtx();
    vi.mocked(promoteSessionToResumable).mockReturnValue("/promoted/run.jsonl");

    await handleEnter("", ctx, storage, () => {});

    const opts = (ctx.switchSession.mock.calls[0] as unknown[])[1] as {
      withSession: (c: any) => Promise<void>;
    };
    const sctx = makeReplacedSessionContext();
    sctx.setSessionName.mockImplementation(() => {
      throw new TypeError("sctx.setSessionName is not a function");
    });
    // Must resolve: pi turns a throw out of switchSession into process.exit(1) with no
    // visible error, which is exactly how /schedule-prompt enter used to kill pi.
    await expect(opts.withSession(sctx)).resolves.toBeUndefined();
  });

  it("falls back to entering in place (and warns) when promotion fails", async () => {
    const record = makeRun({ id: "r1", standalone: true, sessionFilePath: sessionFile });
    const storage = makeStorage([record]);
    const ctx = makeCtx();
    vi.mocked(promoteSessionToResumable).mockImplementation(() => {
      throw new Error("disk full");
    });

    await handleEnter("", ctx, storage, () => {});

    expect(storage.setRunRecordSessionPath).not.toHaveBeenCalled();
    expect(ctx.ui.notify).toHaveBeenCalledWith(
      expect.stringContaining("Couldn't make this session resumable"),
      "warn"
    );
    expect(ctx.switchSession).toHaveBeenCalledWith(sessionFile, expect.anything());
  });
});

describe("describeJobDispatch", () => {
  const base = (overrides: Partial<CronJob>): CronJob => ({
    id: "j",
    name: "J",
    schedule: "0 0 8 * * *",
    prompt: "p",
    enabled: true,
    type: "cron",
    runCount: 0,
    createdAt: new Date().toISOString(),
    ...overrides,
  });

  it("labels a plain job as the main session", () => {
    expect(describeJobDispatch(base({}))).toBe("main session");
  });

  it("labels a command job as a command subprocess", () => {
    expect(describeJobDispatch(base({ command: true }))).toBe("cron runner, outside pi");
  });

  it("labels a dedicatedContext job as a dedicated subprocess", () => {
    expect(describeJobDispatch(base({ dedicatedContext: true }))).toBe("dedicated subprocess");
  });

  it("labels a standalone job as a dedicated subprocess, not main session", () => {
    // Regression: standalone runs in a subprocess via runJobNow, but the label
    // only tested dedicatedContext and so reported "main session".
    expect(describeJobDispatch(base({ standalone: true }))).toBe("dedicated subprocess");
  });

  it("gives command precedence, matching runJobNow's branch order", () => {
    expect(describeJobDispatch(base({ standalone: true, command: true }))).toBe(
      "cron runner, outside pi"
    );
  });
});
