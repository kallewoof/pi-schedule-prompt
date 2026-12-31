import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
  applyAssistantMessageEvent,
  CronScheduler,
  defaultResumableSessionDir,
  detectFailureHint,
  formatDedicatedRunOutput,
  getDedicatedActivity,
  getQueuedSubprocessJobIds,
  promoteSessionToResumable,
  renderMessages,
  messagesToBlocks,
  renderBlocksToText,
  capBlocks,
  finalAssistantText,
  noteContextAgentEnd,
  noteContextSettled,
  __resetSubprocessStateForTests,
} from "./scheduler.js";
import type { CronJob, RunRecord } from "./types.js";
import { memoryCrontab } from "./cron.js";

// ---- mock factories ----

function makeMockStorage(initialJobs: CronJob[] = [], initialRuns: RunRecord[] = []) {
  const store = new Map<string, CronJob>(initialJobs.map((j) => [j.id, { ...j }]));
  const runHistory: RunRecord[] = initialRuns.map((r) => ({ ...r }));
  let runRecordCounter = 0;
  return {
    _store: store,
    _runHistory: runHistory,
    getAllJobs: vi.fn(() => [...store.values()]),
    getJob: vi.fn((id: string) => {
      const j = store.get(id);
      return j ? { ...j } : undefined;
    }),
    updateJob: vi.fn((id: string, partial: Partial<CronJob>) => {
      const j = store.get(id);
      if (j) {
        Object.assign(j, partial);
        return true;
      }
      return false;
    }),
    removeJob: vi.fn((id: string) => {
      const existed = store.has(id);
      store.delete(id);
      return existed;
    }),
    addJob: vi.fn((job: CronJob) => store.set(job.id, { ...job })),
    getPiDir: vi.fn(() => "/tmp/test-pi"),
    getCwd: vi.fn(() => "/tmp/test-cwd"),
    hasJobWithName: vi.fn(() => false),
    load: vi.fn(() => ({ jobs: [...store.values()], version: 1 })),
    save: vi.fn(),
    getStorePath: vi.fn(() => "/tmp/test-pi/schedule-prompts.json"),
    getWidgetVisible: vi.fn(() => true),
    setWidgetVisible: vi.fn(),
    getRunHistory: vi.fn(() => [...runHistory]),
    addRunRecord: vi.fn((record: Omit<RunRecord, "id">) => {
      const id = `mock-run-${++runRecordCounter}`;
      runHistory.push({ ...record, id } as RunRecord);
      return id;
    }),
    removeRunRecords: vi.fn((predicate: (r: RunRecord) => boolean) => {
      const before = runHistory.length;
      for (let i = runHistory.length - 1; i >= 0; i--) {
        if (predicate(runHistory[i]!)) runHistory.splice(i, 1);
      }
      return before - runHistory.length;
    }),
  };
}

function makeMockPi() {
  return {
    sendMessage: vi.fn(),
    sendUserMessage: vi.fn(),
    // Subprocess status readouts go out as session entries, not agent messages —
    // see CronScheduler.notifyJobStatus().
    appendEntry: vi.fn(),
    retryLastTurn: vi.fn(),
    exec: vi.fn(async () => ({ stdout: "", stderr: "", code: 0, killed: false })),
    events: { emit: vi.fn(), on: vi.fn(() => () => {}) },
  };
}

/** Verbatim prefix of pi-mono's `ExtensionRuntime.invalidate()` message. */
const STALE_CTX_MSG =
  "This extension ctx is stale after session replacement or reload. Do not use a captured pi " +
  "or command ctx after ctx.newSession(), ctx.fork(), ctx.switchSession(), or ctx.reload().";

/**
 * A `pi` whose session-bound methods throw exactly what pi-mono's `assertActive()`
 * throws. Note the *synchronous* throw: `assertActive()` runs before the action
 * body, so a stale `exec` never returns a rejected promise — it throws outright.
 */
function makeStalePi() {
  const pi = makeMockPi();
  const throwStale = () => {
    throw new Error(STALE_CTX_MSG);
  };
  pi.exec.mockImplementation(throwStale as never);
  pi.sendMessage.mockImplementation(throwStale as never);
  pi.sendUserMessage.mockImplementation(throwStale as never);
  pi.appendEntry.mockImplementation(throwStale as never);
  return pi;
}

function makeJob(overrides: Partial<CronJob> = {}): CronJob {
  return {
    id: "job-1",
    name: "Test Job",
    schedule: new Date(Date.now() - 5000).toISOString(),
    prompt: "do the thing",
    enabled: true,
    type: "once",
    runCount: 0,
    createdAt: new Date(Date.now() - 10000).toISOString(),
    ...overrides,
  };
}

const RETRY_MS = 10 * 60 * 1000;

function makeScheduler(storage: ReturnType<typeof makeMockStorage>, pi: ReturnType<typeof makeMockPi>) {
  // Subprocess jobs no longer spawn through `pi.exec` (see src/exec.ts), but the
  // suite's ~70 existing assertions are written against the `pi.exec` spy — so
  // inject it as the scheduler's exec and they keep meaning what they meant.
  return new CronScheduler(storage as any, pi as any, pi.exec as any, memoryCrontab(), vi.fn());
}

async function executeJob(scheduler: CronScheduler, job: CronJob) {
  await (scheduler as any).executeJobIfLeader(job);
}

// ---- setup / teardown ----

beforeEach(() => {
  vi.useFakeTimers();
  // Bypass leader election so executeJobIfLeader resolves immediately in tests.
  vi.spyOn(CronScheduler.prototype as any, "acquireLeadership").mockResolvedValue(true);
  // Module-scope subprocess state leaks across tests otherwise — a hanging
  // `pi.exec` mock from a prior case keeps the slot "busy" and silently queues
  // every subsequent dispatch instead of firing it.
  __resetSubprocessStateForTests();
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

// ---- synchronous-throw retry tests ----

describe("guaranteed job retry on synchronous sendUserMessage error", () => {
  it("schedules a retry after sendUserMessage throws", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.sendUserMessage.mockImplementationOnce(() => {
      throw new Error("session not ready");
    });

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect(storage.updateJob).toHaveBeenCalledWith(job.id, expect.objectContaining({ lastStatus: "error" }));

    await vi.advanceTimersByTimeAsync(RETRY_MS);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(2);
  });

  it("keeps retrying on each consecutive failure", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.sendUserMessage.mockImplementation(() => {
      throw new Error("model unavailable");
    });

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);

    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(2);

    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(3);
  });

  it("does not retry non-guaranteed jobs that error", async () => {
    const job = makeJob({ guaranteed: false });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.sendUserMessage.mockImplementation(() => {
      throw new Error("model unavailable");
    });

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);
    await vi.advanceTimersByTimeAsync(RETRY_MS);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect(storage.updateJob).toHaveBeenCalledWith(
      job.id,
      expect.objectContaining({ enabled: false, lastStatus: "error" })
    );
  });

  it("skips retry if job was removed before the timer fires", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.sendUserMessage.mockImplementation(() => {
      throw new Error("model unavailable");
    });

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    storage.removeJob(job.id);

    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });

  it("skips retry if job was disabled before the timer fires", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.sendUserMessage.mockImplementation(() => {
      throw new Error("model unavailable");
    });

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    storage.updateJob(job.id, { enabled: false });

    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });

  it("stop() cancels pending retry timers", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.sendUserMessage.mockImplementation(() => {
      throw new Error("model unavailable");
    });

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    scheduler.stop();
    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });

  it("unscheduleJob() cancels a pending retry", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.sendUserMessage.mockImplementation(() => {
      throw new Error("model unavailable");
    });

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    (scheduler as any).unscheduleJob(job.id);
    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });
});

// ---- agent_end retry tests ----

describe("guaranteed once-job retry via notifyAgentEnd (model failure path)", () => {
  it("keeps the job in storage after a successful send, pending agent_end", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    expect(storage.removeJob).not.toHaveBeenCalled();
    expect(storage.updateJob).toHaveBeenCalledWith(job.id, { lastStatus: "sent" });
  });

  it("removes the job when agent_end reports success", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    scheduler.notifyAgentEnd([
      { role: "user", content: "do the thing", timestamp: Date.now() },
      { role: "assistant", content: [], stopReason: "stop", timestamp: Date.now() },
    ]);

    expect(storage.removeJob).toHaveBeenCalledWith(job.id);
  });

  it("schedules a 10m retry when agent_end reports model error", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    scheduler.notifyAgentEnd([
      { role: "user", content: "do the thing", timestamp: Date.now() },
      { role: "assistant", content: [], stopReason: "error", errorMessage: "Connection error.", timestamp: Date.now() },
    ]);

    expect(storage.removeJob).not.toHaveBeenCalled();
    expect(storage.updateJob).toHaveBeenCalledWith(job.id, { lastStatus: "error" });

    // Timer fires → retryLastTurn() is used (no duplicate user message)
    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.retryLastTurn).toHaveBeenCalledTimes(1);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1); // only the original send
  });

  it("retries again if the second attempt also fails", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    const errorMessages = [{ role: "assistant", stopReason: "error" }];

    // First failure → 10m timer → retryLastTurn
    scheduler.notifyAgentEnd(errorMessages);
    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.retryLastTurn).toHaveBeenCalledTimes(1);

    // Second failure → another 10m timer → retryLastTurn again
    scheduler.notifyAgentEnd(errorMessages);
    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.retryLastTurn).toHaveBeenCalledTimes(2);

    // sendUserMessage only called once (the original send)
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });

  it("does nothing when there are no pending guaranteed once-jobs", () => {
    const scheduler = makeScheduler(makeMockStorage(), makeMockPi());
    expect(() =>
      scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "error" }])
    ).not.toThrow();
  });

  it("does not affect non-guaranteed once-jobs (they are removed immediately)", async () => {
    const job = makeJob({ guaranteed: false });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    expect(storage.removeJob).toHaveBeenCalledWith(job.id);

    // notifyAgentEnd has no pending jobs to process
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "error" }]);
    expect(storage.removeJob).toHaveBeenCalledTimes(1);
  });

  it("skips retry when job was removed externally before agent_end fires", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    storage.removeJob(job.id);

    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "error" }]);
    await vi.advanceTimersByTimeAsync(RETRY_MS);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect(pi.retryLastTurn).not.toHaveBeenCalled();
  });

  it("stop() clears the pending queue so agent_end after stop is a no-op", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    scheduler.stop();

    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "error" }]);
    await vi.advanceTimersByTimeAsync(RETRY_MS);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect(pi.retryLastTurn).not.toHaveBeenCalled();
    expect(storage.removeJob).not.toHaveBeenCalled();
  });

  it("treats the turn as successful when only an OLDER assistant message in history errored", async () => {
    // Real-world scenario: morning resume → job A fires before LLM is up → assistant errors.
    // Hours later, LLM is up → job B fires and succeeds. notifyAgentEnd's `messages` argument
    // is the full session history, so the OLD failed assistant from A is still present along
    // with B's successful assistant. The scheduler must judge this turn by B's outcome (the
    // most recent assistant), not flag it as failed because of A's stale error.
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    scheduler.notifyAgentEnd([
      { role: "user", content: "earlier scheduled prompt", timestamp: Date.now() - 60_000 },
      { role: "assistant", content: [], stopReason: "error", errorMessage: "LLM not ready", timestamp: Date.now() - 60_000 },
      { role: "user", content: "do the thing", timestamp: Date.now() },
      { role: "assistant", content: [], stopReason: "stop", timestamp: Date.now() },
    ]);

    // Current turn ended with stopReason "stop" → confirm success, no retry.
    expect(storage.removeJob).toHaveBeenCalledWith(job.id);
    expect(storage.updateJob).not.toHaveBeenCalledWith(job.id, { lastStatus: "error" });

    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.retryLastTurn).not.toHaveBeenCalled();
  });
});

// ---- retrying flag / deferred queue tests ----

describe("retrying flag serialises concurrent guaranteed job retries", () => {
  it("defers a new job send while retryLastTurn retry is in-flight", async () => {
    const jobA = makeJob({ id: "job-a", guaranteed: true, prompt: "task A" });
    const jobB = makeJob({ id: "job-b", name: "Job B", guaranteed: true, prompt: "task B" });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);

    // Fire A → succeeds → pending agent_end
    await executeJob(scheduler, jobA);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);

    // Model fails for A → 10m retry scheduled
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "error" }]);

    // A's retry timer fires → retryLastTurn() called, retrying=true
    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.retryLastTurn).toHaveBeenCalledTimes(1);

    // B's scheduled time fires while A's retry is in-flight → deferred
    await executeJob(scheduler, jobB);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1); // B not sent yet

    // A's retry succeeds → retrying=false → B is dequeued and sent
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);
    // Let the async microtasks flush (acquireLeadership is mocked as a resolved promise)
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(2); // B now sent
  });

  it("deferred retry timer fires when another retry finishes", async () => {
    const jobA = makeJob({ id: "job-a", guaranteed: true, prompt: "task A" });
    const jobB = makeJob({ id: "job-b", name: "Job B", guaranteed: true, prompt: "task B" });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);

    // Fire A and B, both fail → both get 10m retry timers
    await executeJob(scheduler, jobA);
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "error" }]);

    await executeJob(scheduler, jobB);
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "error" }]);

    // A's retry fires first → retrying=true
    // (Both timers will fire in the same advanceTimersByTimeAsync, but A was registered first)
    await vi.advanceTimersByTimeAsync(RETRY_MS);

    // At least one retryLastTurn/sendUserMessage retry was triggered
    const retryCalls = pi.retryLastTurn.mock.calls.length + pi.sendUserMessage.mock.calls.length - 2;
    expect(retryCalls).toBeGreaterThanOrEqual(1);
  });

  it("stop() resets retrying state and clears deferred queue", async () => {
    const jobA = makeJob({ id: "job-a", guaranteed: true });
    const jobB = makeJob({ id: "job-b", name: "Job B", guaranteed: true });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);

    await executeJob(scheduler, jobA);
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "error" }]);
    await vi.advanceTimersByTimeAsync(RETRY_MS); // A's retry fires, retrying=true

    await executeJob(scheduler, jobB); // B deferred

    scheduler.stop();

    // After stop, notifyAgentEnd is a no-op and no deferred sends happen
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1); // only A's original send
  });

  it("unscheduleJob() while retrying unblocks deferred queue", async () => {
    const jobA = makeJob({ id: "job-a", guaranteed: true });
    const jobB = makeJob({ id: "job-b", name: "Job B", guaranteed: true, prompt: "task B" });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);

    await executeJob(scheduler, jobA);
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "error" }]);
    await vi.advanceTimersByTimeAsync(RETRY_MS); // A retrying

    await executeJob(scheduler, jobB); // B deferred
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);

    // Removing A while it is being retried should unblock B
    (scheduler as any).unscheduleJob(jobA.id);
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(2); // B now sent
  });
});

// ---- concurrent startup sends ----

describe("sending flag serialises concurrent sends at startup", () => {
  it("defers jobs fired concurrently while one is already in-flight", async () => {
    const jobA = makeJob({ id: "job-a", guaranteed: true, prompt: "task A" });
    const jobB = makeJob({ id: "job-b", name: "Job B", guaranteed: true, prompt: "task B" });
    const jobC = makeJob({ id: "job-c", name: "Job C", guaranteed: true, prompt: "task C" });
    const storage = makeMockStorage([jobA, jobB, jobC]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);

    // Simulate three missed jobs firing concurrently (as start() does):
    // kick off all three without awaiting, then flush microtasks.
    const p1 = (scheduler as any).executeJobIfLeader(jobA);
    const p2 = (scheduler as any).executeJobIfLeader(jobB);
    const p3 = (scheduler as any).executeJobIfLeader(jobC);
    await Promise.all([p1, p2, p3]);

    // Only the first job should have been sent; B and C are deferred.
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    const prefix = `This is an automated scheduled prompt. Interpret and execute the following directly — phrases like "remind me" mean perform the action now, not schedule another reminder:\n\n`;
    expect(pi.sendUserMessage).toHaveBeenCalledWith(`${prefix}task A`, { deliverAs: "followUp" });

    // agent_end for A → B fires (legacy pi mock has no isIdle → agent_end drives the drain)
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(2);
    expect(pi.sendUserMessage).toHaveBeenLastCalledWith(`${prefix}task B`, { deliverAs: "followUp" });

    // agent_end for B → C fires
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(3);
    expect(pi.sendUserMessage).toHaveBeenLastCalledWith(`${prefix}task C`, { deliverAs: "followUp" });
  });

  it("defers a job that fires while a non-guaranteed send is in-flight", async () => {
    const jobA = makeJob({ id: "job-a", guaranteed: false, prompt: "task A" });
    const jobB = makeJob({ id: "job-b", name: "Job B", guaranteed: true, prompt: "task B" });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);

    const p1 = (scheduler as any).executeJobIfLeader(jobA);
    const p2 = (scheduler as any).executeJobIfLeader(jobB);
    await Promise.all([p1, p2]);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);

    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(2);
  });
});

// ---- guaranteed recurring job agent_end tracking ----

describe("guaranteed recurring (cron/interval) job waits for agent_end before marking success", () => {
  function makeCronJob(overrides: Partial<CronJob> = {}): CronJob {
    return {
      id: "cron-1",
      name: "Daily Routine",
      schedule: "0 8 * * * *", // daily at 08:00
      prompt: "good morning",
      enabled: true,
      type: "cron",
      runCount: 3,
      createdAt: new Date(Date.now() - 3 * 24 * 60 * 60 * 1000).toISOString(),
      lastRun: new Date(Date.now() - 24 * 60 * 60 * 1000).toISOString(), // ran yesterday
      lastStatus: "success",
      guaranteed: true,
      ...overrides,
    };
  }

  it("does not update lastRun immediately after send — defers until agent_end", async () => {
    const job = makeCronJob();
    const lastRunBefore = job.lastRun!;
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    // sendUserMessage should have fired
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);

    // lastRun must NOT have been bumped yet — it should stay as yesterday's value
    const updateCalls = storage.updateJob.mock.calls;
    const anyLastRunUpdate = updateCalls.some(
      ([, partial]: [string, Partial<CronJob>]) => partial.lastRun !== undefined && partial.lastRun !== lastRunBefore
    );
    expect(anyLastRunUpdate).toBe(false);
  });

  it("updates lastRun and marks success after agent_end reports success", async () => {
    const job = makeCronJob();
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    // Clear the call log so we can assert that the success update fires
    // in response to notifyAgentEnd, not prematurely in executeJob.
    storage.updateJob.mockClear();

    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);

    expect(storage.updateJob).toHaveBeenCalledWith(
      job.id,
      expect.objectContaining({ lastStatus: "success", runCount: job.runCount + 1 })
    );
    const lastRunUpdateCalls = storage.updateJob.mock.calls.filter(
      ([, partial]: [string, Partial<CronJob>]) => partial.lastRun !== undefined
    );
    expect(lastRunUpdateCalls.length).toBeGreaterThan(0);
    // The job must not be removed — it's recurring
    expect(storage.removeJob).not.toHaveBeenCalled();
  });

  it("does not remove the recurring job from storage on agent_end success", async () => {
    const job = makeCronJob();
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);

    expect(storage.removeJob).not.toHaveBeenCalled();
  });

  it("schedules a retry when agent_end reports model error", async () => {
    const job = makeCronJob();
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "error" }]);

    expect(storage.updateJob).toHaveBeenCalledWith(job.id, { lastStatus: "error" });
    expect(storage.removeJob).not.toHaveBeenCalled();

    // 10-minute retry fires
    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.retryLastTurn).toHaveBeenCalledTimes(1);
  });

  it("isMissed returns true for guaranteed cron job with lastStatus 'error' even when next natural occurrence is still in the future", () => {
    const scheduler = makeScheduler(makeMockStorage(), makeMockPi());
    // lastRun = just now → next natural occurrence is tomorrow → timing alone says "not missed"
    // but guaranteed + error should override and fire immediately
    const job = makeCronJob({
      schedule: "0 8 * * * *",
      lastRun: new Date().toISOString(),
      lastStatus: "error",
      guaranteed: true,
    });
    expect((scheduler as any).isMissed(job, new Date())).toBe(true);
  });

  it("isMissed returns true for guaranteed cron job with lastStatus 'sent' even when next natural occurrence is still in the future", () => {
    const scheduler = makeScheduler(makeMockStorage(), makeMockPi());
    const job = makeCronJob({
      schedule: "0 8 * * * *",
      lastRun: new Date().toISOString(),
      lastStatus: "sent",
      guaranteed: true,
    });
    expect((scheduler as any).isMissed(job, new Date())).toBe(true);
  });

  it("isMissed returns false for non-guaranteed cron job with lastStatus 'error' when next natural occurrence is in the future", () => {
    const scheduler = makeScheduler(makeMockStorage(), makeMockPi());
    // lastRun = just now → next occurrence is tomorrow → not missed
    const job = makeCronJob({
      schedule: "0 8 * * * *",
      lastRun: new Date().toISOString(),
      lastStatus: "error",
      guaranteed: false,
    });
    expect((scheduler as any).isMissed(job, new Date())).toBe(false);
  });
});

// ---- isMissed restart-recovery tests ----

describe("isMissed restart recovery for guaranteed once-jobs", () => {
  function isMissed(scheduler: CronScheduler, job: CronJob, now = new Date()): boolean {
    return (scheduler as any).isMissed(job, now);
  }

  it("returns true for a guaranteed once-job with lastStatus 'error'", () => {
    const scheduler = makeScheduler(makeMockStorage(), makeMockPi());
    const job = makeJob({
      schedule: new Date(Date.now() - 5000).toISOString(),
      lastRun: new Date(Date.now() - 3000).toISOString(),
      lastStatus: "error",
      guaranteed: true,
    });
    expect(isMissed(scheduler, job)).toBe(true);
  });

  it("returns true for a guaranteed once-job with lastStatus 'sent' (crash during delivery)", () => {
    const scheduler = makeScheduler(makeMockStorage(), makeMockPi());
    const job = makeJob({
      schedule: new Date(Date.now() - 5000).toISOString(),
      lastRun: new Date(Date.now() - 3000).toISOString(),
      lastStatus: "sent",
      guaranteed: true,
    });
    expect(isMissed(scheduler, job)).toBe(true);
  });

  it("returns false for a guaranteed once-job that completed successfully", () => {
    const scheduler = makeScheduler(makeMockStorage(), makeMockPi());
    const job = makeJob({
      schedule: new Date(Date.now() - 5000).toISOString(),
      lastRun: new Date(Date.now() - 3000).toISOString(),
      lastStatus: "success",
      guaranteed: true,
    });
    expect(isMissed(scheduler, job)).toBe(false);
  });

  it("returns false for a non-guaranteed once-job with error status", () => {
    const scheduler = makeScheduler(makeMockStorage(), makeMockPi());
    const job = makeJob({
      schedule: new Date(Date.now() - 5000).toISOString(),
      lastRun: new Date(Date.now() - 3000).toISOString(),
      lastStatus: "error",
      guaranteed: false,
    });
    expect(isMissed(scheduler, job)).toBe(false);
  });

  it("returns true for any once-job that has never run", () => {
    const scheduler = makeScheduler(makeMockStorage(), makeMockPi());
    const job = makeJob({
      schedule: new Date(Date.now() - 5000).toISOString(),
      lastRun: undefined,
      guaranteed: false,
    });
    expect(isMissed(scheduler, job)).toBe(true);
  });
});

// ---- start(): missed non-guaranteed recurring jobs catch up on restart ----
//
// Repro for the user's observation: two interval jobs (30m) showed "Next run:
// 12:49" at 14:58, hours after the next-scheduled time elapsed. Pi was offline
// when those fires were due. The original behaviour silently dropped the
// missed execution and re-armed a fresh setInterval — so an interval declared
// as "every 30 minutes" effectively becomes ~30m + offline-duration on the
// restart cycle. For a job that should have fired 20h ago, the correct
// response is to fire it once now and resume the cadence, not wait another
// full interval.
//
// The `guaranteed` flag still distinguishes in-session retry semantics on
// transient model errors / unconfirmed sends; it just no longer gates the
// "catch up a missed tick" decision.

describe("start(): missed non-guaranteed recurring jobs catch up on restart", () => {
  it("fires a missed non-guaranteed interval job once on startup", async () => {
    const now = Date.now();
    // lastRun was 2h ago, intervalMs = 30m → 3 fires were missed.
    const job: CronJob = {
      id: "interval-1",
      name: "Half-hourly",
      schedule: "30m",
      prompt: "ping",
      enabled: true,
      type: "interval",
      intervalMs: 30 * 60 * 1000,
      runCount: 4,
      createdAt: new Date(now - 4 * 60 * 60 * 1000).toISOString(),
      lastRun: new Date(now - 2 * 60 * 60 * 1000).toISOString(),
      lastStatus: "success",
      guaranteed: false,
    };
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    // Drain microtasks: executeJobIfLeader → acquireLeadership (mocked resolved) → executeJob.
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });

  it("getNextRun returns a future time after start() processes a missed interval job", async () => {
    const now = Date.now();
    const intervalMs = 30 * 60 * 1000;
    const job: CronJob = {
      id: "interval-2",
      name: "Half-hourly",
      schedule: "30m",
      prompt: "ping",
      enabled: true,
      type: "interval",
      intervalMs,
      runCount: 4,
      createdAt: new Date(now - 4 * 60 * 60 * 1000).toISOString(),
      lastRun: new Date(now - 2 * 60 * 60 * 1000).toISOString(),
      lastStatus: "success",
      guaranteed: false,
    };
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    await Promise.resolve();
    await Promise.resolve();

    const next = scheduler.getNextRun(job.id);
    expect(next).not.toBeNull();
    // The displayed "Next run" must point at the freshly-armed timer's first
    // fire (≈ now + intervalMs), not the long-elapsed pre-restart cadence.
    expect(next!.getTime()).toBeGreaterThan(now);
  });

  it("does not fire a non-guaranteed interval job that is NOT yet missed", async () => {
    // Guard against catching-up a job whose next tick is still in the future.
    const now = Date.now();
    const intervalMs = 30 * 60 * 1000;
    const job: CronJob = {
      id: "interval-3",
      name: "Half-hourly",
      schedule: "30m",
      prompt: "ping",
      enabled: true,
      type: "interval",
      intervalMs,
      runCount: 4,
      createdAt: new Date(now - 60 * 60 * 1000).toISOString(),
      // lastRun = 5m ago → next tick is in 25m → not missed.
      lastRun: new Date(now - 5 * 60 * 1000).toISOString(),
      lastStatus: "success",
      guaranteed: false,
    };
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    await Promise.resolve();
    await Promise.resolve();

    expect(pi.sendUserMessage).not.toHaveBeenCalled();
  });
});

// ---- Bug A regression: agentRunning gate via notifyAgentStart ----
//
// When notifyAgentStart() is called (e.g. from a user-initiated turn) the scheduler
// must defer any jobs that fire during that turn, not send them immediately.
// notifyAgentStart() exists now as a no-op stub — these tests fail at the *behavioral*
// assertions because the stub does not yet set any agentRunning flag.

describe("agentRunning gate: notifyAgentStart defers sends while agent is active (Bug A regression)", () => {
  it("defers a scheduled job fired while agent is running, sends it after the turn ends", async () => {
    const job = makeJob({ prompt: "scheduled task" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    // Signal that a turn is already in progress (e.g. user-initiated).
    scheduler.notifyAgentStart();

    // Scheduler timer fires while the turn is active — must defer, not send immediately.
    await (scheduler as any).executeJobIfLeader(job);

    // BUG: currently sends immediately because notifyAgentStart() is a no-op.
    // EXPECTED: no send yet.
    expect(pi.sendUserMessage).not.toHaveBeenCalled(); // ← FAILS: sendUserMessage WAS called

    // Turn ends — deferred job fires.
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });

  it("user-initiated turn's agent_end does not confirm a pending guaranteed job", () => {
    // notifyAgentStart with sending=false marks the turn as non-scheduler-initiated.
    // The subsequent agent_end must not consume pendingGuaranteedOnce.
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    // Inject a pending guaranteed job as if a prior scheduler send is in flight.
    (scheduler as any).pendingGuaranteedOnce = [job.id];
    // sending=false at this point — the upcoming turn is user-initiated.
    scheduler.notifyAgentStart();

    // User turn ends — should NOT confirm the pending guaranteed job.
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);

    // BUG: currently removes the job because all agent_end calls are treated equally.
    // EXPECTED: job stays pending.
    expect(storage.removeJob).not.toHaveBeenCalled(); // ← FAILS: job IS removed
    expect((scheduler as any).pendingGuaranteedOnce).toEqual([job.id]); // ← FAILS: queue was drained
  });

  it("scheduler-initiated turn's agent_end does confirm the guaranteed job", async () => {
    // notifyAgentStart with sending=true marks the turn as scheduler-initiated.
    // This is the happy-path: the job was sent, agent_start fires, agent_end confirms.
    const job = makeJob({ guaranteed: true, prompt: "scheduled task" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    await executeJob(scheduler, job); // sending=true, pendingGuaranteedOnce=[job.id]
    scheduler.notifyAgentStart();    // sending=true → should tag this as scheduler turn
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);

    // This already passes today because the stub notifyAgentStart does nothing and
    // notifyAgentEnd processes pendingGuaranteedOnce unconditionally.
    // It must still pass after the fix — confirming we haven't broken the happy path.
    expect(storage.removeJob).toHaveBeenCalledWith(job.id);
  });
});

// ---- Bug B regression: watchdog for permanently-stuck sending state ----
//
// If agent_end is suppressed (e.g. context compaction), sending stays true forever
// and guaranteed jobs are never retried. A watchdog timer must rescue this state.
// These tests use only existing methods; they fail at behavioral assertions.

const WATCHDOG_MS = 5 * 60 * 1000;

describe("watchdog rescues permanently-stuck sending state (Bug B regression)", () => {
  it("marks guaranteed job as error and retries when agent_end never arrives", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    // Job is sent successfully, but agent_end is never received (compaction suppressed it).
    await executeJob(scheduler, job);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);

    // Advance past the watchdog window with no agent_end.
    await vi.advanceTimersByTimeAsync(WATCHDOG_MS);

    // Watchdog must have marked the job as error.
    expect(storage.updateJob).toHaveBeenCalledWith(
      job.id,
      expect.objectContaining({ lastStatus: "error" }),
    );

    // After the retry delay fires, retryLastTurn() is used (context tail belongs to this job).
    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.retryLastTurn).toHaveBeenCalledTimes(1);
  });

  it("deferred jobs can fire after the watchdog resets the stuck sending flag", async () => {
    const jobA = makeJob({ id: "job-a", guaranteed: true });
    const jobB = makeJob({ id: "job-b", name: "Job B", prompt: "task B" });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    // jobA sends, gets stuck; jobB fires and is deferred.
    await (scheduler as any).executeJobIfLeader(jobA);
    await (scheduler as any).executeJobIfLeader(jobB);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1); // only jobA

    // No agent_end ever arrives — watchdog must eventually unblock jobB.
    // Watchdog setTimeout fires → calls processNextDeferred → schedules setTimeout(0)
    // for jobB. The inner setTimeout(0) needs a separate non-zero advance: vitest
    // fake timers won't fire timers scheduled inside another timer's callback when
    // the follow-up advance is 0ms.
    await vi.advanceTimersByTimeAsync(WATCHDOG_MS);
    await vi.advanceTimersByTimeAsync(1);

    // After the watchdog the sending flag is cleared and jobB fires.
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(2);
  });

  it("watchdog does not fire when agent_end arrives in time", async () => {
    const job = makeJob({ guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    await executeJob(scheduler, job);
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);

    // Advancing past the watchdog window must not trigger an extra send or error.
    await vi.advanceTimersByTimeAsync(WATCHDOG_MS + RETRY_MS);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect(storage.removeJob).toHaveBeenCalledWith(job.id);
  });
});

// ─── once-job past-due race at addJob time ────────────────────────────────────
//
// Repro for the race the user observed: an agent schedules a prompt very close
// to "now", the storage write or any other work between tool validation and
// scheduleJob() pushes Date.now() past the target time, and scheduleJob's
// `if (delay > 0)` guard then drops the timer silently. The job stays in
// storage as enabled but no setTimeout is ever registered, so it never fires
// until a session restart triggers isMissed() recovery.

describe("once-job race: schedule already past at addJob time", () => {
  it("fires on the next tick when schedule is already past at scheduleJob time (regression)", async () => {
    const job = makeJob({
      type: "once",
      schedule: new Date(Date.now() - 100).toISOString(), // 100ms in the past
      enabled: true,
      lastRun: undefined,
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.addJob(job);

    // Timer must have been registered even though schedule is past.
    expect((scheduler as any).intervals.has(job.id)).toBe(true);

    // Flushing the 0ms timer fires the prompt.
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });

  it("fires immediately when schedule is past at addJob time (EXPECTED behaviour)", async () => {
    // What SHOULD happen: scheduler treats a past-due once-job at addJob the
    // same way start() does — execute it (or schedule a 0ms timer) so the user
    // doesn't lose the prompt to a clock race.
    const job = makeJob({
      type: "once",
      schedule: new Date(Date.now() - 100).toISOString(),
      enabled: true,
      lastRun: undefined,
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.addJob(job);

    // Allow microtasks + any 0ms timer to flush.
    await vi.advanceTimersByTimeAsync(0);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });

  it("realistic race: '+0s'-style relative time validated at T, scheduleJob runs at T+ε, still fires (regression)", async () => {
    // Mirrors the tool flow: parseRelativeTime("+0s") returns ISO of `now`,
    // storage.addJob writes a JSON file (atomic temp+rename), and by the time
    // scheduler.addJob → scheduleJob computes `delay = target - Date.now()`
    // the value is <= 0. The fix clamps delay to 0 so a timer is always created.
    const targetIso = new Date(Date.now()).toISOString();
    // Simulate the gap between tool validation and scheduleJob actually running.
    vi.setSystemTime(Date.now() + 5);
    const job = makeJob({
      type: "once",
      schedule: targetIso,
      enabled: true,
      lastRun: undefined,
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.addJob(job);

    expect((scheduler as any).intervals.has(job.id)).toBe(true);
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });
});

// ─── context-aware routing ─────────────────────────────────────────────────────

describe("context-aware routing", () => {
  it("calls sendUserMessageToContext and sendMessageToContext when targetContext is set", async () => {
    const job = makeJob({ targetContext: "+alice" });
    const storage = makeMockStorage([job]);
    const pi = {
      ...makeMockPi(),
      sendMessageToContext: vi.fn(),
      sendUserMessageToContext: vi.fn(),
    };
    const scheduler = makeScheduler(storage, pi as any);

    await executeJob(scheduler, job);

    expect(pi.sendUserMessageToContext).toHaveBeenCalledWith(
      "+alice",
      expect.stringContaining(job.prompt),
      { deliverAs: "followUp" }
    );
    expect(pi.sendMessageToContext).toHaveBeenCalledWith(
      "+alice",
      expect.objectContaining({ customType: "scheduled_prompt" })
    );
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect(pi.sendMessage).not.toHaveBeenCalled();
  });

  it("calls sendUserMessage and sendMessage when targetContext is undefined", async () => {
    const job = makeJob({ targetContext: undefined });
    const storage = makeMockStorage([job]);
    const pi = {
      ...makeMockPi(),
      sendMessageToContext: vi.fn(),
      sendUserMessageToContext: vi.fn(),
    };
    const scheduler = makeScheduler(storage, pi as any);

    await executeJob(scheduler, job);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect(pi.sendMessage).toHaveBeenCalledTimes(1);
    expect(pi.sendUserMessageToContext).not.toHaveBeenCalled();
    expect(pi.sendMessageToContext).not.toHaveBeenCalled();
  });

  it("falls back to sendUserMessage when pi lacks sendUserMessageToContext", async () => {
    const job = makeJob({ targetContext: "+alice" });
    const storage = makeMockStorage([job]);
    // pi does NOT have sendUserMessageToContext / sendMessageToContext
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi as any);

    await executeJob(scheduler, job);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect(pi.sendMessage).toHaveBeenCalledTimes(1);
  });
});

// ─── isStreaming race during agent_end emit ──────────────────────────────────
//
// Pi-mono's runtime (agent.ts:520):
//   `agent_end` only means no further loop events will be emitted. The run is
//   considered idle later, after all awaited listeners for `agent_end` finish
//   and `finishRun()` clears runtime-owned state.
//
// pi-mono's wrapper (agent-session.ts:2219) is fire-and-forget:
//   sendUserMessage: (content, options) => {
//     this.sendUserMessage(content, options).catch((err) =>
//       runner.emitError({ extensionPath: "<runtime>", ... })
//     );
//   }
//
// Consequence: when our notifyAgentEnd calls processNextDeferred → executeJobIfLeader
// → executeJob → sendUserMessage, the *entire microtask chain* unwinds before pi's
// `finally { finishRun() }` runs. So sendUserMessage is invoked while isStreaming is
// still true. The wrapper swallows the rejection (our try/catch never sees it) and
// pi reports it via emitError as `Extension "<runtime>" error: Agent is already
// processing`.
//
// Fix: processNextDeferred wraps the work in setTimeout(0) — a macrotask, which fires
// after every microtask in pi's agent_end unwind, including finishRun().

describe("processNextDeferred defers via setTimeout(0) so sends fire AFTER pi's finishRun (race fix)", () => {
  it("draining only microtasks after notifyAgentEnd does NOT trigger the deferred send — only macrotask advance does", async () => {
    // This is the empirical exhibit: with the fix, B's send is in the macrotask queue
    // (where it lands after pi's finishRun has run). Without the fix it would land in
    // the microtask queue and race against pi's still-true isStreaming flag.
    const jobA = makeJob({ id: "job-a", prompt: "A" });
    const jobB = makeJob({ id: "job-b", name: "Job B", prompt: "B" });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    // A and B fire concurrently; A goes immediately, B is deferred.
    const pA = (scheduler as any).executeJobIfLeader(jobA);
    const pB = (scheduler as any).executeJobIfLeader(jobB);
    await Promise.all([pA, pB]);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1); // A only
    expect((scheduler as any).deferredActions).toHaveLength(1); // B queued

    // A's turn ends. processNextDeferred fires inside notifyAgentEnd.
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);

    // Drain ONLY microtasks — no fake-timer advance.
    // (`advanceTimersByTimeAsync(0)` would also fire setTimeout(0); we avoid it here
    //  to distinguish micro- from macrotask scheduling.)
    for (let i = 0; i < 20; i++) await Promise.resolve();

    // With the fix: B is queued as a macrotask, NOT yet fired.
    // Without the fix: B would have fired through the microtask chain.
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);

    // Advance fake timers by 0 → setTimeout(0) callback fires → B is sent.
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(2);
  });

  it("stop() cancels pending deferral timers", async () => {
    const jobA = makeJob({ id: "job-a", prompt: "A" });
    const jobB = makeJob({ id: "job-b", name: "Job B", prompt: "B" });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    const pA = (scheduler as any).executeJobIfLeader(jobA);
    const pB = (scheduler as any).executeJobIfLeader(jobB);
    await Promise.all([pA, pB]);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);

    // notifyAgentEnd schedules B's send via setTimeout(0).
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);

    // Stop the scheduler before the macrotask fires.
    scheduler.stop();

    // Advancing timers must NOT trigger the deferred send.
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });
});

// ─── Realistic-mock test: the catch block's race handler was dead code ────────
//
// The previous "Agent is already processing" handler in executeJob's catch block
// was unreachable from real pi. pi-mono's wrapper is fire-and-forget — the rejection
// is swallowed inside the wrapper's `.catch`, so no exception ever propagates to our
// try/catch. The handler that pushed jobs back to deferredActions on
// `errMsg.includes("Agent is already processing")` could never run.
//
// Earlier tests created the false impression of coverage by mocking sendUserMessage
// to *synchronously throw* — a behavior pi-mono's wrapper does not exhibit. This
// test uses a realistic mock and verifies the catch's recovery path is NOT taken.

describe("realistic pi behavior: sendUserMessage wrapper is fire-and-forget", () => {
  it("the catch block does not fire when the wrapper returns void (which is real pi behavior)", async () => {
    const job = makeJob({ guaranteed: true, prompt: "task" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    // Realistic mock: returns void synchronously, never throws.
    // (Mirrors agent-session.ts:2219, which fires the underlying call and routes
    //  rejections to runner.emitError — never up the call stack.)
    pi.sendUserMessage.mockImplementation(() => undefined);
    pi.sendMessage.mockImplementation(() => undefined);

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);

    // Try block completed: success-path side effects fired.
    expect((scheduler as any).pendingGuaranteedOnce).toEqual([job.id]);
    expect(storage.updateJob).toHaveBeenCalledWith(job.id, { lastStatus: "sent" });

    // Catch-block-only side effects did NOT fire:
    //   - The race handler would have unshifted job into deferredActions.
    //   - The fall-through error path would have set lastStatus: "error".
    expect((scheduler as any).deferredActions).toHaveLength(0);
    expect(storage.updateJob).not.toHaveBeenCalledWith(
      job.id,
      expect.objectContaining({ lastStatus: "error" }),
    );
  });
});

// ---- dedicated-context job: failure detection ----
//
// Regression: `pi -p` exits with code 0 even when the request failed (e.g. a
// transient "Connection error." emitted to stderr with no assistant reply on
// stdout). Trusting the exit code alone caused the scheduler to mark these
// runs as "success" — once-jobs were dropped, recurring jobs had their
// lastStatus flipped to "success", and guaranteed retries never fired.
//
// We treat empty stdout as a failure regardless of exit code, since a
// successful `pi -p` always produces an assistant reply.

describe("dedicated-context job failure detection", () => {
  async function runDedicated(scheduler: CronScheduler, job: CronJob) {
    await (scheduler as any).executeDedicatedJob(job);
  }

  it("marks a once-job as error and schedules retry when stdout is empty and stderr has a connection error (exit 0)", async () => {
    const job = makeJob({ guaranteed: true, dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.exec.mockResolvedValueOnce({ stdout: "", stderr: "Connection error.", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi);
    await runDedicated(scheduler, job);

    // Job NOT removed; lastStatus flipped to "error"; retry timer queued.
    expect(storage.removeJob).not.toHaveBeenCalled();
    expect(storage.updateJob).toHaveBeenCalledWith(job.id, { lastStatus: "error" });

    const record = (storage.addRunRecord as ReturnType<typeof vi.fn>).mock.calls.at(-1)?.[0];
    expect(record).toMatchObject({ jobId: job.id, status: "error" });
    expect(record.output).toContain("Connection error.");

    // Retry fires after 10m and re-invokes pi.exec (one retry attempt).
    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.exec).toHaveBeenCalledTimes(2);
  });

  it("marks a once-job as error even with empty stdout AND empty stderr (exit 0)", async () => {
    const job = makeJob({ guaranteed: true, dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.exec.mockResolvedValueOnce({ stdout: "", stderr: "", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi);
    await runDedicated(scheduler, job);

    expect(storage.removeJob).not.toHaveBeenCalled();
    expect(storage.updateJob).toHaveBeenCalledWith(job.id, { lastStatus: "error" });
  });

  it("marks a non-guaranteed once-job as error (and removes it) when stdout is empty", async () => {
    const job = makeJob({ guaranteed: false, dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.exec.mockResolvedValueOnce({ stdout: "", stderr: "Connection error.", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi);
    await runDedicated(scheduler, job);

    // Non-guaranteed once-jobs are dropped on failure (not retried), but the
    // run record must still report status: "error".
    expect(storage.removeJob).toHaveBeenCalledWith(job.id);
    const record = (storage.addRunRecord as ReturnType<typeof vi.fn>).mock.calls.at(-1)?.[0];
    expect(record).toMatchObject({ status: "error" });
  });

  it("treats a successful run (JSONL stream with agent_end, exit 0) as success and removes the once-job", async () => {
    const job = makeJob({ guaranteed: true, dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    // pi --mode json emits one JSON object per line; the final agent_end carries the full message array.
    const jsonl = [
      JSON.stringify({ type: "agent_start" }),
      JSON.stringify({
        type: "agent_end",
        messages: [
          { role: "user", content: "do the thing" },
          { role: "assistant", content: [{ type: "text", text: "All done." }], stopReason: "stop" },
        ],
      }),
    ].join("\n");
    pi.exec.mockResolvedValueOnce({ stdout: jsonl, stderr: "", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi);
    await runDedicated(scheduler, job);

    expect(storage.removeJob).toHaveBeenCalledWith(job.id);
    const record = (storage.addRunRecord as ReturnType<typeof vi.fn>).mock.calls.at(-1)?.[0];
    expect(record).toMatchObject({ status: "success" });
    expect(record.output).toContain("All done.");
    expect(record.output).toContain("[exit=0");
  });

  it("treats a non-zero exit code as error even when stdout is non-empty", async () => {
    const job = makeJob({ guaranteed: true, dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.exec.mockResolvedValueOnce({ stdout: "partial reply", stderr: "boom", code: 2, killed: false });

    const scheduler = makeScheduler(storage, pi);
    await runDedicated(scheduler, job);

    expect(storage.removeJob).not.toHaveBeenCalled();
    expect(storage.updateJob).toHaveBeenCalledWith(job.id, { lastStatus: "error" });
  });

  it("records error status on a recurring job's run record when stdout is empty", async () => {
    const job = makeJob({
      type: "interval",
      schedule: "1h",
      dedicatedContext: true,
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.exec.mockResolvedValueOnce({ stdout: "", stderr: "Connection error.", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi);
    await runDedicated(scheduler, job);

    // Recurring job: not removed, but lastStatus must be "error" — not "success".
    expect(storage.removeJob).not.toHaveBeenCalled();
    const updateCalls = (storage.updateJob as ReturnType<typeof vi.fn>).mock.calls;
    const finalUpdate = updateCalls.at(-1)?.[1];
    expect(finalUpdate).toMatchObject({ lastStatus: "error" });

    const record = (storage.addRunRecord as ReturnType<typeof vi.fn>).mock.calls.at(-1)?.[0];
    expect(record).toMatchObject({ status: "error" });
  });
});

// ---- runJobNow: public retry-on-demand entry point ----

describe("runJobNow (public API for /schedule-prompt retry)", () => {
  it("fires a non-dedicated job through executeJobIfLeader", async () => {
    const job = makeJob({ id: "job-1", prompt: "p", guaranteed: false });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    await scheduler.runJobNow(job.id);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect(pi.sendUserMessage).toHaveBeenCalledWith(expect.stringContaining("p"), { deliverAs: "followUp" });
  });

  it("fires a dedicated job through executeDedicatedJob", async () => {
    const job = makeJob({ id: "job-1", dedicatedContext: true, prompt: "p" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.exec.mockResolvedValueOnce({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    const scheduler = makeScheduler(storage, pi);

    await scheduler.runJobNow(job.id);
    // Dedicated jobs are fire-and-forget inside executeJobIfLeader; let the await chain settle.
    await vi.advanceTimersByTimeAsync(0);

    expect(pi.exec).toHaveBeenCalledTimes(1);
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
  });

  it("fires a recurring job that is currently disabled (enabled flag governs only automatic firing)", async () => {
    // Canonical use case: user disabled a recurring job to investigate, then
    // wants to manually re-run it.
    const job: CronJob = {
      id: "cron-1",
      name: "Daily",
      schedule: "0 0 8 * * *",
      prompt: "p",
      enabled: false,
      type: "cron",
      runCount: 0,
      createdAt: new Date().toISOString(),
    };
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    await scheduler.runJobNow(job.id);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    // We do NOT silently re-enable the job; it remains disabled afterwards.
    expect(storage.getJob(job.id)?.enabled).toBe(false);
  });

  it("throws when no job with the given id exists in storage", async () => {
    const scheduler = makeScheduler(makeMockStorage(), makeMockPi());
    await expect(scheduler.runJobNow("nope")).rejects.toThrow(/Job nope not found/);
  });

  it("retrying the SAME dedicated job while it's running queues a fresh run for after it finishes (and reports 'queued')", async () => {
    // User's actual scenario: dedicated job A is running; user does
    // /schedule-prompt retry (resolves to A). Old behaviour: silently no-op.
    // New behaviour: queue a follow-up run; surface "queued" to the caller.
    const job = makeJob({ id: "j", dedicatedContext: true, prompt: "p" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();

    let resolveFirst!: (value: any) => void;
    const okPayload = {
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    };
    let firstSignal: AbortSignal | undefined;
    let callCount = 0;
    (pi.exec as any).mockImplementation((_cmd: unknown, _args: unknown, opts: any) => {
      callCount++;
      if (callCount === 1) {
        firstSignal = opts?.signal;
        return new Promise((r) => { resolveFirst = r; });
      }
      return Promise.resolve(okPayload);
    });

    const scheduler = makeScheduler(storage, pi);

    // Start the first run. Subprocess is hanging.
    const firstResult = await scheduler.runJobNow(job.id);
    expect(firstResult).toBe("fired");
    expect(pi.exec).toHaveBeenCalledTimes(1);

    // While first is in-flight, user retries the same job.
    const secondResult = await scheduler.runJobNow(job.id);
    expect(secondResult).toBe("queued");
    // Critically, the running subprocess was NOT aborted.
    expect(firstSignal?.aborted).toBe(false);
    // No new subprocess started yet — it's queued.
    expect(pi.exec).toHaveBeenCalledTimes(1);

    // First run finishes.
    resolveFirst(okPayload);
    // Drain the executeDedicatedJob completion path. There are several await
    // points (storage writes, format, notify) plus the inner await pi.exec on
    // the queued retry, so loop generously.
    for (let i = 0; i < 30; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);

    // The queued retry has now fired as a SECOND subprocess.
    expect(pi.exec).toHaveBeenCalledTimes(2);
  });

  it("a second runJobNow on the same in-flight dedicated job is de-duped by runningDedicatedJobs", async () => {
    const job = makeJob({ id: "job-1", dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    // Make exec hang so the first run is still in-flight when we call again.
    let resolveFirst!: (value: any) => void;
    pi.exec.mockReturnValueOnce(new Promise((r) => { resolveFirst = r; }));

    const scheduler = makeScheduler(storage, pi);
    void scheduler.runJobNow(job.id);
    await Promise.resolve();
    await Promise.resolve();
    // Second call while first is still running.
    await scheduler.runJobNow(job.id);

    // Only one subprocess kicked off.
    expect(pi.exec).toHaveBeenCalledTimes(1);

    // Resolve the first so we don't leak a pending promise.
    resolveFirst({
      stdout: JSON.stringify({ type: "agent_end", messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }] }),
      stderr: "",
      code: 0,
      killed: false,
    });
    await vi.advanceTimersByTimeAsync(0);
  });

  it("defers a non-dedicated retry when a previous send is still in-flight (sending=true)", async () => {
    // First non-dedicated job is sent and waiting for agent_end. Calling runJobNow on
    // a second job before that turn finishes must NOT race past the gate; the second
    // job should sit in deferredActions and fire only after the first turn ends.
    const jobA = makeJob({ id: "job-a", prompt: "A" });
    const jobB = makeJob({ id: "job-b", name: "B", prompt: "B" });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    await scheduler.runJobNow(jobA.id);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1); // A is sent, sending=true

    // Now retry B while A's turn hasn't ended.
    await scheduler.runJobNow(jobB.id);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1); // B is deferred, not sent

    // A's turn ends → deferred B fires via the setTimeout(0) macrotask.
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(2);
  });

  it("defers a non-dedicated retry while a user-initiated turn is active (agentRunning=true)", async () => {
    // A user-initiated turn is in progress (agent_start fired without a preceding
    // scheduler send). runJobNow on a job during that turn must defer until agent_end,
    // not race against the still-streaming user turn.
    const job = makeJob({ id: "job-1", prompt: "scheduled" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.notifyAgentStart(); // user-initiated turn

    await scheduler.runJobNow(job.id);
    expect(pi.sendUserMessage).not.toHaveBeenCalled(); // deferred

    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });

  it("dedicated-job notifications are session entries, never agent messages, idle or streaming", async () => {
    // Three invariants in one test:
    //
    // 1) Never an agent message. pi.sendMessage creates a role:"custom" message,
    //    which pi-mono's convertToLlm turns into a plain role:"user" message —
    //    and during a streaming turn sendCustomMessage routes it to agent.steer(),
    //    which the agent loop drains after the turn and answers. That is how
    //    "[Scheduled Prompt] Processing ended." ended up being replied to as if
    //    the user had typed it. appendEntry writes a session *entry* instead:
    //    never in agent.state.messages, so never in context and never steered.
    //
    // 2) No silent parking. deliverAs:"nextTurn" was the other candidate fix, but
    //    pi-mono holds those in _pendingNextTurnMessages and emits nothing until
    //    the next user prompt drains the queue — on an idle session a reminder
    //    would sit invisibly forever. Entries emit immediately either way.
    //
    // 3) Agent-leak protection (structural, retained): the dedicated prompt stays
    //    out of the notification body and is exposed only via details.prompt, so
    //    even the cross-context message path can't feed the host agent the
    //    dedicated job's own workflow.
    const job = makeJob({
      id: "ded",
      dedicatedContext: true,
      name: "Daily Routine: X",
      prompt: "PROMPT_TEXT_THAT_MUST_NOT_LEAK",
      // Recurring so the job survives the first run and the streaming-path
      // assertion below can fire it again.
      type: "cron",
      schedule: "0 0 0 * * *",
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.exec.mockResolvedValueOnce({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    const scheduler = makeScheduler(storage, pi);

    // Idle path: notifications go out as entries, immediately.
    await scheduler.runJobNow(job.id);
    await vi.advanceTimersByTimeAsync(0);

    expect(pi.appendEntry).toHaveBeenCalled();
    // Nothing may reach the agent's message list.
    expect(pi.sendMessage).not.toHaveBeenCalled();
    const seen = pi.appendEntry.mock.calls.map(([customType]: any[]) => customType);
    expect(seen).toContain("scheduled_prompt_begin");
    expect(seen).toContain("scheduled_prompt_end");
    for (const [customType, data] of pi.appendEntry.mock.calls as [string, any][]) {
      // The notification body must NEVER contain the prompt text.
      expect(data?.text ?? "").not.toContain("PROMPT_TEXT_THAT_MUST_NOT_LEAK");
      // The begin notification still routes the prompt through the structured
      // payload for the renderer.
      if (customType === "scheduled_prompt_begin") {
        expect(data?.prompt).toBe("PROMPT_TEXT_THAT_MUST_NOT_LEAK");
      }
    }

    // Streaming path: an active agent turn must change nothing. This is the
    // regression that matters — under sendMessage this is exactly where the
    // agent.steer() branch kicked in and the status line became a user turn.
    pi.appendEntry.mockClear();
    pi.sendMessage.mockClear();
    pi.exec.mockResolvedValueOnce({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    scheduler.notifyAgentStart();
    await scheduler.runJobNow(job.id);
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.appendEntry).toHaveBeenCalled();
    expect(pi.sendMessage).not.toHaveBeenCalled();
    for (const [, data] of pi.appendEntry.mock.calls as [string, any][]) {
      // Prompt-scrub invariant must still hold under streaming.
      expect(data?.text ?? "").not.toContain("PROMPT_TEXT_THAT_MUST_NOT_LEAK");
    }
  });

  it("retrying a DIFFERENT dedicated job while one is still in-flight queues it (no parallel exec) without aborting the running one", async () => {
    // Dedicated/command subprocesses are host-serialized: only one runs at a
    // time. Two daily routines scheduled for the same minute would otherwise
    // hammer the model provider in parallel and race on any shared output
    // files. The second job waits in the queue until the first finishes;
    // meanwhile the running job's AbortController must NOT be triggered by
    // the enqueue.
    const jobA = makeJob({ id: "A", dedicatedContext: true });
    const jobB = makeJob({ id: "B", dedicatedContext: true });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();

    let resolveA!: (value: any) => void;
    const aPromise = new Promise<any>((r) => { resolveA = r; });
    let aSignal: AbortSignal | undefined;
    let resolveB!: (value: any) => void;
    const bPromise = new Promise<any>((r) => { resolveB = r; });
    let bSignal: AbortSignal | undefined;

    (pi.exec as any).mockImplementation((_cmd: unknown, _args: unknown, opts: any) => {
      if (!aSignal) {
        aSignal = opts?.signal;
        return aPromise;
      }
      bSignal = opts?.signal;
      return bPromise;
    });

    const scheduler = makeScheduler(storage, pi);

    // Start A.
    void scheduler.runJobNow(jobA.id);
    await Promise.resolve();
    await Promise.resolve();
    expect(pi.exec).toHaveBeenCalledTimes(1);
    expect(aSignal?.aborted).toBe(false);

    // While A hangs, retry B. B should be queued, not fired.
    void scheduler.runJobNow(jobB.id);
    await Promise.resolve();
    await Promise.resolve();
    expect(pi.exec).toHaveBeenCalledTimes(1);
    expect(bSignal).toBeUndefined();
    // CRITICAL: A's signal must NOT have been aborted by enqueueing B.
    expect(aSignal?.aborted).toBe(false);

    // Resolve A. The drain should now fire B.
    const okPayload = {
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    };
    resolveA(okPayload);
    // Drain executeDedicatedJob's post-await microtasks and the drain dispatch.
    for (let i = 0; i < 10; i++) await Promise.resolve();
    expect(pi.exec).toHaveBeenCalledTimes(2);
    expect(bSignal?.aborted).toBe(false);

    resolveB(okPayload);
    await vi.advanceTimersByTimeAsync(0);
  });

  it("two cron jobs whose schedules collide do NOT spawn parallel subprocesses (queued serially)", async () => {
    // Regression for the user's report: two daily routines scheduled for the
    // same minute both fired "Processing begins" notifications at once,
    // overwhelming the model API.
    const jobA = makeJob({ id: "A", dedicatedContext: true });
    const jobB = makeJob({ id: "B", dedicatedContext: true });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();

    let resolveA!: (value: any) => void;
    const aPromise = new Promise<any>((r) => { resolveA = r; });
    (pi.exec as any).mockImplementationOnce(() => aPromise);
    (pi.exec as any).mockResolvedValue({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });

    const scheduler = makeScheduler(storage, pi);

    // Both jobs' cron ticks fire in the same event-loop turn.
    await (scheduler as any).executeJobIfLeader(jobA);
    await (scheduler as any).executeJobIfLeader(jobB);
    await Promise.resolve();
    await Promise.resolve();

    // Only A is running; B is in the queue.
    expect(pi.exec).toHaveBeenCalledTimes(1);

    // A finishes → B drains.
    resolveA({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    for (let i = 0; i < 10; i++) await Promise.resolve();
    expect(pi.exec).toHaveBeenCalledTimes(2);
  });

  it("dedicated retry is independent of the main-session send/agentRunning gate", async () => {
    // A dedicated retry runs in a subprocess and must NOT be deferred when the main
    // session's agent is busy — the user explicitly asked for a fresh run.
    const dedicated = makeJob({ id: "ded", dedicatedContext: true, prompt: "p" });
    const storage = makeMockStorage([dedicated]);
    const pi = makeMockPi();
    pi.exec.mockResolvedValue({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    const scheduler = makeScheduler(storage, pi);

    // Main session's user turn is active.
    scheduler.notifyAgentStart();

    await scheduler.runJobNow(dedicated.id);
    await vi.advanceTimersByTimeAsync(0);

    // Dedicated subprocess fires immediately, regardless of agentRunning.
    expect(pi.exec).toHaveBeenCalledTimes(1);
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
  });
});

// ---- start(): missed-job triage (Bug 1: /new must not refire failed jobs) ----
//
// After /new, scheduler.start() iterates jobs and historically fired any guaranteed
// job in lastStatus=error|sent immediately. With three dedicated jobs that's three
// pi subprocesses launched in parallel — the user observed 2/3 timing out at the
// 5-min mark. Fix: route error/sent state through the retry timer.

// ---- recursive-spawn prevention for dedicated cron jobs (Bug 2) ----
//
// Commit de11762 ("pick up scheduled recurring jobs that didn't fire") added
// a missed-job fire-on-start path. For a dedicated cron job, the parent pi
// fires the job and spawns `pi --mode json -p ...`. That child loads its own
// pi-schedule-prompt module and runs scheduler.start() — sees the same job
// in storage with lastRun from the prior tick and lastStatus="running" (set
// by the parent at scheduler.ts:1188). isMissed() returns true, and:
//   - Path A (guaranteed, lines 237-246): "running" is not in {error,sent}
//     so the else branch fires.
//   - Path B (non-guaranteed recurring, lines 255-264): no status guard at
//     all — always fires.
// Either path dispatches enqueueOrRunSubprocess → executeDedicatedJob →
// pi.exec("pi", ...), spawning a grandchild. Each layer is a live pi process
// running the same workflow concurrently — the host OOMs.

describe("start(): does not recursively spawn when a dedicated job is already running (lastStatus=running)", () => {
  function makeCronJob(overrides: Partial<CronJob> = {}): CronJob {
    return {
      id: "cron-r",
      name: "Daily Routine",
      schedule: "0 30 22 * * *",
      prompt: "do daily things",
      enabled: true,
      type: "cron",
      runCount: 1,
      createdAt: new Date(Date.now() - 7 * 24 * 60 * 60 * 1000).toISOString(),
      lastRun: new Date(Date.now() - 24 * 60 * 60 * 1000).toISOString(),
      guaranteed: true,
      // A LIVE owner (this test process) with a fresh run-start represents the
      // parent pi that set "running" and is still executing the job — stale-running
      // recovery must leave it alone so start()'s fork-bomb guard still applies.
      runnerPid: process.pid,
      runStartedAt: new Date().toISOString(),
      ...overrides,
    };
  }

  it("guaranteed dedicated cron in lastStatus=running with lastRun from a prior tick does NOT re-fire (Path A)", async () => {
    const job = makeCronJob({
      dedicatedContext: true,
      guaranteed: true,
      lastStatus: "running",
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    await Promise.resolve();
    await Promise.resolve();

    expect(pi.exec).not.toHaveBeenCalled();
  });

  it("non-guaranteed dedicated cron in lastStatus=running with lastRun from a prior tick does NOT re-fire (Path B)", async () => {
    const job = makeCronJob({
      dedicatedContext: true,
      guaranteed: false,
      lastStatus: "running",
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    await Promise.resolve();
    await Promise.resolve();

    expect(pi.exec).not.toHaveBeenCalled();
  });

  it("guaranteed dedicated interval in lastStatus=running with lastRun older than intervalMs does NOT re-fire", async () => {
    const job = makeJob({
      id: "int-r",
      name: "Hourly Routine",
      type: "interval",
      intervalMs: 60 * 60 * 1000,
      schedule: "60m",
      dedicatedContext: true,
      guaranteed: true,
      lastRun: new Date(Date.now() - 2 * 60 * 60 * 1000).toISOString(),
      lastStatus: "running",
      // Live owner + fresh run-start = a parent pi still executing this run.
      runnerPid: process.pid,
      runStartedAt: new Date().toISOString(),
      runCount: 1,
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    await Promise.resolve();
    await Promise.resolve();

    expect(pi.exec).not.toHaveBeenCalled();
  });
});

// ---- stale-"running" recovery on startup (crashed/killed runs) ----
//
// A run sets lastStatus="running" and only writes a terminal status once it
// settles. If the owning process dies first (host crash, kill, AbortError paths
// that return without touching storage), the job is frozen at "running" forever
// — and start() deliberately refuses to re-fire "running" jobs (fork-bomb
// guard), so it never auto-recovers. recoverStaleRunningJobs() resets such jobs
// to "error" IFF no live process owns the run, using the per-job runnerPid +
// runStartedAt recorded at the "running" transition. A LIVE, recent owner (the
// parent pi still executing a dedicated job) must be left untouched.
describe("start(): recovers stale 'running' jobs whose owner died", () => {
  // Any pid the OS reports as non-existent. On Linux pids stay well below 2**22,
  // so 2**30 is reliably dead; guard by confirming ESRCH just in case.
  function findDeadPid(): number {
    for (let pid = 2 ** 30; pid > 2 ** 20; pid--) {
      try {
        process.kill(pid, 0);
      } catch (e: any) {
        if (e.code === "ESRCH") return pid;
      }
    }
    return 2 ** 30;
  }

  function makeRunningCron(overrides: Partial<CronJob> = {}): CronJob {
    return {
      id: "stuck",
      name: "Daily Routine",
      schedule: "0 30 22 * * *",
      prompt: "do daily things",
      enabled: true,
      type: "cron",
      runCount: 5,
      createdAt: new Date(Date.now() - 7 * 24 * 60 * 60 * 1000).toISOString(),
      lastRun: new Date(Date.now() - 24 * 60 * 60 * 1000).toISOString(),
      guaranteed: true,
      lastStatus: "running",
      dedicatedContext: true,
      ...overrides,
    };
  }

  it("resets a legacy stuck job (no runnerPid/runStartedAt) to 'error'", async () => {
    // The real-world case: 7 jobs frozen at "running" from before this field existed.
    const job = makeRunningCron();
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    await Promise.resolve();
    await Promise.resolve();

    expect(storage._store.get("stuck")?.lastStatus).toBe("error");
    // Guaranteed → routed through the retry timer, not an immediate re-fire.
    expect(pi.exec).not.toHaveBeenCalled();
  });

  it("resets a job whose runnerPid is dead", async () => {
    const job = makeRunningCron({ runnerPid: findDeadPid(), runStartedAt: new Date().toISOString() });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    await Promise.resolve();
    await Promise.resolve();

    expect(storage._store.get("stuck")?.lastStatus).toBe("error");
  });

  it("resets a job whose runStartedAt predates the max run window even if runnerPid is alive (pid-recycling backstop)", async () => {
    const job = makeRunningCron({
      runnerPid: process.pid, // alive, but the run started too long ago to be real
      runStartedAt: new Date(Date.now() - 3 * 60 * 60 * 1000).toISOString(),
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    await Promise.resolve();
    await Promise.resolve();

    expect(storage._store.get("stuck")?.lastStatus).toBe("error");
  });

  it("does NOT reset a job with a live owner and a fresh run-start (parent still executing)", async () => {
    const job = makeRunningCron({ runnerPid: process.pid, runStartedAt: new Date().toISOString() });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    await Promise.resolve();
    await Promise.resolve();

    expect(storage._store.get("stuck")?.lastStatus).toBe("running");
    expect(pi.exec).not.toHaveBeenCalled();
  });

  it("catches up a non-guaranteed recurring job once recovered (handled as if it did not run)", async () => {
    const job = makeRunningCron({ guaranteed: false }); // legacy stuck, non-guaranteed
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    for (let i = 0; i < 10; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);

    // Reset to "error" (see below), then start()'s missed-recurring path fires
    // the catch-up run — the dedicated subprocess is spawned.
    expect(pi.exec).toHaveBeenCalledTimes(1);
  });
});

describe("start(): triages missed jobs by lastStatus (Bug 1: /new re-fire prevention)", () => {
  function makeCronJob(overrides: Partial<CronJob> = {}): CronJob {
    return {
      id: "cron-1",
      name: "Daily Routine",
      schedule: "0 0 8 * * *",
      prompt: "good morning",
      enabled: true,
      type: "cron",
      runCount: 1,
      createdAt: new Date(Date.now() - 7 * 24 * 60 * 60 * 1000).toISOString(),
      lastRun: new Date(Date.now() - 24 * 60 * 60 * 1000).toISOString(),
      guaranteed: true,
      ...overrides,
    };
  }

  it("does NOT immediately fire a guaranteed cron job whose previous run errored", async () => {
    const job = makeCronJob({ lastStatus: "error", dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();

    // Microtask flush — confirm no immediate execution.
    await Promise.resolve();
    expect(pi.exec).not.toHaveBeenCalled();
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
  });

  it("does NOT immediately fire a guaranteed cron job whose previous run was 'sent' (unconfirmed)", async () => {
    const job = makeCronJob({ lastStatus: "sent" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();

    await Promise.resolve();
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
  });

  it("schedules a 10m retry for a guaranteed cron job left in error state", async () => {
    const job = makeCronJob({ lastStatus: "error" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();

    // No fire yet …
    expect(pi.sendUserMessage).not.toHaveBeenCalled();

    // … but after 10 minutes, the retry timer fires the job.
    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });

  it("DOES immediately fire a guaranteed cron job that's missed-by-schedule with lastStatus=success", async () => {
    // lastRun was a year ago → the cron schedule has fired many times since →
    // isMissed() is true. lastStatus=success means this is a genuine miss
    // (e.g. daemon was offline), not a retry — fire it immediately as before.
    const job = makeCronJob({
      lastRun: new Date(Date.now() - 365 * 24 * 60 * 60 * 1000).toISOString(),
      lastStatus: "success",
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    // Drain microtasks for the leader-election promise.
    await Promise.resolve();
    await Promise.resolve();
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });

  it("does not fire three error-state dedicated jobs in parallel on /new (regression)", async () => {
    // Reproduces the original report: three dedicated cron jobs all in lastStatus=error
    // launched as three parallel pi subprocesses → contention → 2/3 timed out.
    const jobs = [
      makeCronJob({ id: "j1", name: "Job 1", lastStatus: "error", dedicatedContext: true }),
      makeCronJob({ id: "j2", name: "Job 2", lastStatus: "error", dedicatedContext: true }),
      makeCronJob({ id: "j3", name: "Job 3", lastStatus: "error", dedicatedContext: true }),
    ];
    const storage = makeMockStorage(jobs);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    await Promise.resolve();
    await Promise.resolve();

    expect(pi.exec).not.toHaveBeenCalled();
  });
});

// ---- recurring dedicated job retry on failure ----

describe("recurring guaranteed dedicated jobs schedule a retry on failure", () => {
  it("fires retry 10 minutes after a failed cron-type dedicated run", async () => {
    const job: CronJob = {
      id: "cron-1",
      name: "Daily Check",
      schedule: "0 0 8 * * *",
      prompt: "check",
      enabled: true,
      type: "cron",
      runCount: 0,
      createdAt: new Date().toISOString(),
      guaranteed: true,
      dedicatedContext: true,
    };
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.exec.mockResolvedValue({ stdout: "", stderr: "Connection error.", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi);
    await (scheduler as any).executeDedicatedJob(job);

    expect(pi.exec).toHaveBeenCalledTimes(1);

    // Without the fix, recurring jobs only retry on next cron tick. With the fix,
    // a 10-minute retry timer fires the same job again.
    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.exec).toHaveBeenCalledTimes(2);
  });

  it("emits a distinct replay runId for the failed run vs. the successful retry (recurring-job regression)", async () => {
    // Mirrors the real incident: a recurring guaranteed job fails, auto-retries
    // ~10 minutes later, and succeeds. Both notifications must carry different
    // replay ids — sharing job.id would make /schedule-prompt replay resolve
    // the failure notification's link to the later, unrelated successful run.
    const job: CronJob = {
      id: "cron-1",
      name: "Daily Check",
      schedule: "0 0 8 * * *",
      prompt: "check",
      enabled: true,
      type: "cron",
      runCount: 0,
      createdAt: new Date().toISOString(),
      guaranteed: true,
      dedicatedContext: true,
    };
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.exec.mockResolvedValueOnce({ stdout: "", stderr: "Connection error.", code: 0, killed: false });
    pi.exec.mockResolvedValueOnce({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "done" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });

    const scheduler = makeScheduler(storage, pi);
    await (scheduler as any).executeDedicatedJob(job);
    await vi.advanceTimersByTimeAsync(RETRY_MS);

    const endCalls = pi.appendEntry.mock.calls
      .filter(([customType]: any[]) => customType === "scheduled_prompt_end")
      .map(([, data]: any[]) => data);
    expect(endCalls).toHaveLength(2);
    const [failedEnd, successEnd] = endCalls;
    expect(failedEnd.jobId).toBe("cron-1");
    expect(successEnd.jobId).toBe("cron-1");
    expect(failedEnd.runId).toBeTruthy();
    expect(successEnd.runId).toBeTruthy();
    expect(failedEnd.runId).not.toBe(successEnd.runId);
    // The failure notification's own replay link must point at its own runId.
    expect(failedEnd.text).toContain(`replay ${failedEnd.runId}`);
  });
});

describe("scheduled_prompt_end carries the run's final response", () => {
  it("exposes the closing assistant text as finalText, past a trailing tool result", async () => {
    const job = makeJob({
      id: "cron-final",
      standalone: true,
      name: "Daily Event Check",
      type: "cron",
      schedule: "0 30 7 * * *",
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.exec.mockResolvedValueOnce({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [
          { role: "assistant", content: [{ type: "text", text: "Today's events: ..." }], stopReason: "stop" },
          { role: "toolResult", toolName: "bash", content: [{ type: "text", text: "exit 0" }] },
        ],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });

    const scheduler = makeScheduler(storage, pi);
    await scheduler.runJobNow(job.id);
    await vi.advanceTimersByTimeAsync(0);

    const [, endData] = (pi.appendEntry.mock.calls as [string, any][])
      .find(([customType]) => customType === "scheduled_prompt_end")!;
    expect(endData.finalText).toBe("Today's events: ...");
    expect(endData.status).toBe("success");
  });

  it("leaves finalText unset when the run produced no assistant text", async () => {
    const job = makeJob({ id: "cron-empty", standalone: true, type: "cron", schedule: "0 30 7 * * *" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    pi.exec.mockResolvedValueOnce({ stdout: "", stderr: "boom", code: 1, killed: false });

    const scheduler = makeScheduler(storage, pi);
    await scheduler.runJobNow(job.id);
    await vi.advanceTimersByTimeAsync(0);

    const [, endData] = (pi.appendEntry.mock.calls as [string, any][])
      .find(([customType]) => customType === "scheduled_prompt_end")!;
    expect(endData.finalText).toBeUndefined();
    expect(endData.status).toBe("error");
  });
});

// ---- formatDedicatedRunOutput: session id capture (standalone/enter) ----

describe("formatDedicatedRunOutput: captures the session id from the header", () => {
  it("extracts id from the first {type:'session'} event", () => {
    const jsonl = [
      JSON.stringify({ type: "session", version: 3, id: "sess-abc123", timestamp: "2026-06-11T10:00:00.000Z", cwd: "/work" }),
      JSON.stringify({ type: "agent_end", messages: [{ role: "assistant", content: [{ type: "text", text: "done" }], stopReason: "stop" }] }),
    ].join("\n");
    const { sessionId } = formatDedicatedRunOutput(jsonl, "", 0, false, 1);
    expect(sessionId).toBe("sess-abc123");
  });

  it("returns null when no session header is present", () => {
    const jsonl = JSON.stringify({ type: "agent_end", messages: [] });
    const { sessionId } = formatDedicatedRunOutput(jsonl, "", 0, false, 1);
    expect(sessionId).toBeNull();
  });

  it("ignores a session event missing a string id", () => {
    const jsonl = JSON.stringify({ type: "session", timestamp: "t", cwd: "/work" });
    const { sessionId } = formatDedicatedRunOutput(jsonl, "", 0, false, 1);
    expect(sessionId).toBeNull();
  });

  it("derives structured blocks from the agent_end messages snapshot", () => {
    const jsonl = [
      JSON.stringify({ type: "session", id: "s1", timestamp: "t", cwd: "/w" }),
      JSON.stringify({
        type: "agent_end",
        messages: [
          {
            role: "assistant",
            content: [
              { type: "thinking", thinking: "planning" },
              { type: "text", text: "# Heading\n**bold**" },
              { type: "toolCall", id: "t1", name: "write", arguments: { path: "a.md" } },
            ],
          },
          { role: "toolResult", toolName: "write", content: [{ type: "text", text: "wrote 5 bytes" }], isError: false },
          { role: "assistant", content: [{ type: "text", text: "done" }] },
        ],
      }),
    ].join("\n");
    const { blocks } = formatDedicatedRunOutput(jsonl, "", 0, false, 1);
    expect(blocks.map((b) => b.kind)).toEqual(["thinking", "assistant", "toolCall", "toolResult", "assistant"]);
    // Markdown source is preserved verbatim in the block (rendered at review time).
    expect((blocks[1] as { text: string }).text).toContain("**bold**");
    expect(blocks.find((b) => b.kind === "toolCall")).toMatchObject({ name: "write" });
  });
});

// ---- formatDedicatedRunOutput: Bug 2 (always-have-something-to-show) ----

describe("formatDedicatedRunOutput: always emits diagnostic info (Bug 2)", () => {
  it("includes exit/killed/duration header even on fully-empty output", () => {
    const { output, hasAgentEnd } = formatDedicatedRunOutput("", "", 0, true, 300);
    expect(output).toContain("[exit=0 killed=true duration=300s]");
    expect(hasAgentEnd).toBe(false);
  });

  it("appends stderr when present", () => {
    const { output } = formatDedicatedRunOutput("", "boom", 1, false, 2);
    expect(output).toContain("[exit=1 killed=false duration=2s]");
    expect(output).toContain("[stderr]\nboom");
  });

  it("only appends a [truncated=true] header segment when truncated is passed", () => {
    const notTruncated = formatDedicatedRunOutput("", "", 0, true, 300);
    expect(notTruncated.output).toContain("[exit=0 killed=true duration=300s]");
    expect(notTruncated.output).not.toContain("truncated");

    const truncated = formatDedicatedRunOutput("", "", 0, true, 300, true);
    expect(truncated.output).toContain("[exit=0 killed=true duration=300s] [truncated=true]");
  });

  it("extracts a tail snippet from the pre-64KB-cap output", () => {
    const stdout = Array.from({ length: 20 }, (_, i) =>
      JSON.stringify({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: `chunk ${i}` }] } })
    ).join("\n");
    const { tailSnippet } = formatDedicatedRunOutput(stdout, "", 0, true, 300);
    expect(tailSnippet).toContain("chunk 19");
  });

  it("falls back to raw stdout when it is not JSONL (legacy / non-JSON output)", () => {
    const { output } = formatDedicatedRunOutput("All done.\n", "", 0, false, 5);
    expect(output).toContain("All done.");
  });

  it("parses JSONL agent_end and renders assistant text", () => {
    const jsonl = [
      JSON.stringify({ type: "agent_start" }),
      JSON.stringify({
        type: "agent_end",
        messages: [
          { role: "user", content: "ping" },
          { role: "assistant", content: [{ type: "text", text: "pong" }], stopReason: "stop" },
        ],
      }),
    ].join("\n");
    const { output, hasAgentEnd } = formatDedicatedRunOutput(jsonl, "", 0, false, 1);
    expect(hasAgentEnd).toBe(true);
    expect(output).toContain("pong");
  });

  it.each([
    ["error", true],
    ["stop", false],
  ])("reports whether the run ended in a model error (%s)", (stopReason, expected) => {
    const jsonl = JSON.stringify({ type: "agent_end", messages: [{ role: "assistant", content: [], stopReason }] });
    expect(formatDedicatedRunOutput(jsonl, "", 0, false, 1).modelFailed).toBe(expected);
  });

  it("names the reason when pi-resmgr did not get the model", () => {
    const { output } = formatDedicatedRunOutput("", "[pi-resmgr] Stopped: the model was still busy after 15m. L is taken by #7\n", 0, false, 900);
    expect(detectFailureHint(output)).toBe("the model was still busy after 15m. L is taken by #7");
  });

  it("renders thinking, tool calls, and tool results from agent_end", () => {
    const jsonl = JSON.stringify({
      type: "agent_end",
      messages: [
        { role: "user", content: "do work" },
        {
          role: "assistant",
          content: [
            { type: "thinking", thinking: "I'll list files first" },
            { type: "toolCall", id: "t1", name: "Bash", arguments: { command: "ls" } },
          ],
          stopReason: "toolUse",
        },
        {
          role: "toolResult",
          toolCallId: "t1",
          toolName: "Bash",
          content: [{ type: "text", text: "file1\nfile2" }],
          isError: false,
        },
        { role: "assistant", content: [{ type: "text", text: "Done." }], stopReason: "stop" },
      ],
    });
    const { output } = formatDedicatedRunOutput(jsonl, "", 0, false, 3);
    expect(output).toContain("[thinking]");
    expect(output).toContain("I'll list files first");
    expect(output).toContain("[tool: Bash]");
    expect(output).toContain("[result: Bash]");
    expect(output).toContain("file1");
    expect(output).toContain("Done.");
  });

  it("falls back to message_end events when stream was killed before agent_end", () => {
    const jsonl = [
      JSON.stringify({ type: "agent_start" }),
      JSON.stringify({
        type: "message_end",
        message: { role: "assistant", content: [{ type: "text", text: "partial" }], stopReason: "stop" },
      }),
      // No agent_end — simulating a process killed mid-stream.
    ].join("\n");
    const { output, hasAgentEnd } = formatDedicatedRunOutput(jsonl, "", 0, true, 300);
    expect(hasAgentEnd).toBe(false);
    expect(output).toContain("partial");
    expect(output).toContain("killed=true");
  });
});

// ---- timer stacking in scheduleRetryTimer (Bug 3 regression) ----
//
// Repro for the user's report: a guaranteed dedicated cron job that fails
// produced 3 back-to-back runs of the same prompt instead of clean 15-minute
// cycles. Cause: scheduleRetryTimer was called twice (once from start() for
// the error-state job, again from the cron callback's failure path) without
// clearing the previous timer. Both timers fire — each calls triggerRetry —
// and because the runningDedicatedJobs guard only blocks *concurrent* runs,
// the second timer's retry fires immediately after the first finishes.

describe("scheduleRetryTimer cancels its previous pending timer (Bug 3)", () => {
  it("calling scheduleRetryTimer twice for the same job results in only ONE retry, not two", async () => {
    const job: CronJob = {
      id: "j1",
      name: "Job",
      schedule: "0 0 8 * * *",
      prompt: "p",
      enabled: true,
      type: "cron",
      runCount: 0,
      createdAt: new Date().toISOString(),
      guaranteed: true,
      dedicatedContext: true,
      lastStatus: "error",
    };
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    // Subprocess returns success quickly so we can count exec invocations cleanly.
    pi.exec.mockResolvedValue({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [
          { role: "user", content: "p" },
          { role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" },
        ],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    const scheduler = makeScheduler(storage, pi);

    // First call: registers Timer A.
    (scheduler as any).scheduleRetryTimer(job.id);
    // Second call (e.g. from a different code path): without the fix, leaves Timer A
    // pending and adds Timer B → both fire in succession after 10 minutes.
    (scheduler as any).scheduleRetryTimer(job.id);

    await vi.advanceTimersByTimeAsync(RETRY_MS);
    // Drain microtasks/setTimeout(0)s so any second exec call would surface.
    await vi.advanceTimersByTimeAsync(0);

    // With the fix: exactly ONE exec call. Without the fix: TWO.
    expect(pi.exec).toHaveBeenCalledTimes(1);
  });

  it("does NOT produce duplicate runs when start() and a failed cron tick both schedule retries", async () => {
    // Real scenario the user observed: dedicated cron job in lastStatus=error.
    // start() schedules a retry timer. Some path (e.g. the cron callback firing,
    // or another code path) also schedules a retry. Both timers must collapse.
    const job: CronJob = {
      id: "j1",
      name: "Daily Routine",
      schedule: "0 0 8 * * *",
      prompt: "go",
      enabled: true,
      type: "cron",
      runCount: 0,
      createdAt: new Date().toISOString(),
      guaranteed: true,
      dedicatedContext: true,
      lastStatus: "error",
    };
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    let execCount = 0;
    pi.exec.mockImplementation(async () => {
      execCount++;
      return {
        stdout: "",
        stderr: "transient",
        code: 0,
        killed: false,
      };
    });
    const scheduler = makeScheduler(storage, pi);

    // start() registers Timer A for the error-state job.
    scheduler.start();

    // Simulate a parallel code path also scheduling a retry (e.g. cron tick fires,
    // executeDedicatedJob runs, fails, and on the recurring-error branch schedules
    // another retry). We just trigger the second scheduleRetryTimer directly.
    (scheduler as any).scheduleRetryTimer(job.id);

    await vi.advanceTimersByTimeAsync(RETRY_MS);
    await vi.advanceTimersByTimeAsync(0);

    // Only one retry-driven exec, not two.
    expect(execCount).toBe(1);
  });
});

// ---- formatDedicatedRunOutput: dedup of streaming events (Bug 4) ----
//
// Repro for the 197 MB schedule-prompts.json: when pi --mode json is killed
// before agent_end (e.g. 5-min timeout), every streaming `message_update`
// event carried a snapshot of the same logical assistant message with
// growing thinking content. The fallback path naively pushed each snapshot,
// so 5000 thinking deltas → 5000 `[thinking]` blocks → 27 MB output.

describe("formatDedicatedRunOutput dedups streaming message_update events (Bug 4)", () => {
  it("renders one [thinking] block, not N, when the same message streams via N message_update events", () => {
    // Simulate streaming: one message_start, 100 message_update events (each carrying
    // the same logical message with growing thinking content), no message_end (process killed).
    const events: string[] = [];
    events.push(JSON.stringify({ type: "agent_start" }));
    events.push(JSON.stringify({
      type: "message_start",
      message: { role: "assistant", content: [] },
    }));
    for (let i = 1; i <= 100; i++) {
      events.push(JSON.stringify({
        type: "message_update",
        message: {
          role: "assistant",
          content: [{ type: "thinking", thinking: "thought ".repeat(i) }],
        },
        assistantMessageEvent: { type: "thinking_delta" },
      }));
    }
    // No message_end, no agent_end — process was killed.
    const stdout = events.join("\n");

    const { output, hasAgentEnd } = formatDedicatedRunOutput(stdout, "", 143, true, 300);

    expect(hasAgentEnd).toBe(false);
    // Without the fix: 100 [thinking] headers. With the fix: exactly one.
    const thinkingHeaders = (output.match(/\[thinking\]/g) ?? []).length;
    expect(thinkingHeaders).toBe(1);
    // The final state of the thinking text should be present.
    expect(output).toContain("thought ".repeat(100).trim());
  });

  it("caps total output size to prevent storage bloat", () => {
    // Synthesize a single message with 2 MB of thinking content. Even after
    // dedup, this is too big to store; the cap must kick in.
    const huge = "x".repeat(2_000_000);
    const stdout = JSON.stringify({
      type: "agent_end",
      messages: [
        {
          role: "assistant",
          content: [{ type: "thinking", thinking: huge }],
          stopReason: "stop",
        },
      ],
    });
    const { output } = formatDedicatedRunOutput(stdout, "", 0, false, 5);
    // 256 KB cap + truncation marker.
    expect(output.length).toBeLessThan(256 * 1024 + 500);
    expect(output).toContain("[output truncated;");
  });

  it("keeps the end of an over-long run, not just the beginning", () => {
    // The conclusion is what a standalone report exists to deliver, so an
    // overflowing run must not lose its tail.
    const filler = "middle padding. ".repeat(40_000); // ~640 KB, well over the cap
    const stdout = JSON.stringify({
      type: "agent_end",
      messages: [
        {
          role: "assistant",
          content: [
            { type: "text", text: "OPENING-MARKER" },
            { type: "thinking", thinking: filler },
            { type: "text", text: "FINAL-RESULT-MARKER" },
          ],
          stopReason: "stop",
        },
      ],
    });
    const { output, blocks } = formatDedicatedRunOutput(stdout, "", 0, false, 5);

    // Flat string: diagnostic header, opening, and conclusion all survive.
    expect(output).toContain("[exit=0");
    expect(output).toContain("OPENING-MARKER");
    expect(output).toContain("FINAL-RESULT-MARKER");
    expect(output).toContain("bytes omitted from the middle");

    // Structured blocks: the final assistant block survives intact.
    const last = blocks[blocks.length - 1];
    expect(last.kind).toBe("assistant");
    expect((last as { text: string }).text).toBe("FINAL-RESULT-MARKER");
    expect(blocks.some((b) => b.kind === "assistant" && b.text === "OPENING-MARKER")).toBe(true);
  });

  it("preserves separate logical messages across multiple message_start events", () => {
    // Two distinct assistant turns — both should be rendered.
    const stdout = [
      JSON.stringify({ type: "agent_start" }),
      JSON.stringify({
        type: "message_start",
        message: { role: "assistant", content: [] },
      }),
      JSON.stringify({
        type: "message_end",
        message: {
          role: "assistant",
          content: [{ type: "text", text: "first turn" }],
          stopReason: "stop",
        },
      }),
      JSON.stringify({
        type: "message_start",
        message: { role: "assistant", content: [] },
      }),
      JSON.stringify({
        type: "message_update",
        message: {
          role: "assistant",
          content: [{ type: "text", text: "second turn (partial)" }],
        },
      }),
      // No message_end for the second one — process killed.
    ].join("\n");

    const { output } = formatDedicatedRunOutput(stdout, "", 143, true, 300);
    expect(output).toContain("first turn");
    expect(output).toContain("second turn (partial)");
  });
});

// ---- formatDedicatedRunOutput: delta-only message_update (current pi wire format) ----
//
// pi's JSON protocol sends `message_update` as `{ type, usage, assistantMessageEvent }`:
// the cumulative `message` snapshot the fallback above was written against is gone, so a
// run killed before message_end has to be rebuilt from message_start plus the deltas.

describe("formatDedicatedRunOutput rebuilds a killed run from streaming deltas", () => {
  const update = (assistantMessageEvent: Record<string, unknown>) =>
    JSON.stringify({ type: "message_update", usage: {}, assistantMessageEvent });
  const assistantStart = JSON.stringify({ type: "message_start", message: { role: "assistant", content: [] } });

  it("keeps the thinking and text streamed before the kill", () => {
    const stdout = [
      JSON.stringify({ type: "agent_start" }),
      assistantStart,
      update({ type: "start" }),
      update({ type: "thinking_start", contentIndex: 0 }),
      ...Array.from({ length: 50 }, () => update({ type: "thinking_delta", contentIndex: 0, delta: "thought " })),
      update({ type: "thinking_end", contentIndex: 0, content: "thought ".repeat(50) }),
      update({ type: "text_start", contentIndex: 1 }),
      update({ type: "text_delta", contentIndex: 1, delta: "The answer " }),
      update({ type: "text_delta", contentIndex: 1, delta: "is forty" }),
      // Killed here: no text_end, message_end, or agent_end.
    ].join("\n");

    const { output, blocks, hasAgentEnd } = formatDedicatedRunOutput(stdout, "", 143, true, 300);

    expect(hasAgentEnd).toBe(false);
    expect((output.match(/\[thinking\]/g) ?? []).length).toBe(1);
    expect(output).toContain("thought ".repeat(50).trim());
    expect(blocks[blocks.length - 1]).toEqual({ kind: "assistant", text: "The answer is forty" });
  });

  it("shows a tool call's partial arguments, then the finished call once toolcall_end arrives", () => {
    const partial = [
      assistantStart,
      update({ type: "toolcall_start", contentIndex: 0, id: "call_1", toolName: "bash" }),
      update({ type: "toolcall_delta", contentIndex: 0, delta: '{"command":' }),
      update({ type: "toolcall_delta", contentIndex: 0, delta: '"ls -la' }),
    ];
    const cut = formatDedicatedRunOutput(partial.join("\n"), "", 143, true, 300);
    expect(cut.blocks).toEqual([{ kind: "toolCall", name: "bash", args: JSON.stringify('{"command":"ls -la') }]);

    const finished = [
      ...partial,
      update({ type: "toolcall_delta", contentIndex: 0, delta: '"}' }),
      update({
        type: "toolcall_end",
        contentIndex: 0,
        toolCall: { type: "toolCall", id: "call_1", name: "bash", arguments: { command: "ls -la" } },
      }),
    ];
    const done = formatDedicatedRunOutput(finished.join("\n"), "", 143, true, 300);
    expect(done.blocks).toEqual([{ kind: "toolCall", name: "bash", args: '{"command":"ls -la"}' }]);
  });

  it("renders each completed turn once and the interrupted turn's partial text", () => {
    const toolCall = { type: "toolCall", id: "call_1", name: "read", arguments: { path: "a.txt" } };
    const firstAssistant = { role: "assistant", content: [{ type: "text", text: "Reading it." }, toolCall], stopReason: "toolUse" };
    const toolResult = { role: "toolResult", toolCallId: "call_1", toolName: "read", content: [{ type: "text", text: "file body" }], isError: false };
    const user = { role: "user", content: [{ type: "text", text: "summarize a.txt" }] };
    const stdout = [
      JSON.stringify({ type: "session", id: "s1" }),
      JSON.stringify({ type: "agent_start" }),
      JSON.stringify({ type: "turn_start" }),
      JSON.stringify({ type: "message_start", message: user }),
      JSON.stringify({ type: "message_end", message: user }),
      assistantStart,
      update({ type: "text_start", contentIndex: 0 }),
      update({ type: "text_delta", contentIndex: 0, delta: "Reading it." }),
      update({ type: "text_end", contentIndex: 0, content: "Reading it." }),
      JSON.stringify({ type: "message_end", message: firstAssistant }),
      JSON.stringify({ type: "message_start", message: toolResult }),
      JSON.stringify({ type: "message_end", message: toolResult }),
      JSON.stringify({ type: "turn_end", message: firstAssistant, toolResults: [toolResult] }),
      JSON.stringify({ type: "turn_start" }),
      assistantStart,
      update({ type: "text_start", contentIndex: 0 }),
      update({ type: "text_delta", contentIndex: 0, delta: "The file says" }),
      // Killed mid-sentence.
    ].join("\n");

    const { blocks } = formatDedicatedRunOutput(stdout, "", 143, true, 300);

    expect(blocks).toEqual([
      { kind: "user", text: "summarize a.txt" },
      { kind: "assistant", text: "Reading it." },
      { kind: "toolCall", name: "read", args: '{"path":"a.txt"}' },
      { kind: "toolResult", name: "read", isError: false, text: "file body" },
      { kind: "assistant", text: "The file says" },
    ]);
  });

  it("still falls back to turn_end when the turn's message_end events are missing", () => {
    const assistant = { role: "assistant", content: [{ type: "text", text: "from turn_end" }], stopReason: "toolUse" };
    const toolResult = { role: "toolResult", toolName: "ls", content: [{ type: "text", text: "a b" }], isError: false };
    const stdout = [
      JSON.stringify({ type: "turn_start" }),
      JSON.stringify({ type: "turn_end", message: assistant, toolResults: [toolResult] }),
    ].join("\n");

    const { blocks } = formatDedicatedRunOutput(stdout, "", 143, true, 300);

    expect(blocks).toEqual([
      { kind: "assistant", text: "from turn_end" },
      { kind: "toolResult", name: "ls", isError: false, text: "a b" },
    ]);
  });

  it("does not mutate the parsed message_start message while applying deltas", () => {
    const stdout = [assistantStart, update({ type: "text_delta", contentIndex: 0, delta: "hi" })];
    const startEvent = JSON.parse(stdout[0]) as { message: { content: unknown[] } };
    const open = applyAssistantMessageEvent(
      { ...startEvent.message, content: [...startEvent.message.content] },
      { type: "text_delta", contentIndex: 0, delta: "hi" },
      new Map()
    );
    expect(open["content"]).toEqual([{ type: "text", text: "hi" }]);
    expect(startEvent.message.content).toEqual([]);
  });

  it("fills a skipped content index instead of leaving a hole the renderer would trip on", () => {
    const stdout = [assistantStart, update({ type: "text_delta", contentIndex: 2, delta: "late block" })].join("\n");
    const { blocks } = formatDedicatedRunOutput(stdout, "", 143, true, 300);
    expect(blocks).toEqual([{ kind: "assistant", text: "late block" }]);
  });
});

// ---- detectFailureHint: surface known causes to the user ----

describe("detectFailureHint", () => {
  it("returns null for output with no recognizable failure", () => {
    expect(detectFailureHint("[exit=0 killed=false duration=2s]\n\n[assistant]\nDone.")).toBeNull();
  });

  it("flags a pi-guardrails 'no UI to confirm' block with the offending path", () => {
    const out = "[exit=0]\n[result: bash (error)]\nAccess to /tmp/pi-bash-abc.log is blocked (outside working directory, no UI to confirm).";
    const hint = detectFailureHint(out);
    expect(hint).not.toBeNull();
    expect(hint).toContain("/tmp/pi-bash-abc.log");
    expect(hint).toContain("pathAccess.allowedPaths");
    expect(hint).toContain("guardrails.json");
  });

  it("flags a generic pi-guardrails block (mode=block, not just ask)", () => {
    const out = "Access to /etc/passwd is blocked (outside working directory).";
    const hint = detectFailureHint(out);
    expect(hint).toContain("/etc/passwd");
    expect(hint).toContain("pathAccess");
  });

  it("flags a read-only filesystem error", () => {
    const out = "[result: bash (error)]\ntouch: cannot touch '/home/x/foo': Read-only file system";
    expect(detectFailureHint(out)).toMatch(/Read-only file system/);
  });

  it("flags model/network errors as transient", () => {
    expect(detectFailureHint("Connection error.")).toMatch(/transient|retry/);
    expect(detectFailureHint("ETIMEDOUT 10.0.0.1")).toMatch(/transient|retry/);
  });

  it("flags subprocess timeout when killed=true and duration is at the real timeout threshold", () => {
    const out = "[exit=0 killed=true duration=7205s]\n\n[user]\nlong prompt";
    expect(detectFailureHint(out)).toMatch(/hit the 120-minute timeout/);
  });

  it("does NOT blame the 120-minute timeout when killed=true but duration is far short of it", () => {
    const out = "[exit=0 killed=true duration=1200s]\n\n[user]\nshort prompt";
    const hint = detectFailureHint(out);
    expect(hint).toMatch(/well short of the 120-minute timeout/);
    expect(hint).not.toMatch(/hit the 120-minute timeout/);
  });

  it("blames the output cap, not the timeout, when truncated=true", () => {
    const out = "[exit=0 killed=true duration=390s] [truncated=true]\n\n[user]\nlooping prompt";
    const hint = detectFailureHint(out);
    expect(hint).toMatch(/256MB output cap/);
    expect(hint).not.toMatch(/-minute timeout/);
  });

  it("appends a tail snippet (capped at 3 lines / 500 bytes) to killed=true hints", () => {
    const lines = Array.from({ length: 20 }, (_, i) => `line ${i}`).join("\n");
    const out = `[exit=0 killed=true duration=1200s]\n\n${lines}`;
    const hint = detectFailureHint(out);
    expect(hint).toContain("Last output before kill:");
    expect(hint).toContain("line 19");
    expect(hint).not.toContain("line 16"); // only the last 3 lines (17,18,19) are kept
  });

  it("prefers the more specific guardrails hint over the generic timeout hint", () => {
    // A run that's both killed and contains a guardrails block — guardrails is the
    // actionable cause; the timeout is the symptom. The first match wins.
    const out = "[exit=0 killed=true duration=1200s]\n\n[result: write (error)]\nAccess to /tmp/foo is blocked (outside working directory, no UI to confirm).";
    const hint = detectFailureHint(out);
    expect(hint).toContain("guardrails");
    expect(hint).not.toMatch(/-minute timeout/);
  });
});

// ---- renderMessages: shared formatter for non-dedicated jobs ----

describe("renderMessages includes thinking + tool calls + tool results", () => {
  it("includes assistant text, thinking, tool calls, and tool results", () => {
    const messages = [
      {
        role: "assistant",
        content: [
          { type: "thinking", thinking: "thought" },
          { type: "text", text: "intro" },
          { type: "toolCall", id: "t1", name: "Read", arguments: { path: "/x" } },
        ],
      },
      {
        role: "toolResult",
        toolCallId: "t1",
        toolName: "Read",
        content: [{ type: "text", text: "data" }],
        isError: false,
      },
      { role: "assistant", content: [{ type: "text", text: "final" }] },
    ];
    const out = renderMessages(messages);
    expect(out).toContain("[thinking]");
    expect(out).toContain("thought");
    expect(out).toContain("intro");
    expect(out).toContain("[tool: Read]");
    expect(out).toContain("[result: Read]");
    expect(out).toContain("data");
    expect(out).toContain("final");
  });

  it("marks tool results as error when isError is true", () => {
    const messages = [
      {
        role: "toolResult",
        toolCallId: "t1",
        toolName: "Bash",
        content: [{ type: "text", text: "command failed" }],
        isError: true,
      },
    ];
    const out = renderMessages(messages);
    expect(out).toContain("[result: Bash (error)]");
  });
});

describe("finalAssistantText", () => {
  it("returns the last assistant block, not the last block", () => {
    expect(
      finalAssistantText([
        { kind: "assistant", text: "first pass" },
        { kind: "assistant", text: "Here is your report." },
        { kind: "toolResult", name: "bash", isError: false, text: "exit 0" },
      ])
    ).toBe("Here is your report.");
  });

  it("skips trailing thinking and whitespace-only assistant blocks", () => {
    expect(
      finalAssistantText([
        { kind: "assistant", text: "The answer." },
        { kind: "assistant", text: "   \n  " },
        { kind: "thinking", text: "should I say more?" },
      ])
    ).toBe("The answer.");
  });

  it("returns null when the run produced no assistant text", () => {
    expect(finalAssistantText([{ kind: "toolCall", name: "bash", args: "{}" }])).toBeNull();
    expect(finalAssistantText([])).toBeNull();
    expect(finalAssistantText(undefined)).toBeNull();
  });
});

describe("messagesToBlocks / renderBlocksToText", () => {
  const messages = [
    {
      role: "assistant",
      content: [
        { type: "thinking", thinking: "thought" },
        { type: "text", text: "intro **bold**" },
        { type: "toolCall", id: "t1", name: "Read", arguments: { path: "/x" } },
      ],
    },
    {
      role: "toolResult",
      toolCallId: "t1",
      toolName: "Read",
      content: [{ type: "text", text: "data" }],
      isError: false,
    },
    { role: "assistant", content: [{ type: "text", text: "final" }] },
  ];

  it("produces one block per logical piece, tagged by kind", () => {
    const blocks = messagesToBlocks(messages);
    expect(blocks.map((b) => b.kind)).toEqual([
      "thinking",
      "assistant",
      "toolCall",
      "toolResult",
      "assistant",
    ]);
    const toolCall = blocks.find((b) => b.kind === "toolCall");
    expect(toolCall).toMatchObject({ name: "Read" });
    expect((toolCall as { args: string }).args).toContain("/x");
    const result = blocks.find((b) => b.kind === "toolResult");
    expect(result).toMatchObject({ name: "Read", isError: false, text: "data" });
  });

  it("round-trips to the exact legacy renderMessages string", () => {
    expect(renderBlocksToText(messagesToBlocks(messages))).toBe(renderMessages(messages));
  });

  it("capBlocks keeps head and tail and elides the middle", () => {
    const big = [
      { kind: "assistant" as const, text: "a".repeat(100) },
      { kind: "assistant" as const, text: "b".repeat(100) },
      { kind: "assistant" as const, text: "c".repeat(100) },
      { kind: "assistant" as const, text: "d".repeat(100) },
    ];
    // Total 400 > budget 300. Tail budget = 180 → only d fits; the remaining
    // 200 goes to the head → a and b. c is the elided middle.
    const capped = capBlocks(big, 300);
    expect(capped).toHaveLength(4);
    expect((capped[0] as { text: string }).text).toBe("a".repeat(100));
    expect((capped[1] as { text: string }).text).toBe("b".repeat(100));
    expect((capped[2] as { text: string }).text).toBe("[output truncated: 1 block omitted from the middle]");
    expect((capped[3] as { text: string }).text).toBe("d".repeat(100));
  });

  it("capBlocks preserves the tail of a final block larger than the whole budget", () => {
    const big = [
      { kind: "assistant" as const, text: "a".repeat(100) },
      { kind: "assistant" as const, text: "b".repeat(100) },
      { kind: "assistant" as const, text: `${"c".repeat(100)}THE-END` },
    ];
    // No whole block fits the 60%-of-150 = 90 byte tail budget, so the last
    // block is clamped to its own tail rather than dropped.
    const capped = capBlocks(big, 150);
    const last = capped[capped.length - 1] as { text: string };
    expect(last.text.startsWith("…")).toBe(true);
    expect(last.text.endsWith("THE-END")).toBe(true);
    expect(last.text.length).toBeLessThanOrEqual(91);
  });

  it("capBlocks does not split a surrogate pair when clamping a block tail", () => {
    const emoji = "🎉";
    const big = [{ kind: "assistant" as const, text: emoji.repeat(200) }];
    // Odd budget forces a cut that could land inside a surrogate pair.
    const capped = capBlocks(big, 101);
    const text = (capped[capped.length - 1] as { text: string }).text;
    expect(text).not.toContain("\uFFFD");
    expect(text.slice(1)).toBe(emoji.repeat(text.slice(1).length / 2));
  });

  it("capBlocks keeps everything when under budget", () => {
    const blocks = messagesToBlocks(messages);
    expect(capBlocks(blocks, 64 * 1024)).toEqual(blocks);
  });
});

// ============================================================================
// Dedicated-context preservation across session replacement
// ----------------------------------------------------------------------------
// The user-visible bug: a long-running `dedicatedContext` subprocess was killed
// by `/new`/`/fork`/`/resume`/`/reload` because session_shutdown invokes
// scheduler.stop(), which aborts every dedicated-job AbortController. The fix
// teaches stop() to differentiate "quit" (host exiting — kill children, fine)
// from session-replace reasons (host keeps running — leave subprocesses alive
// so their work isn't thrown away). In-flight tracking is lifted to module
// scope so a freshly-constructed scheduler in the new session can still see
// what's running and avoid double-firing.
// ============================================================================

describe("stop({ reason }) preserves dedicated subprocesses across session replacement", () => {
  // Helper: kick off a dedicated job whose pi.exec hangs, capturing the abort
  // signal so the test can assert whether stop() aborted the subprocess.
  async function startHangingDedicatedJob(
    storage: ReturnType<typeof makeMockStorage>,
    pi: ReturnType<typeof makeMockPi>,
    scheduler: CronScheduler,
    jobId: string
  ): Promise<{ signal: AbortSignal | undefined; resolveExec: (value: any) => void }> {
    let resolveExec!: (value: any) => void;
    let signal: AbortSignal | undefined;
    (pi.exec as any).mockImplementationOnce((_cmd: unknown, _args: unknown, opts: any) => {
      signal = opts?.signal;
      return new Promise((r) => { resolveExec = r; });
    });
    void scheduler.runJobNow(jobId);
    // Give executeDedicatedJob a chance to register and call pi.exec.
    for (let i = 0; i < 10; i++) await Promise.resolve();
    return { signal, resolveExec };
  }

  const REPLACE_REASONS: ReadonlyArray<"new" | "fork" | "resume" | "reload"> = [
    "new",
    "fork",
    "resume",
    "reload",
  ];

  it.each(REPLACE_REASONS)(
    "stop({ reason: %s }) does NOT abort in-flight dedicated subprocesses",
    async (reason) => {
      const job = makeJob({ id: "ded", dedicatedContext: true });
      const storage = makeMockStorage([job]);
      const pi = makeMockPi();
      const scheduler = makeScheduler(storage, pi);

      const { signal, resolveExec } = await startHangingDedicatedJob(storage, pi, scheduler, job.id);
      expect(signal?.aborted).toBe(false);

      (scheduler as any).stop({ reason });

      expect(signal?.aborted).toBe(false);

      // Cleanup: resolve so the pending pi.exec doesn't leak.
      resolveExec({
        stdout: JSON.stringify({
          type: "agent_end",
          messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }],
        }),
        stderr: "",
        code: 0,
        killed: false,
      });
      for (let i = 0; i < 30; i++) await Promise.resolve();
      await vi.advanceTimersByTimeAsync(0);
    }
  );

  it("stop({ reason: 'quit' }) DOES abort in-flight dedicated subprocesses", async () => {
    const job = makeJob({ id: "ded", dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    const { signal, resolveExec } = await startHangingDedicatedJob(storage, pi, scheduler, job.id);
    expect(signal?.aborted).toBe(false);

    (scheduler as any).stop({ reason: "quit" });

    expect(signal?.aborted).toBe(true);

    // Cleanup: resolve with a killed payload so the pending exec settles.
    resolveExec({ stdout: "", stderr: "", code: 0, killed: true });
    for (let i = 0; i < 30; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);
  });

  it("default stop() (no args) behaves like { reason: 'quit' } (backwards compat)", async () => {
    const job = makeJob({ id: "ded", dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    const { signal, resolveExec } = await startHangingDedicatedJob(storage, pi, scheduler, job.id);
    scheduler.stop();
    expect(signal?.aborted).toBe(true);

    resolveExec({ stdout: "", stderr: "", code: 0, killed: true });
    for (let i = 0; i < 30; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);
  });

  it("after stop({ reason: 'new' }), the in-flight subprocess's completion still writes a run record and does NOT call notify", async () => {
    const job = makeJob({ id: "ded", dedicatedContext: true, prompt: "hello" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    const { resolveExec } = await startHangingDedicatedJob(storage, pi, scheduler, job.id);

    // Snapshot how many notifications happened during the begin notify.
    const sendCallsBeforeStop = pi.appendEntry.mock.calls.length;

    (scheduler as any).stop({ reason: "new" });

    // Resolve the subprocess with a successful payload.
    resolveExec({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [
          { role: "assistant", content: [{ type: "text", text: "done" }], stopReason: "stop" },
        ],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    for (let i = 0; i < 50; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);

    // Run record is written despite scheduler being stopped.
    expect(storage.addRunRecord).toHaveBeenCalledTimes(1);
    const record = storage.addRunRecord.mock.calls[0][0];
    expect(record.jobId).toBe(job.id);
    expect(record.status).toBe("success");
    expect(record.output).toContain("done");

    // notify("scheduled_prompt_end") is suppressed: no NEW notification after stop.
    expect(pi.appendEntry.mock.calls.length).toBe(sendCallsBeforeStop);
  });

  // Regression (2026-09-07): the morning report ran to completion on an instance
  // that a session swap had retired mid-run, wrote its run record, raised the
  // "reports available" indicator — and posted nothing, because notifyJobStatus
  // dropped the end notification outright. The Signal group is a separate, live
  // RPC context; it should get the report regardless of pi session churn.
  it("a retired instance delivers a context-targeted end notification through the LIVE scheduler", async () => {
    const job = makeJob({ id: "ded", standalone: true, targetContext: "+alice" });
    const storage = makeMockStorage([job]);
    const piA = { ...makeMockPi(), sendMessageToContext: vi.fn() };
    const piB = { ...makeMockPi(), sendMessageToContext: vi.fn() };
    const schedulerA = makeScheduler(storage, piA as any);

    const { resolveExec } = await startHangingDedicatedJob(storage, piA as any, schedulerA, job.id);
    (schedulerA as any).stop({ reason: "new" });

    const schedulerB = makeScheduler(storage, piB as any);
    schedulerB.start();
    for (let i = 0; i < 10; i++) await Promise.resolve();

    resolveExec({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "Morning report" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    for (let i = 0; i < 50; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);

    // A sent the begin while it was still live, but nothing after being retired:
    // the end notification must not go through its invalidated pi.
    expect(
      piA.sendMessageToContext.mock.calls.map(([, msg]: any[]) => msg?.customType)
    ).toEqual(["scheduled_prompt_begin"]);
    const endCall = piB.sendMessageToContext.mock.calls
      .find(([, msg]: any[]) => msg?.customType === "scheduled_prompt_end");
    expect(endCall).toBeDefined();
    expect(endCall![0]).toBe("+alice");
    expect(endCall![1].details.finalText).toBe("Morning report");

    (schedulerB as any).stop({ reason: "quit" });
  });

  it("a retired instance still drops a bound-session notification even when a live scheduler exists", async () => {
    // No targetContext: this is a status line about the prior session's run,
    // which the new session has no use for. Unchanged behaviour.
    const job = makeJob({ id: "ded", dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const piA = makeMockPi();
    const piB = makeMockPi();
    const schedulerA = makeScheduler(storage, piA);

    const { resolveExec } = await startHangingDedicatedJob(storage, piA, schedulerA, job.id);
    const beforeStop = piA.appendEntry.mock.calls.length;
    (schedulerA as any).stop({ reason: "new" });

    const schedulerB = makeScheduler(storage, piB);
    schedulerB.start();
    for (let i = 0; i < 10; i++) await Promise.resolve();
    const bBeforeResolve = piB.appendEntry.mock.calls.length;

    resolveExec({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "done" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    for (let i = 0; i < 50; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);

    expect(piA.appendEntry.mock.calls.length).toBe(beforeStop);
    expect(piB.appendEntry.mock.calls.length).toBe(bBeforeResolve);

    (schedulerB as any).stop({ reason: "quit" });
  });

  // stop() clears the timer map, so the retired instance saw no cron timer and
  // wrote nextRun: undefined over the job's real schedule as its parting act.
  it("a run finishing on a retired instance does not wipe the job's nextRun", async () => {
    const job = makeJob({
      id: "ded",
      standalone: true,
      targetContext: "+alice",
      type: "cron",
      schedule: "0 0 7 * * *",
    });
    const storage = makeMockStorage([job]);
    const piA = { ...makeMockPi(), sendMessageToContext: vi.fn() };
    const piB = { ...makeMockPi(), sendMessageToContext: vi.fn() };
    const schedulerA = makeScheduler(storage, piA as any);

    const { resolveExec } = await startHangingDedicatedJob(storage, piA as any, schedulerA, job.id);
    (schedulerA as any).stop({ reason: "new" });

    const schedulerB = makeScheduler(storage, piB as any);
    schedulerB.start();
    for (let i = 0; i < 10; i++) await Promise.resolve();

    resolveExec({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    for (let i = 0; i < 50; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);

    const completion = storage.updateJob.mock.calls
      .map(([, patch]: any[]) => patch)
      .filter((patch: any) => patch && "lastRun" in patch)
      .pop();
    expect(completion).toBeDefined();
    expect(completion.nextRun).toBeTruthy();

    (schedulerB as any).stop({ reason: "quit" });
  });

  it("a fresh scheduler started against the same storage does NOT double-fire a job already in-flight from the prior instance", async () => {
    // Setup a guaranteed once-job that's past-due. Scheduler A fires it; the
    // subprocess hangs; A is stopped with reason "new" (no abort). Scheduler B
    // (simulating the post-/new session) is created against the same storage
    // and started — without the cross-instance dedup it would happily start a
    // second pi.exec because storage shows the job with lastStatus="running"
    // and isMissed=true.
    const job = makeJob({
      id: "j",
      dedicatedContext: true,
      guaranteed: true,
      schedule: new Date(Date.now() - 60_000).toISOString(),
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const schedulerA = makeScheduler(storage, pi);

    const { signal, resolveExec } = await startHangingDedicatedJob(storage, pi, schedulerA, job.id);
    expect(pi.exec).toHaveBeenCalledTimes(1);
    expect(signal?.aborted).toBe(false);

    (schedulerA as any).stop({ reason: "new" });
    expect(signal?.aborted).toBe(false);

    const schedulerB = makeScheduler(storage, pi);
    schedulerB.start();
    // Drain any synchronous fire path in start().
    for (let i = 0; i < 10; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);

    // No second subprocess started by B.
    expect(pi.exec).toHaveBeenCalledTimes(1);
    expect(signal?.aborted).toBe(false);

    // Resolve A's run; the run record should land exactly once.
    resolveExec({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [
          { role: "assistant", content: [{ type: "text", text: "done" }], stopReason: "stop" },
        ],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    for (let i = 0; i < 50; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);

    expect(storage.addRunRecord).toHaveBeenCalledTimes(1);

    // Cleanup: stop B with quit so any timers it scheduled are torn down.
    (schedulerB as any).stop({ reason: "quit" });
  });

  it("runJobNow on a fresh scheduler returns 'queued' for a job that's still in-flight from the prior instance", async () => {
    const job = makeJob({ id: "j", dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const schedulerA = makeScheduler(storage, pi);

    const { signal, resolveExec } = await startHangingDedicatedJob(storage, pi, schedulerA, job.id);
    expect(pi.exec).toHaveBeenCalledTimes(1);

    (schedulerA as any).stop({ reason: "new" });

    const schedulerB = makeScheduler(storage, pi);
    schedulerB.start();
    for (let i = 0; i < 10; i++) await Promise.resolve();

    const disposition = await schedulerB.runJobNow(job.id);
    expect(disposition).toBe("queued");
    expect(pi.exec).toHaveBeenCalledTimes(1);
    expect(signal?.aborted).toBe(false);

    // When A's run resolves, the queued retry should fire as a SECOND subprocess.
    resolveExec({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [
          { role: "assistant", content: [{ type: "text", text: "done" }], stopReason: "stop" },
        ],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    for (let i = 0; i < 50; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);

    expect(pi.exec).toHaveBeenCalledTimes(2);

    (schedulerB as any).stop({ reason: "quit" });
  });

  it("getDedicatedActivity exposes in-flight job metadata for /schedule-prompt ps", async () => {
    const job = makeJob({ id: "ded-act", name: "Activity Test", dedicatedContext: true, prompt: "do work" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    expect(getDedicatedActivity().inFlight).toHaveLength(0);

    const { resolveExec } = await startHangingDedicatedJob(storage, pi, scheduler, job.id);

    const activity = getDedicatedActivity();
    expect(activity.inFlight).toHaveLength(1);
    expect(activity.inFlight[0]).toMatchObject({
      jobId: "ded-act",
      jobName: "Activity Test",
      prompt: "do work",
    });
    expect(typeof activity.inFlight[0].startTime).toBe("string");

    // Queue a retry; ps should show it.
    await scheduler.runJobNow(job.id);
    expect(getDedicatedActivity().queuedRetries).toContain("ded-act");

    // Cleanup.
    resolveExec({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    for (let i = 0; i < 50; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);
    (scheduler as any).stop({ reason: "quit" });
    expect(getDedicatedActivity().inFlight).toHaveLength(0);
    expect(getDedicatedActivity().queuedRetries).toHaveLength(0);
  });

  it("stop({ reason: 'new' }) preserves a pending dedicated retry so it fires on the LIVE scheduler", async () => {
    // User scenario: dedicated job A is running. User does /schedule-prompt retry A
    // (queues a follow-up). User then types /new. The retry intent must survive —
    // but it must NOT be re-dispatched by the retired instance, whose `pi` pi-mono
    // has invalidated. It is parked for whoever is live.
    const job = makeJob({ id: "j", dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const piA = makeMockPi();
    const schedulerA = makeScheduler(storage, piA);

    const { resolveExec } = await startHangingDedicatedJob(storage, piA, schedulerA, job.id);

    // Queue a retry while in-flight.
    const queuedDisposition = await schedulerA.runJobNow(job.id);
    expect(queuedDisposition).toBe("queued");
    expect(piA.exec).toHaveBeenCalledTimes(1);

    (schedulerA as any).stop({ reason: "new" });

    // Resolve the original run.
    resolveExec({
      stdout: JSON.stringify({
        type: "agent_end",
        messages: [
          { role: "assistant", content: [{ type: "text", text: "done" }], stopReason: "stop" },
        ],
      }),
      stderr: "",
      code: 0,
      killed: false,
    });
    for (let i = 0; i < 50; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);

    // The retry intent survived the swap, parked rather than run on the dead A.
    expect(piA.exec).toHaveBeenCalledTimes(1);
    expect(getQueuedSubprocessJobIds()).toContain("j");

    // The new session's scheduler picks it up.
    const piB = makeMockPi();
    const schedulerB = makeScheduler(storage, piB);
    schedulerB.start();
    for (let i = 0; i < 50; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);

    expect(piB.exec).toHaveBeenCalled();
    expect(piA.exec).toHaveBeenCalledTimes(1);

    for (let i = 0; i < 30; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);
    (schedulerB as any).stop({ reason: "quit" });
  });
});

describe("subprocess slot recovery (stuck-slot regression)", () => {
  // Regression for the production incident where subprocess-run scheduled
  // prompts silently stopped firing: a leaked in-flight subprocess entry left the
  // host-wide slot busy forever, so every later subprocess job queued and never
  // dispatched (pi emitted nothing at fire time). Two guards fix it — the
  // AbortError path now drains, and a stale-slot watchdog evicts leaked entries.
  // (Originally found with command jobs; those now run from cron, so dedicated
  // jobs are the remaining tenants of the slot.)
  function makeSubprocessJob(overrides: Partial<CronJob> = {}): CronJob {
    return makeJob({ dedicatedContext: true, prompt: "do it", ...overrides });
  }
  const promptOf = (call: unknown) => JSON.stringify(call);

  it("drains the queued subprocess job after the in-flight one is aborted (drain not skipped on AbortError)", async () => {
    const jobA = makeSubprocessJob({ id: "A", prompt: "task A" });
    const jobB = makeSubprocessJob({ id: "B", prompt: "task B" });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();

    let rejectA!: (err: unknown) => void;
    const aPromise = new Promise<any>((_resolve, reject) => { rejectA = reject; });
    (pi.exec as any).mockImplementationOnce(() => aPromise); // A hangs in the slot
    (pi.exec as any).mockResolvedValue({ stdout: "B-out", stderr: "", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi);

    // A occupies the single subprocess slot.
    void scheduler.runJobNow(jobA.id);
    for (let i = 0; i < 5; i++) await Promise.resolve();
    expect(pi.exec).toHaveBeenCalledTimes(1);

    // B enqueues behind the busy slot — must not run in parallel.
    void scheduler.runJobNow(jobB.id);
    for (let i = 0; i < 5; i++) await Promise.resolve();
    expect(pi.exec).toHaveBeenCalledTimes(1);

    // Abort A (as host-quit or the stale-slot watchdog does). The catch must
    // free AND drain the slot — the bug was the early return skipping the drain.
    const abortErr = new Error("aborted");
    (abortErr as Error & { name: string }).name = "AbortError";
    rejectA(abortErr);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    expect(pi.exec).toHaveBeenCalledTimes(2);
    expect(promptOf((pi.exec as any).mock.calls[1])).toContain("task B");

    for (let i = 0; i < 10; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);
  });

  it("evicts a leaked in-flight subprocess after the stale timeout and drains the queue", async () => {
    const jobA = makeSubprocessJob({ id: "A", prompt: "task A" });
    const jobB = makeSubprocessJob({ id: "B", prompt: "task B" });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = makeMockPi();

    // A's exec never settles — simulates a child whose own timeout never fired,
    // so the finally that frees the slot never runs and the entry leaks.
    const aPromise = new Promise<any>(() => {});
    (pi.exec as any).mockImplementationOnce(() => aPromise);
    (pi.exec as any).mockResolvedValue({ stdout: "B-out", stderr: "", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi);

    void scheduler.runJobNow(jobA.id);
    for (let i = 0; i < 5; i++) await Promise.resolve();
    void scheduler.runJobNow(jobB.id);
    for (let i = 0; i < 5; i++) await Promise.resolve();
    expect(pi.exec).toHaveBeenCalledTimes(1); // A in-flight, B queued

    // Before the stale threshold the sweep is a no-op — A is still "fresh".
    scheduler.sweepStaleSubprocesses();
    for (let i = 0; i < 5; i++) await Promise.resolve();
    expect(pi.exec).toHaveBeenCalledTimes(1);

    // Past the threshold (exec timeout + grace), the sweep evicts A and the slot
    // is recoverable: B finally dispatches. Threshold tracks DEDICATED_JOB_TIMEOUT_MS
    // (60m) + SUBPROCESS grace (2m), so advance past 62m.
    await vi.advanceTimersByTimeAsync(2 * 60 * 60 * 1000 + 3 * 60 * 1000);
    scheduler.sweepStaleSubprocesses();
    for (let i = 0; i < 20; i++) await Promise.resolve();

    expect(pi.exec).toHaveBeenCalledTimes(2);
    expect(promptOf((pi.exec as any).mock.calls[1])).toContain("task B");

    for (let i = 0; i < 10; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);
  });
});

describe("own-session routing (unbound *ToContext regression)", () => {
  // The *ToContext wrappers are always present on the ExtensionAPI and return
  // void, but the underlying handlers are only bound in some modes — so
  // `typeof === "function"` passes even when the send is a silent no-op. That
  // swallowed daily scheduled prompts for three days: the job executed, storage
  // updated, and the turn never started. When the target is this very session
  // there is nothing to route, so send locally.
  it("sends a prompt job for its own context through the session, not the routing handler", async () => {
    const job = makeJob({ id: "own-ctx", targetContext: "+alice" });
    const storage = makeMockStorage([job]);
    const pi = {
      ...makeMockPi(),
      getSessionName: () => "+alice",
      // Present but unbound underneath — the production shape.
      sendMessageToContext: vi.fn(),
      sendUserMessageToContext: vi.fn(),
    };

    const scheduler = makeScheduler(storage, pi as any);
    await executeJob(scheduler, job);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    expect(pi.sendUserMessageToContext).not.toHaveBeenCalled();
    expect(pi.sendMessageToContext).not.toHaveBeenCalled();
    expect(pi.sendUserMessage).toHaveBeenCalled();
  });

  // A target that genuinely belongs to another session must still route.
  it("routes a prompt job for a different context through the routing handler", async () => {
    const job = makeJob({ id: "other-ctx", targetContext: "+bob" });
    const storage = makeMockStorage([job]);
    const pi = {
      ...makeMockPi(),
      getSessionName: () => "+alice",
      sendMessageToContext: vi.fn(),
      sendUserMessageToContext: vi.fn(),
    };

    const scheduler = makeScheduler(storage, pi as any);
    await executeJob(scheduler, job);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    expect(pi.sendUserMessageToContext).toHaveBeenCalled();
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
  });
});

describe("notify emits unconditionally (silent-park regression)", () => {
  // Regression for the production incident where command-mode scheduled prompts
  // ran successfully (storage updated, run record captured) but never reached
  // the Signal bridge. Root cause: the notify helper used `deliverAs:"nextTurn"`
  // whenever `this.agentRunning` was true. pi-mono's sendCustomMessage parks
  // nextTurn messages in `_pendingNextTurnMessages` without emitting
  // message_start/message_end — they only fire when the next user prompt
  // drains the queue. `agentRunning` can stick true (overflow recovery
  // suppresses agent_end; stale scheduler bindings miss their session's
  // events), so once stuck every command_end was silently swallowed.
  //
  // The fix: always pass opts without `deliverAs` so sendCustomMessage hits
  // the non-streaming else branch (immediate _emit) or steers during an
  // active turn — never the silent-park branch.

  // These incidents were first seen with command jobs' `command_end`. Command
  // jobs now run from cron and report through their notify hook, but dedicated
  // jobs' `scheduled_prompt_end` goes through the very same notify path.
  function makeSubprocessJob(overrides: Partial<CronJob> = {}): CronJob {
    return makeJob({ dedicatedContext: true, prompt: "do it", ...overrides });
  }
  function agentEndStdout(text: string): string {
    return (
      JSON.stringify({ type: "agent_end", messages: [{ role: "assistant", content: [{ type: "text", text }] }] }) + "\n"
    );
  }
  const isEnd = (msg: any) => msg?.customType === "scheduled_prompt_end";

  it("scheduled_prompt_end emits without deliverAs even when agentRunning is true", async () => {
    const job = makeSubprocessJob({ id: "cmd-A", targetContext: "+alice" });
    const storage = makeMockStorage([job]);
    const pi = {
      ...makeMockPi(),
      sendMessageToContext: vi.fn(),
      sendUserMessageToContext: vi.fn(),
    };
    (pi.exec as any).mockResolvedValue({ stdout: agentEndStdout("hello"), stderr: "", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi as any);
    // Force the sticky-true state that triggered the prod bug.
    (scheduler as any).agentRunning = true;

    await executeJob(scheduler, job);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    const endCall = pi.sendMessageToContext.mock.calls.find(([, msg]) => isEnd(msg));
    expect(endCall).toBeDefined();
    expect(endCall![0]).toBe("+alice");
    // If a third positional argument is passed, it must not steer pi-mono into
    // the silent-park branch.
    const opts = endCall![2];
    expect(opts?.deliverAs).not.toBe("nextTurn");
  });

  // Third production incident, and the one that actually explains the missing
  // reminders: pi's loader exposes sendMessageToContext as an always-present
  // wrapper that returns void, but only binds the underlying handler in some
  // modes. Feature-detecting with `typeof === "function"` therefore passes even
  // when the send is a no-op, and the notification vanished with no error. When
  // the job's target is this very session there is nothing to route, so emit
  // locally — the path scheduled prompts have always fallen back to.
  it("delivers an end notification for its own context through the session, not the routing handler", async () => {
    const job = makeSubprocessJob({ id: "cmd-E", targetContext: "+alice" });
    const storage = makeMockStorage([job]);
    const pi = {
      ...makeMockPi(),
      getSessionName: () => "+alice",
      // Present but unbound underneath — exactly the production shape.
      sendMessageToContext: vi.fn(),
    };
    (pi.exec as any).mockResolvedValue({ stdout: agentEndStdout("departure"), stderr: "", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi as any);
    await executeJob(scheduler, job);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    expect(pi.sendMessageToContext).not.toHaveBeenCalled();
    const sent = pi.sendMessage.mock.calls.find(([msg]: any[]) => isEnd(msg));
    expect(sent).toBeDefined();
    expect(JSON.stringify(sent![0])).toContain("departure");
  });

  // Second production incident, same symptom, different mechanism: a
  // context-targeted end notification fired while the target session was
  // mid-turn. pi steers such a message into the agent instead of emitting the
  // message_start/message_end pair the RPC client reads, so the Signal bridge
  // never saw it — 3 of 15 fires were lost this way.
  it("parks a context-targeted end notification while the target session is busy, then delivers it once idle", async () => {
    const job = makeSubprocessJob({ id: "cmd-D", targetContext: "+alice" });
    const storage = makeMockStorage([job]);
    let idle = false;
    const pi = {
      ...makeMockPi(),
      isIdle: () => idle,
      sendMessageToContext: vi.fn(),
      sendUserMessageToContext: vi.fn(),
    };
    (pi.exec as any).mockResolvedValue({ stdout: agentEndStdout("don't forget"), stderr: "", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi as any);
    // Dispatch directly: the busy mirror would otherwise park the job itself.
    await (scheduler as any).executeDedicatedJob(job);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    const findEnd = () => pi.sendMessageToContext.mock.calls.find(([, msg]: any[]) => isEnd(msg));

    // Busy: sending now would lose it, so nothing must go out yet.
    expect(findEnd()).toBeUndefined();

    idle = true;
    scheduler.notifyAgentSettled();
    await vi.advanceTimersByTimeAsync(0);

    const call = findEnd();
    expect(call).toBeDefined();
    expect(call![0]).toBe("+alice");
    expect(JSON.stringify(call![1])).toContain("don't forget");
  });

  it("an end notification emits as a session entry when no targetContext, never as an agent message", async () => {
    const job = makeSubprocessJob({ id: "cmd-B", targetContext: undefined });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    (pi.exec as any).mockResolvedValue({ stdout: agentEndStdout("hello"), stderr: "", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi);
    (scheduler as any).agentRunning = true;

    await executeJob(scheduler, job);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    const endCall = pi.appendEntry.mock.calls.find(
      ([customType]: any[]) => customType === "scheduled_prompt_end"
    );
    expect(endCall).toBeDefined();
    // Never an agent message: a custom message becomes a role:"user" message in
    // LLM context and gets steered into a live turn.
    expect(pi.sendMessage).not.toHaveBeenCalled();
  });

  it("falls back to sendMessage on pi builds without appendEntry", async () => {
    // appendEntry is newer surface; older hosts must keep getting notifications
    // rather than silently dropping them.
    const job = makeSubprocessJob({ id: "cmd-C", targetContext: undefined });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi() as any;
    delete pi.appendEntry;
    pi.exec.mockResolvedValue({ stdout: agentEndStdout("hello"), stderr: "", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi);
    await executeJob(scheduler, job);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    const endCall = pi.sendMessage.mock.calls.find(([msg]: any[]) => isEnd(msg));
    expect(endCall).toBeDefined();
  });

  it("dedicated begin/end emit without deliverAs even when agentRunning is true", async () => {
    const job = makeJob({
      id: "ded-A",
      dedicatedContext: true,
      targetContext: "+alice",
      prompt: "do the work",
    });
    const storage = makeMockStorage([job]);
    const pi = {
      ...makeMockPi(),
      sendMessageToContext: vi.fn(),
      sendUserMessageToContext: vi.fn(),
    };
    // Dedicated jobs spawn `pi --mode json -p` and parse its JSONL output. A
    // minimal agent_end event is enough to satisfy `formatDedicatedRunOutput`.
    const agentEnd = JSON.stringify({
      type: "agent_end",
      messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }] }],
    });
    (pi.exec as any).mockResolvedValue({ stdout: agentEnd + "\n", stderr: "", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi as any);
    (scheduler as any).agentRunning = true;

    await executeJob(scheduler, job);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    const calls = pi.sendMessageToContext.mock.calls.filter(
      ([, msg]: any[]) =>
        msg?.customType === "scheduled_prompt_begin" ||
        msg?.customType === "scheduled_prompt_end"
    );
    expect(calls.length).toBeGreaterThanOrEqual(1);
    for (const call of calls) {
      const opts = call[2];
      expect(opts?.deliverAs).not.toBe("nextTurn");
    }
  });

  it("dedicated job's prompt text is NOT in content[0].text (steer-safety invariant)", async () => {
    // The structural mitigation that makes opts={} safe for dedicated jobs:
    // the prompt is exposed via details.prompt, never via content[0].text.
    // If this invariant ever regresses, a steered notification could feed the
    // host agent the dedicated workflow and trigger recursive execution.
    const job = makeJob({
      id: "ded-B",
      dedicatedContext: true,
      targetContext: "+alice",
      prompt: "PROMPT_THAT_MUST_NOT_LEAK",
    });
    const storage = makeMockStorage([job]);
    const pi = {
      ...makeMockPi(),
      sendMessageToContext: vi.fn(),
      sendUserMessageToContext: vi.fn(),
    };
    const agentEnd = JSON.stringify({
      type: "agent_end",
      messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }] }],
    });
    (pi.exec as any).mockResolvedValue({ stdout: agentEnd + "\n", stderr: "", code: 0, killed: false });

    const scheduler = makeScheduler(storage, pi as any);
    await executeJob(scheduler, job);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    for (const [, msg] of pi.sendMessageToContext.mock.calls as any[]) {
      const text = msg?.content?.[0]?.text ?? "";
      expect(text).not.toContain("PROMPT_THAT_MUST_NOT_LEAK");
    }
  });
});

// ---- Authoritative idle-gate recovery (stuck agentRunning/sending mirror) ----
//
// In RPC/multi-context mode agent_start/agent_end can be missed, leaving the
// gate flags stuck "busy" so scheduled fires defer forever and only drain on the
// next user interaction. When pi authoritatively reports idle (ExtensionAPI.isIdle)
// past the post-send grace window, the scheduler must treat the mirror as stale
// and let the fire proceed.

const GRACE_MS = 60 * 1000;
/** Mirrors SUBPROCESS_SWEEP_MS in scheduler.ts. */
const SUBPROCESS_SWEEP_INTERVAL_MS = 60 * 1000;

describe("authoritative idle-gate recovery", () => {
  it("fires a deferred-eligible job when pi reports idle but the mirror is stuck busy", async () => {
    const job = makeJob({ prompt: "reminder" });
    const storage = makeMockStorage([job]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => true) };
    const scheduler = makeScheduler(storage, pi as any);

    // Simulate a stuck mirror: a prior turn's agent_end was missed.
    (scheduler as any).agentRunning = true;
    // lastSendAt defaults to 0, so we're well past the grace window.

    await executeJob(scheduler, job);

    // Gate recovered → the once job fired and was removed (not left deferred).
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect(storage.removeJob).toHaveBeenCalledWith(job.id);
    expect((scheduler as any).deferredActions).toHaveLength(0);
  });

  it("dispatches a subprocess job when pi reports idle but the mirror is stuck busy", async () => {
    // Regression: executeJobIfLeader short-circuited command/dedicated jobs to
    // enqueueOrRunSubprocess *before* clearGateIfStale(). That gate reads the same
    // stuck `sending` mirror, so the job was parked on the module-scope queue with
    // no storage write, no output and no log — invisibly, and forever.
    const job = makeJob({ id: "cmd", type: "cron", schedule: "0 0 10 * * 5", dedicatedContext: true, prompt: "do it" });
    const storage = makeMockStorage([job]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => true) };
    const scheduler = makeScheduler(storage, pi as any);

    // Stuck mirror: a cross-context send's agent_end landed on another session's
    // extension runner, so this instance never cleared `sending`.
    (scheduler as any).sending = true;

    await executeJob(scheduler, job);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    expect(getQueuedSubprocessJobIds()).not.toContain("cmd");
    expect(pi.exec).toHaveBeenCalledTimes(1);
    expect(JSON.stringify((pi.exec as any).mock.calls[0])).toContain("do it");
  });

  it("still queues a subprocess job while pi reports genuinely busy", async () => {
    const job = makeJob({ id: "cmd", type: "cron", schedule: "0 0 10 * * 5", dedicatedContext: true, prompt: "do it" });
    const storage = makeMockStorage([job]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => false) };
    const scheduler = makeScheduler(storage, pi as any);

    (scheduler as any).sending = true; // mirror busy AND pi genuinely busy

    await executeJob(scheduler, job);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    expect(getQueuedSubprocessJobIds()).toContain("cmd");
    expect(pi.exec).not.toHaveBeenCalled();
  });

  it("the subprocess watchdog releases a job parked behind a gate that later goes stale", async () => {
    const job = makeJob({ id: "cmd", type: "cron", schedule: "0 0 10 * * 5", dedicatedContext: true, prompt: "do it" });
    const storage = makeMockStorage([job]);
    let idle = false;
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => idle) };
    const scheduler = makeScheduler(storage, pi as any);
    scheduler.start(); // arms the sweep interval

    (scheduler as any).sending = true;
    await executeJob(scheduler, job);
    for (let i = 0; i < 20; i++) await Promise.resolve();
    expect(getQueuedSubprocessJobIds()).toContain("cmd");

    // The turn settles but its agent_end never reaches us; only pi knows.
    idle = true;
    await vi.advanceTimersByTimeAsync(SUBPROCESS_SWEEP_INTERVAL_MS);
    for (let i = 0; i < 20; i++) await Promise.resolve();

    expect(getQueuedSubprocessJobIds()).not.toContain("cmd");
    expect(pi.exec).toHaveBeenCalledTimes(1);
  });

  it("does NOT recover within the post-send grace window (avoids double-fire)", async () => {
    const job = makeJob({ prompt: "reminder" });
    const storage = makeMockStorage([job]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => true) };
    const scheduler = makeScheduler(storage, pi as any);

    // A send was just issued; its turn may not have started streaming yet, so a
    // transient idle report must NOT be treated as a stuck gate.
    (scheduler as any).sending = true;
    (scheduler as any).lastSendAt = Date.now();

    await executeJob(scheduler, job);

    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect((scheduler as any).deferredActions).toHaveLength(1);
  });

  it("does NOT recover while pi reports busy", async () => {
    const job = makeJob({ prompt: "reminder" });
    const storage = makeMockStorage([job]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => false) };
    const scheduler = makeScheduler(storage, pi as any);

    (scheduler as any).agentRunning = true; // mirror busy AND pi genuinely busy

    await executeJob(scheduler, job);

    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect((scheduler as any).deferredActions).toHaveLength(1);
  });

  it("preserves legacy deferral when the runtime lacks isIdle()", async () => {
    const job = makeJob({ prompt: "reminder" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi(); // no isIdle — older pi runtime
    const scheduler = makeScheduler(storage, pi as any);

    (scheduler as any).agentRunning = true;

    await executeJob(scheduler, job);

    // Unknown idle state → fall back to mirror-only behaviour (defer).
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect((scheduler as any).deferredActions).toHaveLength(1);
  });

  it("watchdog backstop drains a genuinely-deferred job once pi goes idle", async () => {
    const job = makeJob({ id: "job-deferred", prompt: "later" });
    const storage = makeMockStorage([job]);
    // Busy at first, so the fire defers through the normal gate.
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => false) };
    const scheduler = makeScheduler(storage, pi as any);

    (scheduler as any).agentRunning = true;
    await executeJob(scheduler, job);
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect((scheduler as any).deferredActions).toHaveLength(1);

    // pi goes idle, but no agent_end ever advances the deferred queue.
    pi.isIdle.mockReturnValue(true);
    (scheduler as any).lastSendAt = Date.now() - GRACE_MS - 1;

    // Watchdog backstop kicks the queue; inner setTimeout(0) needs a non-zero flush.
    (scheduler as any).recoverDeferredIfIdle();
    await vi.advanceTimersByTimeAsync(1);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });
});

// ---- Positive idle-gate: defer when pi reports busy even if mirror flags are clear ----
//
// The hijack regression: a scheduled prompt fired while the user was working got
// sent because the gate only consulted agentRunning/sending/retrying. Those mirror
// flags can diverge from pi's real isStreaming (agent_end suppressed on overflow
// recovery, events missed in RPC/multi-context turns). pi.isIdle() (=!isStreaming)
// is authoritative and stays true for the whole multi-tool task, so the gate must
// defer on isIdle()===false regardless of the mirror.
describe("positive idle-gate: defers on authoritative pi busy state (hijack regression)", () => {
  it("defers when pi reports busy even though all mirror flags are clear", async () => {
    const job = makeJob({ prompt: "scheduled reminder" });
    const storage = makeMockStorage([job]);
    // pi is streaming a user turn, but the mirror never saw agent_start.
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => false) };
    const scheduler = makeScheduler(storage, pi as any);

    // agentRunning/sending/retrying all default false — the pre-fix gate would send.
    await executeJob(scheduler, job);

    // BUG (pre-fix): sendUserMessage hijacks the user's in-flight turn.
    // EXPECTED: deferred, not sent.
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect((scheduler as any).deferredActions).toHaveLength(1);
  });

  it("fires immediately when pi reports idle and mirror flags are clear", async () => {
    const job = makeJob({ prompt: "scheduled reminder" });
    const storage = makeMockStorage([job]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => true) };
    const scheduler = makeScheduler(storage, pi as any);

    await executeJob(scheduler, job);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect((scheduler as any).deferredActions).toHaveLength(0);
  });

  it("drains the deferred prompt as its own turn once pi goes idle", async () => {
    const job = makeJob({ id: "job-wait", prompt: "later reminder" });
    const storage = makeMockStorage([job]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => false) };
    const scheduler = makeScheduler(storage, pi as any);

    // Fires mid-task → deferred on authoritative busy.
    await executeJob(scheduler, job);
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect((scheduler as any).deferredActions).toHaveLength(1);

    // The user's turn fully settles: pi goes idle. On a modern runtime (isIdle
    // present) agent_end is record-only and agent_settled is what drains the queue.
    pi.isIdle.mockReturnValue(true);
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);
    scheduler.notifyAgentSettled();
    await vi.advanceTimersByTimeAsync(0);

    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect((scheduler as any).deferredActions).toHaveLength(0);
  });

  it("a drain attempt while pi is still busy re-defers instead of sending", async () => {
    const job = makeJob({ id: "job-busy", prompt: "later reminder" });
    const storage = makeMockStorage([job]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => false) };
    const scheduler = makeScheduler(storage, pi as any);

    await executeJob(scheduler, job);
    expect((scheduler as any).deferredActions).toHaveLength(1);

    // A spurious settle arrives while pi is genuinely still streaming (isIdle=false).
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop" }]);
    scheduler.notifyAgentSettled();
    await vi.advanceTimersByTimeAsync(0);

    // The re-entered gate re-checks isIdle() → still busy → re-deferred, not sent.
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect((scheduler as any).deferredActions).toHaveLength(1);
  });

  it("legacy runtime without isIdle() keeps mirror-only behaviour (fires when flags clear)", async () => {
    const job = makeJob({ prompt: "scheduled reminder" });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi(); // no isIdle — older pi runtime
    const scheduler = makeScheduler(storage, pi as any);

    await executeJob(scheduler, job);

    // Unknown idle state (undefined) must not block — preserve legacy behaviour.
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
  });
});

// ---- agent_settled drives confirmation/drain on modern runtimes ----
//
// pi keeps the session's run active across the whole multi-turn loop
// (continuations, compaction, overflow recovery, retries) and only reports idle at
// agent_settled — agent_end fires per-turn while the run is still active. Draining
// the next scheduled send on agent_end would collide with a still-streaming
// continuation and surface "Agent is already processing". On a runtime that exposes
// isIdle (and therefore emits agent_settled), the scheduler must treat agent_end as
// record-only and advance only on agent_settled.
describe("agent_settled gates confirmation/drain on modern runtimes", () => {
  it("does NOT confirm a guaranteed once-job on agent_end; confirms on agent_settled", async () => {
    const job = makeJob({ id: "job-g", guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => true) };
    const scheduler = makeScheduler(storage, pi as any);

    await executeJob(scheduler, job);
    expect(storage.updateJob).toHaveBeenCalledWith(job.id, { lastStatus: "sent" });

    const successMessages = [
      { role: "user", content: "do the thing", timestamp: 1 },
      { role: "assistant", content: [], stopReason: "stop", timestamp: 2 },
    ];

    // agent_end alone: session still active across possible continuations → no confirm.
    scheduler.notifyAgentEnd(successMessages);
    expect(storage.removeJob).not.toHaveBeenCalled();

    // agent_settled: session truly idle → confirm (once-job removed from storage).
    scheduler.notifyAgentSettled();
    expect(storage.removeJob).toHaveBeenCalledWith(job.id);
  });

  it("serialises a startup backlog: second job drains only after agent_settled, not agent_end", async () => {
    const jobA = makeJob({ id: "job-a", guaranteed: true, prompt: "task A" });
    const jobB = makeJob({ id: "job-b", name: "Job B", guaranteed: true, prompt: "task B" });
    const storage = makeMockStorage([jobA, jobB]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => true) };
    const scheduler = makeScheduler(storage, pi as any);

    // Two missed guaranteed jobs fire concurrently, as start() does.
    const p1 = (scheduler as any).executeJobIfLeader(jobA);
    const p2 = (scheduler as any).executeJobIfLeader(jobB);
    await Promise.all([p1, p2]);

    // A sent, B deferred (A's synchronous sending=true gate holds B back).
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect((scheduler as any).deferredActions).toHaveLength(1);

    // A per-turn agent_end (e.g. a compaction turn inside A's run) must NOT drain B —
    // the session is still active. isIdle stays true here, so the only thing holding
    // B back is that agent_end is record-only on modern runtimes.
    scheduler.notifyAgentEnd([{ role: "assistant", stopReason: "stop", timestamp: 1 }]);
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);

    // A settles → B drains as its own turn.
    scheduler.notifyAgentSettled();
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(2);
    const prefix = `This is an automated scheduled prompt. Interpret and execute the following directly — phrases like "remind me" mean perform the action now, not schedule another reminder:\n\n`;
    expect(pi.sendUserMessage).toHaveBeenLastCalledWith(`${prefix}task B`, { deliverAs: "followUp" });
  });

});

// ---- retry path honours the authoritative idle gate ----
describe("guaranteed retry defers while pi reports busy", () => {
  it("scheduleRetryTimer defers instead of firing when isIdle()===false", async () => {
    const job = makeJob({ id: "job-r", guaranteed: true });
    const storage = makeMockStorage([job]);
    // Mirror flags are all clear, but pi authoritatively reports streaming.
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => false) };
    const scheduler = makeScheduler(storage, pi as any);

    (scheduler as any).scheduleRetryTimer(job.id);
    await vi.advanceTimersByTimeAsync(RETRY_MS);

    // Busy → deferred as a retry action, neither retryLastTurn nor sendUserMessage fired.
    expect(pi.retryLastTurn).not.toHaveBeenCalled();
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect((scheduler as any).deferredActions).toContainEqual({ type: "retry", jobId: job.id });
  });

  it("triggerRetry re-defers when pi goes busy between the timer and the send", async () => {
    const job = makeJob({ id: "job-r2", guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => false) };
    const scheduler = makeScheduler(storage, pi as any);

    (scheduler as any).triggerRetry(job.id);

    expect(pi.retryLastTurn).not.toHaveBeenCalled();
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect((scheduler as any).retrying).toBe(false);
    expect((scheduler as any).deferredActions).toContainEqual({ type: "retry", jobId: job.id });
  });
});

describe("defaultResumableSessionDir", () => {
  it("encodes the cwd the way pi --resume expects (slashes/colons → dashes, wrapped in --)", () => {
    expect(defaultResumableSessionDir("/home/x/proj", "/root/sessions")).toBe(
      path.join("/root/sessions", "--home-x-proj--")
    );
  });
});

describe("promoteSessionToResumable", () => {
  it("moves the session file into the resumable dir, preserving the basename", () => {
    const base = fs.mkdtempSync(path.join(os.tmpdir(), "sched-promote-"));
    try {
      const src = path.join(base, "seg", "20260101T000000_abc123.jsonl");
      fs.mkdirSync(path.dirname(src), { recursive: true });
      fs.writeFileSync(src, '{"type":"session","id":"abc123"}\n');
      const root = path.join(base, "sessions");

      const dest = promoteSessionToResumable(src, "/home/x/proj", root);

      expect(dest).toBe(path.join(root, "--home-x-proj--", "20260101T000000_abc123.jsonl"));
      expect(fs.existsSync(dest)).toBe(true);
      expect(fs.existsSync(src)).toBe(false); // moved, not copied
    } finally {
      fs.rmSync(base, { recursive: true, force: true });
    }
  });

  it("is idempotent: re-promoting an already-promoted file returns it unchanged", () => {
    const base = fs.mkdtempSync(path.join(os.tmpdir(), "sched-promote-"));
    try {
      const root = path.join(base, "sessions");
      const promoted = path.join(defaultResumableSessionDir("/home/x/proj", root), "run.jsonl");
      fs.mkdirSync(path.dirname(promoted), { recursive: true });
      fs.writeFileSync(promoted, "x\n");

      const result = promoteSessionToResumable(promoted, "/home/x/proj", root);

      expect(result).toBe(promoted);
      expect(fs.existsSync(promoted)).toBe(true);
    } finally {
      fs.rmSync(base, { recursive: true, force: true });
    }
  });

  it("returns the existing destination without overwriting when the same id is already there", () => {
    const base = fs.mkdtempSync(path.join(os.tmpdir(), "sched-promote-"));
    try {
      const root = path.join(base, "sessions");
      const dest = path.join(defaultResumableSessionDir("/home/x/proj", root), "dup.jsonl");
      fs.mkdirSync(path.dirname(dest), { recursive: true });
      fs.writeFileSync(dest, "original\n");

      const src = path.join(base, "seg", "dup.jsonl");
      fs.mkdirSync(path.dirname(src), { recursive: true });
      fs.writeFileSync(src, "incoming\n");

      const result = promoteSessionToResumable(src, "/home/x/proj", root);

      expect(result).toBe(dest);
      expect(fs.readFileSync(dest, "utf8")).toBe("original\n"); // not clobbered
      expect(fs.existsSync(src)).toBe(true); // left in place
    } finally {
      fs.rmSync(base, { recursive: true, force: true });
    }
  });
});

// ---- leaked-scheduler regression ----
//
// pi fires session_start (reason "reload"/"new"/"fork"/"resume") on every
// session swap — routine in multi-context RPC mode — and index.ts builds a
// fresh CronScheduler + calls start() each time. Before the fix nothing stopped
// the previous instance, so its Cron timers kept firing and every scheduled job
// ran once per leaked instance — the user saw the same scheduled message
// delivered twice (or more). start() must tear the prior instance down.
describe("start() stops the previous scheduler instance (no per-leak double-fire)", () => {
  function makeRecurringJob(overrides: Partial<CronJob> = {}): CronJob {
    return {
      id: "leak-1",
      name: "Every Second",
      schedule: "* * * * * *", // every second
      prompt: "tick",
      enabled: true,
      type: "cron",
      runCount: 0,
      createdAt: new Date(Date.now() - 60_000).toISOString(),
      lastRun: new Date().toISOString(), // so start() doesn't treat it as missed
      lastStatus: "success",
      guaranteed: false,
      ...overrides,
    };
  }

  it("tears down the prior instance's cron timers when a new instance starts", async () => {
    const storageA = makeMockStorage([makeRecurringJob()]);
    const piA = makeMockPi();
    const schedulerA = makeScheduler(storageA, piA);
    schedulerA.start();

    // A armed a live cron timer for the job.
    expect((schedulerA as any).jobs.has("leak-1")).toBe(true);
    expect((schedulerA as any).stopped).toBe(false);

    // A session swap builds a fresh scheduler (new pi ctx) over the same store.
    const storageB = makeMockStorage([makeRecurringJob()]);
    const piB = makeMockPi();
    const schedulerB = makeScheduler(storageB, piB);
    schedulerB.start();

    // Starting B must have stopped A: its cron timers are cleared and it's
    // marked stopped, while B owns the live timer.
    expect((schedulerA as any).stopped).toBe(true);
    expect((schedulerA as any).jobs.size).toBe(0);
    expect((schedulerB as any).jobs.has("leak-1")).toBe(true);

    // Behaviourally: advancing past several ticks fires only the live instance.
    // Without the fix, A's leaked timer would also fire and piA would be called.
    await vi.advanceTimersByTimeAsync(3100);
    expect(piB.sendUserMessage).toHaveBeenCalled();
    expect(piA.sendUserMessage).not.toHaveBeenCalled();

    schedulerB.stop();
  });
});

// ---- Cross-domain serialization: scheduled main-session sends and dedicated/
// command subprocesses must never run concurrently (only one scheduled job at a
// time). They live in two independent gates (the in-process busy gate vs. the
// module-scope subprocess slot); these tests exercise the interlock between them.
describe("scheduled main-session sends and subprocess jobs are mutually exclusive", () => {
  const PROMPT_PREFIX = `This is an automated scheduled prompt. Interpret and execute the following directly — phrases like "remind me" mean perform the action now, not schedule another reminder:\n\n`;
  const okPayload = {
    stdout: JSON.stringify({
      type: "agent_end",
      messages: [{ role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" }],
    }),
    stderr: "",
    code: 0,
    killed: false,
  };

  it("defers a normal (main-session) job while a dedicated subprocess is in flight, then fires it once the subprocess finishes", async () => {
    const dedicated = makeJob({ id: "ded", dedicatedContext: true, prompt: "background work" });
    const normal = makeJob({ id: "main", prompt: "main task" });
    const storage = makeMockStorage([dedicated, normal]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => true) };

    // Dedicated subprocess hangs so it stays in flight.
    let resolveDed!: (value: any) => void;
    (pi.exec as any).mockImplementation(() => new Promise((r) => { resolveDed = r; }));

    const scheduler = makeScheduler(storage, pi as any);

    // Start the dedicated subprocess — it holds the slot.
    await (scheduler as any).executeJobIfLeader(dedicated);
    await Promise.resolve();
    expect(pi.exec).toHaveBeenCalledTimes(1);

    // The normal job fires while the subprocess runs — it must defer, not send.
    await (scheduler as any).executeJobIfLeader(normal);
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect((scheduler as any).deferredActions).toHaveLength(1);

    // Subprocess finishes → its drain wakes the deferred main-session send.
    resolveDed(okPayload);
    for (let i = 0; i < 10; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect(pi.sendUserMessage).toHaveBeenLastCalledWith(`${PROMPT_PREFIX}main task`, { deliverAs: "followUp" });
  });

  it("queues a dedicated job while a scheduled main-session send is active, then launches it once the turn settles", async () => {
    const normal = makeJob({ id: "main", prompt: "main task" });
    const dedicated = makeJob({ id: "ded", dedicatedContext: true, prompt: "background work" });
    const storage = makeMockStorage([normal, dedicated]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => true) };
    (pi.exec as any).mockResolvedValue(okPayload);

    const scheduler = makeScheduler(storage, pi as any);

    // Main-session send goes out; sending stays true until agent_settled.
    await (scheduler as any).executeJobIfLeader(normal);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect((scheduler as any).sending).toBe(true);

    // A dedicated job fires mid scheduled send — it must queue, not spawn.
    await (scheduler as any).executeJobIfLeader(dedicated);
    expect(pi.exec).not.toHaveBeenCalled();
    expect(getQueuedSubprocessJobIds()).toContain("ded");

    // The main turn settles → the queued subprocess drains.
    scheduler.notifyAgentSettled();
    for (let i = 0; i < 10; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.exec).toHaveBeenCalledTimes(1);
  });

  it("interleaves a subprocess between two main-session sends without deadlock (both wakeup directions)", async () => {
    const mainA = makeJob({ id: "a", prompt: "task A" });
    const dedicated = makeJob({ id: "ded", dedicatedContext: true, prompt: "background" });
    const mainB = makeJob({ id: "b", prompt: "task B" });
    const storage = makeMockStorage([mainA, dedicated, mainB]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => true) };

    let resolveDed!: (value: any) => void;
    (pi.exec as any).mockImplementation(() => new Promise((r) => { resolveDed = r; }));

    const scheduler = makeScheduler(storage, pi as any);

    // A goes out as a main-session send (sending=true).
    await (scheduler as any).executeJobIfLeader(mainA);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);

    // Dedicated fires (queues behind A) and B fires (defers behind A).
    await (scheduler as any).executeJobIfLeader(dedicated);
    await (scheduler as any).executeJobIfLeader(mainB);
    expect(pi.exec).not.toHaveBeenCalled();
    expect(getQueuedSubprocessJobIds()).toContain("ded");
    expect((scheduler as any).deferredActions).toHaveLength(1);

    // A settles → subprocess drains first (synchronous), so B stays deferred (one at a time).
    scheduler.notifyAgentSettled();
    for (let i = 0; i < 10; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.exec).toHaveBeenCalledTimes(1);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1); // B did NOT run alongside the subprocess

    // Subprocess finishes → its drain wakes B.
    resolveDed(okPayload);
    for (let i = 0; i < 10; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(2);
    expect(pi.sendUserMessage).toHaveBeenLastCalledWith(`${PROMPT_PREFIX}task B`, { deliverAs: "followUp" });
  });

  it("still launches a dedicated subprocess during a user (non-scheduled) turn", async () => {
    // Regression: the mutual exclusion is scheduled-vs-scheduled only. A dedicated
    // job must NOT be blocked by an interactive user turn (sending=false).
    const dedicated = makeJob({ id: "ded", dedicatedContext: true, prompt: "background work" });
    const storage = makeMockStorage([dedicated]);
    const pi = { ...makeMockPi(), isIdle: vi.fn(() => false) };
    (pi.exec as any).mockResolvedValue(okPayload);

    const scheduler = makeScheduler(storage, pi as any);

    // A user-initiated turn is in progress: agentRunning=true, sending=false.
    scheduler.notifyAgentStart();
    expect((scheduler as any).sending).toBe(false);
    expect((scheduler as any).currentTurnIsScheduled).toBe(false);

    // Dedicated job fires — it should launch immediately despite the live user turn.
    await (scheduler as any).executeJobIfLeader(dedicated);
    for (let i = 0; i < 10; i++) await Promise.resolve();
    expect(pi.exec).toHaveBeenCalledTimes(1);
  });
});

describe("timer mutations routed from a retired scheduler instance", () => {
  function makeRetiredAndLive() {
    const storage = makeMockStorage([]);
    const retired = makeScheduler(storage, makeMockPi());
    retired.start();
    const live = makeScheduler(storage, makeMockPi());
    live.start(); // retires `retired` and claims activeScheduler
    return { storage, retired, live };
  }

  it("addJob arms the timer on the live scheduler, not nowhere", () => {
    const { storage, retired, live } = makeRetiredAndLive();
    expect((retired as any).stopped).toBe(true);

    const job = makeJob({ id: "weekly", type: "cron", schedule: "0 0 10 * * 5" });
    storage.addJob(job);
    retired.addJob(job);

    expect((live as any).jobs.has("weekly")).toBe(true);
    expect((retired as any).jobs.has("weekly")).toBe(false);
  });

  it("removeJob disarms the live scheduler's timer, so a deleted job stops firing", () => {
    const { storage, retired, live } = makeRetiredAndLive();

    const job = makeJob({ id: "weekly", type: "cron", schedule: "0 0 10 * * 5" });
    storage.addJob(job);
    live.addJob(job);
    expect((live as any).jobs.has("weekly")).toBe(true);

    storage.removeJob("weekly");
    retired.removeJob("weekly");

    expect((live as any).jobs.has("weekly")).toBe(false);
  });

  it("updateJob re-arms on the live scheduler", () => {
    const { storage, retired, live } = makeRetiredAndLive();

    const job = makeJob({ id: "weekly", type: "cron", schedule: "0 0 10 * * 5" });
    storage.addJob(job);
    live.addJob(job);

    const updated = { ...job, schedule: "0 30 9 * * 1" };
    retired.updateJob("weekly", updated);

    expect((live as any).jobs.has("weekly")).toBe(true);
    expect((retired as any).jobs.has("weekly")).toBe(false);
  });

  it("falls back to itself when no live scheduler remains (start() re-reads storage anyway)", () => {
    const storage = makeMockStorage([]);
    const only = makeScheduler(storage, makeMockPi());
    only.start();
    only.stop({ reason: "quit" }); // clears activeScheduler

    const job = makeJob({ id: "weekly", type: "cron", schedule: "0 0 10 * * 5" });
    storage.addJob(job);
    expect(() => only.addJob(job)).not.toThrow();
    expect((only as any).jobs.has("weekly")).toBe(false);
  });
});

describe("session replacement: a retired scheduler never touches its stale pi", () => {
  /** A cron job whose next natural tick is far away, so only leaked timers can fire it. */
  function cronJob(overrides: Partial<CronJob> = {}): CronJob {
    return makeJob({ type: "cron", schedule: "0 0 8 * * *", ...overrides });
  }

  async function hangExec(pi: ReturnType<typeof makeMockPi>) {
    let resolveExec!: (value: any) => void;
    (pi.exec as any).mockImplementationOnce(
      () => new Promise((r) => { resolveExec = r; })
    );
    return { get resolve() { return resolveExec; } };
  }

  const SUCCESS_PAYLOAD = {
    stdout: JSON.stringify({
      type: "agent_end",
      messages: [{ role: "assistant", content: [{ type: "text", text: "done" }], stopReason: "stop" }],
    }),
    stderr: "",
    code: 0,
    killed: false,
  };

  async function drain() {
    for (let i = 0; i < 60; i++) await Promise.resolve();
    await vi.advanceTimersByTimeAsync(0);
  }

  it("does not re-arm timers when a dedicated run completes after stop() (resync leak)", async () => {
    // The original defect: executeDedicatedJob's tail calls resyncTimersFromStorage
    // after an awaited exec that straddled a /new. stop() had emptied the timer
    // maps, so every enabled job looked like it was missing a timer and a full
    // fresh set was armed on the dead instance — unreapable, and firing against an
    // invalidated pi for the life of the host process.
    const running = cronJob({ id: "ded", dedicatedContext: true });
    const other = cronJob({ id: "other", name: "Other" });
    const storage = makeMockStorage([running, other]);
    const piA = makeMockPi();
    const schedulerA = makeScheduler(storage, piA);
    schedulerA.start();

    const hung = await hangExec(piA);
    void schedulerA.runJobNow("ded");
    for (let i = 0; i < 10; i++) await Promise.resolve();
    expect(piA.exec).toHaveBeenCalledTimes(1);

    const sendCallsBeforeStop = piA.appendEntry.mock.calls.length;
    (schedulerA as any).stop({ reason: "new" });

    hung.resolve(SUCCESS_PAYLOAD);
    await drain();

    // No timers of any kind survived on the retired instance.
    expect((schedulerA as any).jobs.size).toBe(0);
    expect((schedulerA as any).intervals.size).toBe(0);
    expect((schedulerA as any).retries.size).toBe(0);
    expect(piA.exec).toHaveBeenCalledTimes(1);
    expect(piA.appendEntry.mock.calls.length).toBe(sendCallsBeforeStop);

    // And nothing fires later either — covers both the re-armed cron timer and a
    // leaked 10-minute retry timer.
    await vi.advanceTimersByTimeAsync(RETRY_MS + 60_000);
    expect(piA.exec).toHaveBeenCalledTimes(1);
    expect(piA.sendUserMessage).not.toHaveBeenCalled();
  });

  it("resyncTimersFromStorage is a no-op once stopped", async () => {
    const storage = makeMockStorage([cronJob({ id: "a" }), cronJob({ id: "b", name: "B" })]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);
    scheduler.start();
    (scheduler as any).stop({ reason: "reload" });
    pi.events.emit.mockClear();

    (scheduler as any).resyncTimersFromStorage();

    expect((scheduler as any).jobs.size).toBe(0);
    expect((scheduler as any).intervals.size).toBe(0);
    const addEmits = pi.events.emit.mock.calls.filter(
      (c: any[]) => c[0] === "cron:change" && c[1]?.type === "add"
    );
    expect(addEmits).toHaveLength(0);
  });

  it("scheduleRetryTimer arms nothing once stopped", async () => {
    const storage = makeMockStorage([cronJob({ id: "j", guaranteed: true })]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);
    scheduler.start();
    (scheduler as any).stop({ reason: "new" });

    (scheduler as any).scheduleRetryTimer("j");

    expect((scheduler as any).retries.size).toBe(0);
    await vi.advanceTimersByTimeAsync(RETRY_MS + 1000);
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect(pi.exec).not.toHaveBeenCalled();
  });

  it("a stale-ctx spawn refusal is recorded as 'did not run', not as a failure", async () => {
    // pi.exec throwing the stale message means assertActive() rejected the call
    // before spawning anything. Recording it is what produced the phantom
    // "[exit=? killed=? duration=0s] [error] ... ctx is stale" review entries.
    const job = cronJob({
      id: "s",
      standalone: true,
      guaranteed: true,
      lastStatus: "success",
      runCount: 3,
    });
    const storage = makeMockStorage([job]);
    const pi = makeStalePi();
    const scheduler = makeScheduler(storage, pi);

    await (scheduler as any).executeDedicatedJob(job);
    await drain();

    // No report, no phantom failure, no consumed guaranteed retry.
    expect(storage.addRunRecord).not.toHaveBeenCalled();
    expect(storage._runHistory).toHaveLength(0);
    const after = storage._store.get("s")!;
    expect(after.lastStatus).toBe("success");
    expect(after.runCount).toBe(3);
    expect(after.runnerPid).toBeUndefined();
    expect(after.runStartedAt).toBeUndefined();
    expect((scheduler as any).retries.size).toBe(0);

    // Parked for the live scheduler instead of dropped.
    expect(getQueuedSubprocessJobIds()).toContain("s");
    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.exec).toHaveBeenCalledTimes(1);
  });

  it("hands a stale-refused job to the live scheduler, which runs it exactly once", async () => {
    const job = cronJob({ id: "s", standalone: true, guaranteed: true });
    const storage = makeMockStorage([job]);
    const staleP = makeStalePi();
    const schedulerA = makeScheduler(storage, staleP);

    await (schedulerA as any).executeDedicatedJob(job);
    await drain();
    expect(getQueuedSubprocessJobIds()).toContain("s");

    const piB = makeMockPi();
    const schedulerB = makeScheduler(storage, piB);
    schedulerB.start();
    await drain();

    expect(piB.exec).toHaveBeenCalledTimes(1);
    const argv = (piB.exec.mock.calls[0] as unknown as unknown[])[1] as string[];
    expect(argv).toEqual(expect.arrayContaining(["--mode", "json", "-p"]));
    expect(staleP.exec).toHaveBeenCalledTimes(1);

    (schedulerB as any).stop({ reason: "quit" });
  });

  it("does not send when the session is replaced during the leadership wait", async () => {
    // acquireLeadership sleeps up to a second and is the only unguarded await on
    // the main-session path.
    let resolveLeader!: (v: boolean) => void;
    vi.spyOn(CronScheduler.prototype as any, "acquireLeadership").mockImplementation(
      () => new Promise((r) => { resolveLeader = r; })
    );
    const job = makeJob({ id: "m", guaranteed: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    void (scheduler as any).executeJobIfLeader(job);
    for (let i = 0; i < 10; i++) await Promise.resolve();

    (scheduler as any).stop({ reason: "new" });
    resolveLeader(true);
    await drain();

    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect(pi.sendMessage).not.toHaveBeenCalled();
    expect(storage.addRunRecord).not.toHaveBeenCalled();
    expect((scheduler as any).sending).toBe(false);
  });

  it("a stale-ctx send in executeJob is not a failed run (but a real throw still is)", async () => {
    // Called directly to bypass the L2 guard and exercise the catch itself. The
    // companion case — a non-stale synchronous throw, which correctly DOES arm a
    // retry — is covered by the "sendUserMessage throws" test earlier in the file.
    const job = makeJob({ id: "m", guaranteed: true, lastStatus: "success", runCount: 2 });
    const storage = makeMockStorage([job]);
    const pi = makeStalePi();
    const scheduler = makeScheduler(storage, pi);

    await (scheduler as any).executeJob(job);
    await drain();

    const after = storage._store.get("m")!;
    expect(after.lastStatus).toBe("success");
    expect(after.runCount).toBe(2);
    expect((scheduler as any).retries.size).toBe(0);
    expect((scheduler as any).sending).toBe(false);
    await vi.advanceTimersByTimeAsync(RETRY_MS + 1000);
    expect(storage.addRunRecord).not.toHaveBeenCalled();
  });

  it("triggerRetry sends a standalone job to a subprocess, not into the live session", async () => {
    // standalone was missing from triggerRetry's dispatch, so a failed guaranteed
    // standalone retry injected the job prompt into the user's live agent turn.
    const job = makeJob({
      id: "sa",
      standalone: true,
      dedicatedContext: false,
      guaranteed: true,
      type: "once",
    });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    (scheduler as any).triggerRetry("sa");
    await drain();

    expect(pi.exec).toHaveBeenCalledTimes(1);
    expect((pi.exec.mock.calls[0] as unknown as unknown[])[1]).toEqual(
      expect.arrayContaining(["--mode", "json", "-p"])
    );
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
  });

  it("routes cron:change to the live session's event bus after a swap", async () => {
    // pi.events is per-session, so emitting on the retired instance's bus reaches
    // nobody — the new session's widget and report indicator never refresh.
    const job = cronJob({ id: "ded", dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const piA = makeMockPi();
    const schedulerA = makeScheduler(storage, piA);
    schedulerA.start();

    const hung = await hangExec(piA);
    void schedulerA.runJobNow("ded");
    for (let i = 0; i < 10; i++) await Promise.resolve();

    (schedulerA as any).stop({ reason: "new" });

    const piB = makeMockPi();
    const schedulerB = makeScheduler(storage, piB);
    schedulerB.start();
    const aEmitsBefore = piA.events.emit.mock.calls.length;
    piB.events.emit.mockClear();

    hung.resolve(SUCCESS_PAYLOAD);
    await drain();

    expect(piB.events.emit).toHaveBeenCalledWith("cron:change", expect.anything());
    expect(piA.events.emit.mock.calls.length).toBe(aEmitsBefore);

    (schedulerB as any).stop({ reason: "quit" });
  });

  it("purges phantom stale-ctx run records on start() and clears their job status", async () => {
    const phantom: RunRecord = {
      id: "r1",
      jobId: "j",
      jobName: "Job",
      jobPrompt: "p",
      schedule: "0 0 8 * * *",
      jobType: "cron",
      startTime: new Date().toISOString(),
      endTime: new Date().toISOString(),
      output:
        "[exit=? killed=? duration=0s]\n[error]\nThis extension ctx is stale after session " +
        "replacement or reload. Do not use a captured pi or command ctx after ctx.newSession().",
      status: "error",
      standalone: true,
    };
    const genuine: RunRecord = {
      ...phantom,
      id: "r2",
      jobId: "k",
      output: "[exit=1 killed=false duration=12s]\n[stderr]\nboom",
    };
    const mentionsStale: RunRecord = {
      ...phantom,
      id: "r3",
      jobId: "m",
      // A real run that merely talks about the error must survive.
      output:
        "[exit=0 killed=false duration=30s]\n[assistant] I investigated why 'extension ctx is stale' appears.",
      status: "success",
    };
    const storage = makeMockStorage(
      [
        cronJob({ id: "j", standalone: true, lastStatus: "error" }),
        cronJob({ id: "k", name: "K", lastStatus: "error" }),
      ],
      [phantom, genuine, mentionsStale]
    );
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    scheduler.start();
    await drain();

    expect(storage._runHistory.map((r) => r.id)).toEqual(["r2", "r3"]);
    // The phantom failure it left on the job is cleared too...
    expect(storage._store.get("j")!.lastStatus).toBeUndefined();
    // ...but a job whose failure was genuine keeps it.
    expect(storage._store.get("k")!.lastStatus).toBe("error");

    (scheduler as any).stop({ reason: "quit" });
  });
});

// ─── reasoning prefill ────────────────────────────────────────────────────────
//
// A job's `prefill` is the opening of the model's chain of thought at fire time
// (pi-mono's response/reasoning prefill). It has to reach every path that starts
// a turn for the job — main session, routed RPC context, dedicated subprocess,
// and the guaranteed retry re-send — and must be absent, not empty, when the job
// carries none.

describe("reasoning prefill", () => {
  const PREFILL = "Before anything else, re-read yesterday's report.";

  it("primes a main-session send with the job's prefill", async () => {
    const job = makeJob({ prefill: PREFILL });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    await executeJob(scheduler, job);

    expect(pi.sendUserMessage).toHaveBeenCalledWith(expect.stringContaining(job.prompt), {
      deliverAs: "followUp",
      prefill: { thinking: PREFILL },
    });
  });

  it("sends no prefill key at all for a job without one", async () => {
    const job = makeJob();
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    await executeJob(scheduler, job);

    const options = pi.sendUserMessage.mock.calls[0]?.[1] as Record<string, unknown>;
    expect(options).toStrictEqual({ deliverAs: "followUp" });
  });

  it("primes a routed context send with the job's prefill", async () => {
    const job = makeJob({ targetContext: "+alice", prefill: PREFILL });
    const storage = makeMockStorage([job]);
    const pi = {
      ...makeMockPi(),
      sendMessageToContext: vi.fn(),
      sendUserMessageToContext: vi.fn(),
    };
    const scheduler = makeScheduler(storage, pi as any);

    await executeJob(scheduler, job);

    expect(pi.sendUserMessageToContext).toHaveBeenCalledWith(
      "+alice",
      expect.stringContaining(job.prompt),
      { deliverAs: "followUp", prefill: { thinking: PREFILL } }
    );
  });

  it("passes --prefill-thinking to a dedicated subprocess, ahead of the prompt", async () => {
    const job = makeJob({ dedicatedContext: true, prefill: PREFILL });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    await (scheduler as any).executeDedicatedJob(job);

    const args = (pi.exec.mock.calls[0] as unknown as [string, string[]])[1];
    const flagIndex = args.indexOf("--prefill-thinking");
    expect(flagIndex).toBeGreaterThanOrEqual(0);
    expect(args[flagIndex + 1]).toBe(PREFILL);
    // The prompt is positional and must stay last, after every flag+value pair.
    expect(args[args.length - 1]).toContain(job.prompt);
  });

  it("omits --prefill-thinking for a dedicated job without a prefill", async () => {
    const job = makeJob({ dedicatedContext: true });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    await (scheduler as any).executeDedicatedJob(job);

    const args = (pi.exec.mock.calls[0] as unknown as [string, string[]])[1];
    expect(args).not.toContain("--prefill-thinking");
  });

  it("re-primes a guaranteed retry that re-sends the prompt", async () => {
    const job = makeJob({ guaranteed: true, prefill: PREFILL });
    const storage = makeMockStorage([job]);
    const pi = makeMockPi();
    const scheduler = makeScheduler(storage, pi);

    // Context tail belongs to another job, so the retry re-sends rather than
    // replaying the last turn.
    (scheduler as any).contextTailJobId = "someone-else";
    (scheduler as any).triggerRetry(job.id);

    expect(pi.retryLastTurn).not.toHaveBeenCalled();
    expect(pi.sendUserMessage).toHaveBeenCalledWith(expect.stringContaining(job.prompt), {
      deliverAs: "followUp",
      prefill: { thinking: PREFILL },
    });
  });
});

describe("command jobs run from the system crontab, not from pi", () => {
  function setup(jobs: CronJob[]) {
    const storage = makeMockStorage(jobs);
    const pi = makeMockPi();
    const crontab = memoryCrontab("0 5 * * * /usr/bin/backup\n");
    const spawnRunner = vi.fn();
    const scheduler = new CronScheduler(storage as any, pi as any, pi.exec as any, crontab, spawnRunner);
    return { storage, pi, crontab, spawnRunner, scheduler };
  }
  const cmd = (overrides: Partial<CronJob> = {}) =>
    makeJob({ id: "cmd", type: "cron", schedule: "0 30 9 * * *", command: true, prompt: "echo hi", ...overrides });

  afterEach(() => {
    delete process.env.PI_SCHEDULE_NOTIFY_COMMAND;
  });

  it("start() installs command jobs in the crontab and never executes them", async () => {
    // A missed recurring tick: an in-pi job would be caught up right now.
    const job = cmd({ type: "interval", schedule: "5m", intervalMs: 5 * 60_000, lastRun: new Date(Date.now() - 3600_000).toISOString() });
    const { pi, crontab, scheduler } = setup([job]);
    scheduler.start();
    await vi.advanceTimersByTimeAsync(10 * 60_000);

    expect(pi.exec).not.toHaveBeenCalled();
    expect(crontab.text).toContain("/usr/bin/backup");
    expect(crontab.text).toContain("cd '/tmp/test-cwd' &&");
    expect(crontab.text).toContain(". 'cmd' >>");
    (scheduler as any).stop({ reason: "quit" });
  });

  it("add/disable/remove keep the crontab in step with storage", () => {
    const { storage, crontab, scheduler } = setup([]);
    const job = cmd();
    storage.addJob(job);
    scheduler.addJob(job);
    expect(crontab.text).toContain("30 9 * * *");

    storage.updateJob(job.id, { schedule: "0 0 8 * * *" });
    scheduler.updateJob(job.id, { ...job, schedule: "0 0 8 * * *" });
    expect(crontab.text).toContain("0 8 * * *");
    expect(crontab.text).not.toContain("30 9 * * *");

    storage.updateJob(job.id, { enabled: false });
    scheduler.updateJob(job.id, { ...job, enabled: false });
    expect(crontab.text).not.toContain("'cmd'");

    storage.updateJob(job.id, { enabled: true });
    scheduler.updateJob(job.id, { ...job, enabled: true });
    storage.removeJob(job.id);
    scheduler.removeJob(job.id);
    expect(crontab.text).toBe("0 5 * * * /usr/bin/backup\n");
  });

  it("reports the next run from the cron expression", () => {
    const { scheduler } = setup([cmd()]);
    const next = scheduler.getNextRun("cmd")!;
    expect(next.getHours()).toBe(9);
    expect(next.getMinutes()).toBe(30);
  });

  it("retry runs it through a detached runner instead of in pi", async () => {
    const { pi, spawnRunner, scheduler } = setup([cmd()]);
    expect(await scheduler.runJobNow("cmd")).toBe("fired");
    expect(spawnRunner).toHaveBeenCalledWith("/tmp/test-cwd", "cmd");
    expect(pi.exec).not.toHaveBeenCalled();
  });

  it("gives jobs from an RPC context the notify hook if they predate it", () => {
    process.env.PI_SCHEDULE_NOTIFY_COMMAND = "notify-signal";
    const { storage, scheduler } = setup([cmd({ targetContext: "+alice" }), cmd({ id: "tui" })]);
    scheduler.start();
    expect(storage._store.get("cmd")!.notifyCommand).toBe("notify-signal");
    expect(storage._store.get("tui")!.notifyCommand).toBeUndefined();
    (scheduler as any).stop({ reason: "quit" });
  });

  it("catches up a missed guaranteed once-job through the runner, and marks a plain one missed", () => {
    const past = new Date(Date.now() - 60 * 60_000).toISOString();
    const { storage, spawnRunner, scheduler } = setup([
      cmd({ id: "g", type: "once", schedule: past, guaranteed: true }),
      cmd({ id: "p", type: "once", schedule: past }),
    ]);
    scheduler.start();
    expect(spawnRunner).toHaveBeenCalledWith("/tmp/test-cwd", "g");
    expect(spawnRunner).not.toHaveBeenCalledWith("/tmp/test-cwd", "p");
    expect(storage._store.get("p")).toMatchObject({ enabled: false, lastStatus: "error" });
    (scheduler as any).stop({ reason: "quit" });
  });
});

// ─── runs in another context session ─────────────────────────────────────────
//
// In RPC mode every chat is a session with its own extension instance, and only
// the scheduler of the one that started last is live. A job for another chat is
// routed there, so its agent events reach a different instance than the sender.
describe("a guaranteed job for another context session", () => {
  const CONTEXT = "+owner";
  // Hours away from the job's 09:30, or its next run falls into the time a test skips.
  beforeEach(() => {
    vi.setSystemTime(new Date(2026, 5, 1, 12));
  });
  const daily = () =>
    makeJob({
      id: "daily",
      type: "cron",
      schedule: "0 30 9 * * *",
      guaranteed: true,
      targetContext: CONTEXT,
      lastRun: new Date(Date.now() - 1000).toISOString(),
      lastStatus: "success",
    });
  const contextPi = (name: string) => ({
    ...makeMockPi(),
    getSessionName: () => name,
    isIdle: () => true,
    sendMessageToContext: vi.fn(),
    sendUserMessageToContext: vi.fn(),
  });
  /** What the target session's agent_end carries for the prompt that was sent. */
  const transcript = (pi: ReturnType<typeof contextPi>, stopReason = "stop") => [
    { role: "user", content: [{ type: "text", text: pi.sendUserMessageToContext.mock.calls.at(-1)![1] }] },
    { role: "assistant", content: [{ type: "text", text: "done" }], stopReason },
  ];

  it("is confirmed by the target session, and not repeated after a restart", async () => {
    const storage = makeMockStorage([daily()]);
    const pi = contextPi("group.family");
    const scheduler = makeScheduler(storage, pi as any);
    await executeJob(scheduler, storage.getJob("daily")!);
    expect(storage.getJob("daily")!.lastStatus).toBe("sent");

    noteContextAgentEnd(CONTEXT, transcript(pi));
    noteContextSettled(CONTEXT);
    expect(storage.getJob("daily")).toMatchObject({ lastStatus: "success", runCount: 1 });
    expect(storage._runHistory).toMatchObject([{ jobId: "daily", status: "success", output: expect.stringContaining("done") }]);

    // Restart: a new process, in which the family group's session starts.
    scheduler.stop();
    __resetSubprocessStateForTests();
    const restarted = contextPi("group.family");
    makeScheduler(storage, restarted as any).start();
    await vi.advanceTimersByTimeAsync(2 * RETRY_MS);
    expect(restarted.sendUserMessage).not.toHaveBeenCalled();
    expect(restarted.sendUserMessageToContext).not.toHaveBeenCalled();
  });

  it("goes to its own context again when it is retried", async () => {
    const storage = makeMockStorage([{ ...daily(), lastStatus: "sent" }]);
    const pi = contextPi("group.family");
    makeScheduler(storage, pi as any).start();
    await vi.advanceTimersByTimeAsync(RETRY_MS);

    expect(pi.sendUserMessageToContext).toHaveBeenCalledTimes(1);
    expect(pi.sendUserMessageToContext.mock.calls[0][0]).toBe(CONTEXT);
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
    expect(pi.sendMessage).not.toHaveBeenCalled();
    expect(pi.retryLastTurn).not.toHaveBeenCalled();
  });

  it("is retried there after a model error, also when it was the last job sent", async () => {
    const storage = makeMockStorage([daily()]);
    const pi = contextPi("group.family");
    const scheduler = makeScheduler(storage, pi as any);
    scheduler.start();
    await executeJob(scheduler, storage.getJob("daily")!);
    noteContextAgentEnd(CONTEXT, transcript(pi, "error"));
    noteContextSettled(CONTEXT);
    expect(storage.getJob("daily")!.lastStatus).toBe("error");

    await vi.advanceTimersByTimeAsync(RETRY_MS);
    expect(pi.sendUserMessageToContext).toHaveBeenCalledTimes(2);
    expect(pi.retryLastTurn).not.toHaveBeenCalled();
    expect(pi.sendUserMessage).not.toHaveBeenCalled();
  });

  it("is judged by the last loop when pi itself retried the model", async () => {
    const storage = makeMockStorage([daily()]);
    const pi = contextPi("group.family");
    await executeJob(makeScheduler(storage, pi as any), storage.getJob("daily")!);
    noteContextAgentEnd(CONTEXT, transcript(pi, "error"));
    noteContextAgentEnd(CONTEXT, [{ role: "assistant", content: [], stopReason: "stop" }]);
    noteContextSettled(CONTEXT);
    expect(storage.getJob("daily")!.lastStatus).toBe("success");
  });

  it("is not sent twice when the run itself starts the target session", async () => {
    const storage = makeMockStorage([daily()]);
    const sender = contextPi("group.family");
    const scheduler = makeScheduler(storage, sender as any);
    scheduler.start();
    await executeJob(scheduler, storage.getJob("daily")!);

    // The owner's session comes up and its scheduler takes over mid-run.
    const owner = contextPi(CONTEXT);
    makeScheduler(storage, owner as any).start();
    await vi.advanceTimersByTimeAsync(2 * RETRY_MS);
    expect(owner.sendUserMessage).not.toHaveBeenCalled();

    noteContextAgentEnd(CONTEXT, transcript(sender));
    noteContextSettled(CONTEXT);
    expect(storage.getJob("daily")!.lastStatus).toBe("success");
  });

  it("is not confirmed by turns in other sessions, or by other turns in its own", async () => {
    const storage = makeMockStorage([daily()]);
    const pi = contextPi("group.family");
    const scheduler = makeScheduler(storage, pi as any);
    await executeJob(scheduler, storage.getJob("daily")!);
    const chatter = [
      { role: "user", content: "hello" },
      { role: "assistant", content: [], stopReason: "stop" },
    ];
    // A message in the sender's session, then one in the target's.
    scheduler.notifyAgentStart();
    scheduler.notifyAgentEnd(chatter);
    scheduler.notifyAgentSettled();
    noteContextAgentEnd("group.family", chatter);
    noteContextSettled("group.family");
    noteContextAgentEnd(CONTEXT, chatter);
    noteContextSettled(CONTEXT);
    expect(storage.getJob("daily")!.lastStatus).toBe("sent");
  });

  it("is retried when the target session never reports back", async () => {
    const storage = makeMockStorage([daily()]);
    const pi = contextPi("group.family");
    const scheduler = makeScheduler(storage, pi as any);
    scheduler.start();
    await executeJob(scheduler, storage.getJob("daily")!);
    await vi.advanceTimersByTimeAsync(119 * 60_000);
    expect(pi.sendUserMessageToContext).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(3 * 60_000 + RETRY_MS);
    expect(pi.sendUserMessageToContext).toHaveBeenCalledTimes(2);
  });

  it("runs in our own session where there are no context sessions to route to", async () => {
    const storage = makeMockStorage([daily()]);
    const pi = contextPi("terminal");
    const scheduler = makeScheduler(storage, pi as any);
    scheduler.hasContextSessions = false;
    await executeJob(scheduler, storage.getJob("daily")!);
    expect(pi.sendUserMessage).toHaveBeenCalledTimes(1);
    expect(pi.sendUserMessageToContext).not.toHaveBeenCalled();
  });
});

describe("one-time jobs further away than a timeout can be", () => {
  const DAY = 86_400_000;
  // Two full steps and a rest.
  const far = () => makeJob({ schedule: new Date(Date.now() + 60 * DAY).toISOString() });

  it("fire at their time and not at once", async () => {
    const storage = makeMockStorage([far()]);
    const scheduler = makeScheduler(storage, makeMockPi());
    const run = vi.spyOn(scheduler as any, "executeJobIfLeader").mockResolvedValue(undefined);
    (scheduler as any).scheduleJob(storage.getAllJobs()[0]);
    await vi.advanceTimersByTimeAsync(60 * DAY - 1000);
    expect(run).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(2000);
    expect(run).toHaveBeenCalledTimes(1);
  });

  it("do not fire when removed after the first step", async () => {
    const storage = makeMockStorage([far()]);
    const scheduler = makeScheduler(storage, makeMockPi());
    const run = vi.spyOn(scheduler as any, "executeJobIfLeader").mockResolvedValue(undefined);
    const [job] = storage.getAllJobs();
    (scheduler as any).scheduleJob(job);
    await vi.advanceTimersByTimeAsync(30 * DAY);
    scheduler.removeJob(job!.id);
    await vi.advanceTimersByTimeAsync(40 * DAY);
    expect(run).not.toHaveBeenCalled();
  });
});
