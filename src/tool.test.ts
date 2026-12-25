import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import { createCronTool } from "./tool.js";
import type { CronJob } from "./types.js";

// ─── Helpers ─────────────────────────────────────────────────────────────────

function makeStorage(jobs: CronJob[] = []) {
  const jobMap = new Map(jobs.map((j) => [j.id, j]));
  return {
    getAllJobs: () => [...jobMap.values()],
    getJob: (id: string) => jobMap.get(id),
    addJob: vi.fn((job: CronJob) => {
      jobMap.set(job.id, job);
    }),
    removeJob: vi.fn((id: string) => jobMap.delete(id)),
    updateJob: vi.fn((id: string, updates: Partial<CronJob>) => {
      const existing = jobMap.get(id);
      if (!existing) return false;
      jobMap.set(id, { ...existing, ...updates });
      return true;
    }),
    hasJobWithName: vi.fn(() => false),
    getPiDir: () => "/tmp/test",
    getStorePath: () => "/tmp/test/schedule-prompts.json",
    load: vi.fn(),
    save: vi.fn(),
  };
}

function makeScheduler() {
  return {
    addJob: vi.fn(),
    removeJob: vi.fn(),
    updateJob: vi.fn(),
    getNextRun: vi.fn((_id: string): Date | null => null),
  };
}

function makeCtx() {
  return {
    sessionManager: {
      getEntries: () => [],
    },
  };
}

async function exec(storage: ReturnType<typeof makeStorage>, scheduler: ReturnType<typeof makeScheduler>, params: any) {
  const tool = createCronTool(() => storage as any, () => scheduler as any);
  return tool.execute("call-id", params, null as any, null as any, makeCtx() as any);
}

async function execWithContext(
  storage: ReturnType<typeof makeStorage>,
  scheduler: ReturnType<typeof makeScheduler>,
  params: any,
  ctxContext: string | undefined
) {
  const tool = createCronTool(() => storage as any, () => scheduler as any);
  const ctx = { ...makeCtx(), context: ctxContext };
  return tool.execute("call-id", params, null as any, null as any, ctx as any);
}

function makeIntervalJob(overrides: Partial<CronJob> = {}): CronJob {
  return {
    id: "job-1",
    name: "my-job",
    schedule: "5m",
    prompt: "do something",
    enabled: true,
    type: "interval",
    intervalMs: 300_000,
    createdAt: new Date().toISOString(),
    runCount: 0,
    ...overrides,
  };
}

// ─── add: once type ──────────────────────────────────────────────────────────

describe("add action – once type", () => {
  it("converts relative time (+10s) to ISO timestamp and stores type: once", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    const before = Date.now();
    await exec(storage, scheduler, {
      action: "add",
      schedule: "+10s",
      prompt: "one-time test",
      jobType: "once",
    });
    const after = Date.now();

    expect(storage.addJob).toHaveBeenCalledTimes(1);
    const job = (storage.addJob as ReturnType<typeof vi.fn>).mock.calls[0][0];
    expect(job.type).toBe("once");
    // schedule must have been converted from "+10s" to an ISO string
    expect(job.schedule).toMatch(/^\d{4}-\d{2}-\d{2}T/);
    // …and land approximately 10 seconds from now
    const scheduled = new Date(job.schedule).getTime();
    expect(scheduled).toBeGreaterThanOrEqual(before + 9_000);
    expect(scheduled).toBeLessThanOrEqual(after + 11_000);
  });

  it("accepts a future ISO timestamp and preserves it verbatim", async () => {
    const futureDate = new Date(Date.now() + 60_000).toISOString();
    const storage = makeStorage();
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "add",
      schedule: futureDate,
      prompt: "one-time ISO test",
      jobType: "once",
    });

    const job = (storage.addJob as ReturnType<typeof vi.fn>).mock.calls[0][0];
    expect(job.type).toBe("once");
    expect(job.schedule).toBe(futureDate);
  });

  it("rejects a past ISO timestamp with an error, does not create a job", async () => {
    const pastDate = new Date(Date.now() - 60_000).toISOString();
    const storage = makeStorage();
    const scheduler = makeScheduler();

    const result = await exec(storage, scheduler, {
      action: "add",
      schedule: pastDate,
      prompt: "past test",
      jobType: "once",
    });

    const text = result.content.map((c: any) => c.text).join("\n");
    expect(text).toContain("✗");
    expect(text).toContain("past");
    expect(storage.addJob).not.toHaveBeenCalled();
  });

  it("defaults to type: cron when type param is omitted", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "add",
      schedule: "0 * * * * *",
      prompt: "cron test",
      // type deliberately omitted
    });

    const job = (storage.addJob as ReturnType<typeof vi.fn>).mock.calls[0][0];
    expect(job.type).toBe("cron");
  });
});

// ─── add: guaranteed flag storage ────────────────────────────────────────────

describe("add action – guaranteed flag", () => {
  it("stores guaranteed: true when provided", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "add",
      schedule: "5m",
      prompt: "test",
      jobType: "interval",
      guaranteed: true,
    });

    expect(storage.addJob).toHaveBeenCalledWith(
      expect.objectContaining({ guaranteed: true })
    );
  });

  it("defaults guaranteed to false when not provided", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "add",
      schedule: "5m",
      prompt: "test",
      jobType: "interval",
    });

    expect(storage.addJob).toHaveBeenCalledWith(
      expect.objectContaining({ guaranteed: false })
    );
  });

  it("stores guaranteed: false when explicitly provided", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "add",
      schedule: "5m",
      prompt: "test",
      jobType: "interval",
      guaranteed: false,
    });

    expect(storage.addJob).toHaveBeenCalledWith(
      expect.objectContaining({ guaranteed: false })
    );
  });

  it("passes guaranteed job through to scheduler.addJob", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "add",
      schedule: "5m",
      prompt: "test",
      jobType: "interval",
      guaranteed: true,
    });

    expect(scheduler.addJob).toHaveBeenCalledWith(
      expect.objectContaining({ guaranteed: true })
    );
  });
});

// ─── update: jobType change ───────────────────────────────────────────────────

describe("update action – changing jobType", () => {
  it("converts a cron job to once with an ISO timestamp", async () => {
    const futureDate = new Date(Date.now() + 60_000).toISOString();
    const job = makeIntervalJob({ id: "j1", type: "cron", schedule: "* * * * * *", intervalMs: undefined });
    const storage = makeStorage([job]);
    const scheduler = makeScheduler();

    const result = await exec(storage, scheduler, {
      action: "update",
      jobId: "j1",
      jobType: "once",
      schedule: futureDate,
    });

    expect((result.content[0] as any).text).toContain("✓");
    expect(storage.updateJob).toHaveBeenCalledWith(
      "j1",
      expect.objectContaining({ type: "once", schedule: futureDate })
    );
  });

  it("converts a cron job to once with a relative time (+7m)", async () => {
    const job = makeIntervalJob({ id: "j2", type: "cron", schedule: "* * * * * *", intervalMs: undefined });
    const storage = makeStorage([job]);
    const scheduler = makeScheduler();

    const before = Date.now();
    const result = await exec(storage, scheduler, {
      action: "update",
      jobId: "j2",
      jobType: "once",
      schedule: "+7m",
    });
    const after = Date.now();

    expect((result.content[0] as any).text).toContain("✓");
    const updateArg = (storage.updateJob as ReturnType<typeof vi.fn>).mock.calls[0][1];
    expect(updateArg.type).toBe("once");
    expect(updateArg.schedule).toMatch(/^\d{4}-\d{2}-\d{2}T/);
    const scheduled = new Date(updateArg.schedule).getTime();
    expect(scheduled).toBeGreaterThanOrEqual(before + 6 * 60_000);
    expect(scheduled).toBeLessThanOrEqual(after + 8 * 60_000);
  });

  it("clears intervalMs when converting from interval to once", async () => {
    const job = makeIntervalJob({ id: "j3", guaranteed: false });
    const storage = makeStorage([job]);
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "update",
      jobId: "j3",
      jobType: "once",
      schedule: new Date(Date.now() + 60_000).toISOString(),
    });

    const updateArg = (storage.updateJob as ReturnType<typeof vi.fn>).mock.calls[0][1];
    expect(updateArg.intervalMs).toBeUndefined();
  });

  it("fails if the new jobType is once but schedule is a cron expression", async () => {
    const job = makeIntervalJob({ id: "j4", type: "cron", schedule: "* * * * * *", intervalMs: undefined });
    const storage = makeStorage([job]);
    const scheduler = makeScheduler();

    const result = await exec(storage, scheduler, {
      action: "update",
      jobId: "j4",
      jobType: "once",
      schedule: "* * * * * *",
    });

    // "* * * * * *" is not a valid ISO timestamp or relative time
    expect((result.content[0] as any).text).toContain("✗");
    expect(storage.updateJob).not.toHaveBeenCalled();
  });
});

// ─── update: guaranteed flag ──────────────────────────────────────────────────

describe("update action – guaranteed flag", () => {
  it("can flip guaranteed from false to true", async () => {
    const storage = makeStorage([makeIntervalJob({ guaranteed: false })]);
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "update",
      jobId: "job-1",
      guaranteed: true,
    });

    expect(storage.updateJob).toHaveBeenCalledWith(
      "job-1",
      expect.objectContaining({ guaranteed: true })
    );
  });

  it("can flip guaranteed from true to false", async () => {
    const storage = makeStorage([makeIntervalJob({ guaranteed: true })]);
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "update",
      jobId: "job-1",
      guaranteed: false,
    });

    expect(storage.updateJob).toHaveBeenCalledWith(
      "job-1",
      expect.objectContaining({ guaranteed: false })
    );
  });

  it("does not touch guaranteed when not included in update params", async () => {
    const storage = makeStorage([makeIntervalJob({ guaranteed: true })]);
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "update",
      jobId: "job-1",
      prompt: "new prompt",
    });

    const updateArg = (storage.updateJob as ReturnType<typeof vi.fn>).mock.calls[0][1];
    expect(updateArg).not.toHaveProperty("guaranteed");
  });
});

// ─── list: guaranteed display in text output ──────────────────────────────────

describe("list action – guaranteed display", () => {
  it('shows "Guaranteed: yes" for a guaranteed job', async () => {
    const storage = makeStorage([
      makeIntervalJob({ guaranteed: true }),
    ]);
    const scheduler = makeScheduler();

    const result = await exec(storage, scheduler, { action: "list" });

    const text = result.content.map((c: any) => c.text).join("\n");
    expect(text).toContain("Guaranteed: yes");
  });

  it('shows "Guaranteed: no" for a non-guaranteed job', async () => {
    const storage = makeStorage([
      makeIntervalJob({ guaranteed: false }),
    ]);
    const scheduler = makeScheduler();

    const result = await exec(storage, scheduler, { action: "list" });

    const text = result.content.map((c: any) => c.text).join("\n");
    expect(text).toContain("Guaranteed: no");
  });

  it('shows "Guaranteed: no" for a legacy job with no guaranteed field', async () => {
    const job = makeIntervalJob();
    delete (job as any).guaranteed;
    const storage = makeStorage([job]);
    const scheduler = makeScheduler();

    const result = await exec(storage, scheduler, { action: "list" });

    const text = result.content.map((c: any) => c.text).join("\n");
    expect(text).toContain("Guaranteed: no");
  });
});

// ─── add: targetContext capture ───────────────────────────────────────────────

describe("add action – targetContext capture", () => {
  it("stores ctx.context as targetContext when context is present", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    await execWithContext(storage, scheduler, {
      action: "add",
      schedule: "*/5 * * * * *",
      prompt: "remind me",
    }, "+81001234567");

    expect(storage.addJob).toHaveBeenCalledWith(
      expect.objectContaining({ targetContext: "+81001234567" })
    );
  });

  it("stores undefined targetContext when ctx.context is undefined", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    await execWithContext(storage, scheduler, {
      action: "add",
      schedule: "*/5 * * * * *",
      prompt: "remind me",
    }, undefined);

    expect(storage.addJob).toHaveBeenCalledWith(
      expect.objectContaining({ targetContext: undefined })
    );
  });

  it("stores undefined targetContext when exec is called without ctx (legacy path)", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "add",
      schedule: "*/5 * * * * *",
      prompt: "remind me",
    });

    expect(storage.addJob).toHaveBeenCalledWith(
      expect.objectContaining({ targetContext: undefined })
    );
  });
});

// ─── reasoning prefill ───────────────────────────────────────────────────────

describe("prefill parameter", () => {
  const PREFILL = "First check whether the migration already ran.";

  it("stores a trimmed prefill on add", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "add",
      schedule: "*/5 * * * * *",
      prompt: "check the migration",
      prefill: `  ${PREFILL}\n`,
    });

    expect(storage.addJob).toHaveBeenCalledWith(expect.objectContaining({ prefill: PREFILL }));
  });

  it("stores undefined for an omitted or blank prefill", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    await exec(storage, scheduler, {
      action: "add",
      schedule: "*/5 * * * * *",
      prompt: "check the migration",
      prefill: "   ",
    });

    expect(storage.addJob).toHaveBeenCalledWith(expect.objectContaining({ prefill: undefined }));
  });

  it("rejects a prefill on a command job — no model runs, so nothing to prime", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    const result: any = await exec(storage, scheduler, {
      action: "add",
      schedule: "*/5 * * * * *",
      prompt: "echo hi",
      command: true,
      prefill: PREFILL,
    });

    expect(result.details.error).toContain("prefill");
    expect(storage.addJob).not.toHaveBeenCalled();
  });

  it("reports the prefill in the add confirmation", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    const result: any = await exec(storage, scheduler, {
      action: "add",
      schedule: "*/5 * * * * *",
      prompt: "check the migration",
      prefill: PREFILL,
    });

    expect(result.content[0].text).toContain(`Reasoning prefill: ${PREFILL}`);
  });

  it("sets a prefill on update", async () => {
    const storage = makeStorage([makeIntervalJob()]);
    const scheduler = makeScheduler();

    await exec(storage, scheduler, { action: "update", jobId: "job-1", prefill: PREFILL });

    expect(storage.updateJob).toHaveBeenCalledWith("job-1", expect.objectContaining({ prefill: PREFILL }));
  });

  it("clears a prefill on update with an empty string", async () => {
    const storage = makeStorage([makeIntervalJob({ prefill: PREFILL })]);
    const scheduler = makeScheduler();

    await exec(storage, scheduler, { action: "update", jobId: "job-1", prefill: "" });

    expect(storage.updateJob).toHaveBeenCalledWith("job-1", expect.objectContaining({ prefill: undefined }));
  });

  it("leaves an existing prefill alone when update omits the parameter", async () => {
    const storage = makeStorage([makeIntervalJob({ prefill: PREFILL })]);
    const scheduler = makeScheduler();

    await exec(storage, scheduler, { action: "update", jobId: "job-1", name: "renamed" });

    const updates = (storage.updateJob as any).mock.calls[0][1];
    expect("prefill" in updates).toBe(false);
  });

  it("rejects switching a primed job to command mode", async () => {
    const storage = makeStorage([makeIntervalJob({ prefill: PREFILL })]);
    const scheduler = makeScheduler();

    const result: any = await exec(storage, scheduler, {
      action: "update",
      jobId: "job-1",
      command: true,
    });

    expect(result.details.error).toContain("prefill");
    expect(storage.updateJob).not.toHaveBeenCalled();
  });

  it("allows switching to command mode when the same call clears the prefill", async () => {
    const storage = makeStorage([makeIntervalJob({ prefill: PREFILL })]);
    const scheduler = makeScheduler();

    const result: any = await exec(storage, scheduler, {
      action: "update",
      jobId: "job-1",
      command: true,
      prefill: "",
    });

    expect(result.details.error).toBeUndefined();
    expect(storage.updateJob).toHaveBeenCalledWith(
      "job-1",
      expect.objectContaining({ command: true, prefill: undefined })
    );
  });
});

describe("command jobs (system crontab)", () => {
  afterEach(() => {
    delete process.env.PI_SCHEDULE_NOTIFY_COMMAND;
  });

  it("rejects a schedule the system crontab can't run, before storing anything", async () => {
    const storage = makeStorage();
    const scheduler = makeScheduler();

    for (const params of [
      { schedule: "*/10 * * * * *" },
      { schedule: "30s", jobType: "interval" },
    ]) {
      const result: any = await exec(storage, scheduler, { action: "add", prompt: "echo hi", command: true, ...params });
      expect(result.details.error).toContain("minute resolution");
    }
    expect(storage.addJob).not.toHaveBeenCalled();
  });

  it("still accepts sub-minute schedules for agent jobs", async () => {
    const storage = makeStorage();
    const result: any = await exec(storage, makeScheduler(), { action: "add", schedule: "*/10 * * * * *", prompt: "hi" });
    expect(result.details.error).toBeUndefined();
  });

  it("captures the notify hook and the originating chat when a command job is created", async () => {
    process.env.PI_SCHEDULE_NOTIFY_COMMAND = "node /srv/signal/scheduled-notify.js";
    const storage = makeStorage();
    await execWithContext(
      storage,
      makeScheduler(),
      { action: "add", schedule: "0 30 9 * * *", prompt: "echo standup", command: true },
      "group-abc"
    );
    expect(storage.addJob).toHaveBeenCalledWith(
      expect.objectContaining({
        command: true,
        targetContext: "group-abc",
        notifyCommand: "node /srv/signal/scheduled-notify.js",
      })
    );
  });

  it("does not attach the hook to agent jobs", async () => {
    process.env.PI_SCHEDULE_NOTIFY_COMMAND = "hook";
    const storage = makeStorage();
    await exec(storage, makeScheduler(), { action: "add", schedule: "0 30 9 * * *", prompt: "hi" });
    expect(storage.addJob).toHaveBeenCalledWith(expect.objectContaining({ notifyCommand: undefined }));
  });

  it("rejects switching a job with a sub-minute schedule to command mode", async () => {
    const storage = makeStorage([makeIntervalJob({ schedule: "30s", intervalMs: 30_000 })]);
    const result: any = await exec(storage, makeScheduler(), { action: "update", jobId: "job-1", command: true });
    expect(result.details.error).toContain("minute resolution");
    expect(storage.updateJob).not.toHaveBeenCalled();
  });
});

describe("schedule change results", () => {
  it("reports the newly computed run and stored prompt after a partial update", async () => {
    const job = makeIntervalJob({ nextRun: "2025-01-01T00:00:00Z", targetContext: "+123" });
    const scheduler = makeScheduler();
    const next = new Date("2027-01-01T00:00:00Z");
    scheduler.getNextRun.mockReturnValue(next);
    const result = await exec(makeStorage([job]), scheduler, { action: "update", jobId: job.id, schedule: "1h" });
    expect(result.details.jobs).toEqual([{ ...job, intervalMs: 3600000, schedule: "1h", nextRun: next.toISOString() }]);
  });

  it("returns the removed job with its owning chat and no next run", async () => {
    const job = makeIntervalJob({ targetContext: "groupKey", nextRun: "2027-01-01T00:00:00Z" });
    const storage = makeStorage([job]);
    const result = await exec(storage, makeScheduler(), { action: "remove", jobId: job.id });
    expect(storage.getJob(job.id)).toBeUndefined();
    expect(result.details.jobs).toEqual([{ ...job, nextRun: undefined }]);
  });
});

describe("cron schedules with a fixed date", () => {
  const text = async (params: any, jobs: CronJob[] = []) =>
    ((await exec(makeStorage(jobs), makeScheduler(), params)).content[0] as { text: string }).text;
  const add = (schedule: string, jobType?: string) => text({ action: "add", schedule, prompt: "call", jobType });

  it.each(["0 0 9 21 12 *", "0 45 9 21 DEC ?"])("says that %s repeats every year", async (schedule) => {
    expect(await add(schedule)).toContain("EVERY YEAR");
  });

  it.each(["0 0 20 * * 2", "0 0 9 1 * *", "0 0 9 1 1,7 *", "0 0 9 * 12 *"])("says nothing for %s", async (schedule) => {
    expect(await add(schedule)).not.toContain("EVERY YEAR");
  });

  it("says nothing for a one-time job", async () => {
    expect(await add("2099-12-21T09:00:00+09:00", "once")).not.toContain("EVERY YEAR");
  });

  it("says it when an update sets such a schedule, and not once the job is one-time", async () => {
    const job = makeIntervalJob({ type: "cron", schedule: "0 0 9 * * *", intervalMs: undefined });
    expect(await text({ action: "update", jobId: job.id, schedule: "0 0 9 21 12 *" }, [job])).toContain("EVERY YEAR");
    const yearly = { ...job, schedule: "0 0 9 21 12 *" };
    const once = { action: "update", jobId: job.id, jobType: "once", schedule: "2099-12-21T09:00:00+09:00" };
    expect(await text(once, [yearly])).not.toContain("EVERY YEAR");
  });
});
