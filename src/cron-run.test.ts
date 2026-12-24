import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { runCronJob, type NotifyFn, type CronRunDeps } from "./cron-run.js";
import { memoryCrontab, renderCronBlock, type RunnerInvocation } from "./cron.js";
import { CronStorage } from "./storage.js";
import type { CronJob } from "./types.js";

const INV: RunnerInvocation = { node: "node", runner: "/src/cron-run.ts", pathEnv: "/usr/bin" };

let dir: string;
let storage: CronStorage;

beforeEach(() => {
  vi.stubEnv("PI_SCHEDULE_FAILURE_COMMAND", "");
  vi.stubEnv("PI_SCHEDULE_MAX_ATTEMPTS", "");
  dir = fs.mkdtempSync(path.join(os.tmpdir(), "cron-run-test-"));
  storage = new CronStorage(dir);
});
afterEach(() => {
  vi.unstubAllEnvs();
  fs.rmSync(dir, { recursive: true, force: true });
});

function job(overrides: Partial<CronJob> = {}): CronJob {
  return {
    id: "j1",
    name: "reminder",
    schedule: "0 30 9 * * *",
    prompt: "echo hi",
    enabled: true,
    type: "cron",
    createdAt: new Date(2026, 0, 1).toISOString(),
    runCount: 0,
    command: true,
    targetContext: "group-abc",
    notifyCommand: "deliver-it",
    ...overrides,
  };
}

function deps(overrides: Partial<CronRunDeps> = {}) {
  const crontab = memoryCrontab();
  const exec = vi.fn(async () => ({ stdout: "water the fish\n", stderr: "", code: 0, killed: false }));
  const notify = vi.fn<NotifyFn>(async () => 0);
  const sleep = vi.fn(async () => {});
  return {
    crontab,
    exec,
    notify,
    sleep,
    all: {
      crontab,
      exec: exec as any,
      notify,
      sleep,
      invocation: INV,
      isPidAlive: () => false,
      log: () => {},
      ...overrides,
    } satisfies CronRunDeps,
  };
}

describe("runCronJob", () => {
  it("runs the command in the workspace, records the run, and hands output to the notify hook", async () => {
    storage.addJob(job());
    const d = deps();
    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("success");

    expect(d.exec).toHaveBeenCalledWith("bash", ["-c", "echo hi"], expect.objectContaining({ cwd: dir }));
    const after = storage.getJob("j1")!;
    expect(after).toMatchObject({ lastStatus: "success", runCount: 1 });
    expect(after.runnerPid).toBeUndefined();
    expect(after.nextRun).toBeDefined();
    expect(storage.getRunHistory()).toHaveLength(1);
    expect(storage.getRunHistory()[0].output).toContain("water the fish");

    expect(d.notify).toHaveBeenCalledWith(
      "deliver-it",
      expect.objectContaining({ context: "group-abc", jobName: "reminder", status: "success", stdout: "water the fish" })
    );
  });

  it("keeps a silent success silent", async () => {
    storage.addJob(job());
    const d = deps();
    d.exec.mockResolvedValue({ stdout: "", stderr: "", code: 0, killed: false });
    await runCronJob(dir, "j1", {}, d.all);
    expect(d.notify).not.toHaveBeenCalled();
    expect(storage.getRunHistory()).toHaveLength(1);
  });

  it("reports a failure even with no output", async () => {
    storage.addJob(job());
    const d = deps();
    d.exec.mockResolvedValue({ stdout: "", stderr: "", code: 3, killed: false });
    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("error");
    expect(d.notify).toHaveBeenCalledWith("deliver-it", expect.objectContaining({ status: "error", exitCode: 3, event: "failed", attempt: 1, maxAttempts: 1, willRetry: false }));
  });

  it("treats a command killed from outside as a failure and names the signal", async () => {
    storage.addJob(job({ prompt: "echo partial; kill -9 $$" }));
    const d = deps({ exec: undefined }); // the real exec
    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("error");
    expect(storage.getJob("j1")).toMatchObject({ lastStatus: "error" });
    expect(storage.getRunHistory()[0].output).toContain("[exit=137 killed=false");
    expect(d.notify).toHaveBeenCalledWith(
      "deliver-it",
      expect.objectContaining({
        event: "failed",
        exitCode: 137,
        stdout: "partial",
        stderr: "[command was killed by SIGKILL]",
      })
    );
  });

  it("retries a guaranteed once-job that was killed from outside instead of dropping it", async () => {
    storage.addJob(job({ type: "once", schedule: new Date().toISOString(), guaranteed: true }));
    const d = deps();
    d.exec.mockResolvedValueOnce({ stdout: "", stderr: "", code: 0, killed: false, signal: "SIGTERM" } as any);
    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("success");
    expect(d.exec).toHaveBeenCalledTimes(2);
    expect(d.notify).toHaveBeenCalledWith("deliver-it", expect.objectContaining({ event: "failed", willRetry: true }));
  });

  it("asks for the whole process group to be stopped on a timeout", async () => {
    storage.addJob(job());
    const d = deps();
    await runCronJob(dir, "j1", {}, d.all);
    expect(d.exec).toHaveBeenCalledWith("bash", expect.anything(), expect.objectContaining({ killGroup: true }));
  });

  it("removes a finished once-job and its crontab entry", async () => {
    const at = new Date(Date.now() + 60_000);
    storage.addJob(job({ type: "once", schedule: at.toISOString() }));
    storage.addJob(job({ id: "keep", name: "keep" }));
    const d = deps({ now: () => new Date(Math.ceil(at.getTime() / 60_000) * 60_000) });
    d.crontab.write(renderCronBlock(dir, storage.getAllJobs(), INV).block + "\n");

    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("success");
    expect(storage.getJob("j1")).toBeUndefined();
    expect(d.crontab.text).not.toContain("'j1'");
    expect(d.crontab.text).toContain("'keep'");
  });

  it("drops the crontab entry of a job that is gone or disabled", async () => {
    storage.addJob(job({ id: "off", enabled: false }));
    const d = deps();
    d.crontab.write(renderCronBlock(dir, [job({ id: "off" }), job({ id: "gone" })], INV).block + "\n");

    expect(await runCronJob(dir, "gone", {}, d.all)).toBe("stale");
    expect(await runCronJob(dir, "off", {}, d.all)).toBe("stale");
    expect(d.exec).not.toHaveBeenCalled();
    expect(d.crontab.text.trim()).toBe("");
  });

  it("runs a disabled job when asked explicitly (--now)", async () => {
    storage.addJob(job({ enabled: false }));
    const d = deps();
    expect(await runCronJob(dir, "j1", { force: true }, d.all)).toBe("success");
  });

  it("skips a fire while another runner holds the job", async () => {
    storage.addJob(job({ runnerPid: 4242 }));
    const d = deps({ isPidAlive: (pid) => pid === 4242 });
    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("busy");
    expect(d.exec).not.toHaveBeenCalled();
  });

  it("ignores a gated fire that comes before the interval has elapsed", async () => {
    const last = new Date(2026, 0, 1, 12, 0, 0);
    storage.addJob(job({ type: "interval", schedule: "7m", intervalMs: 7 * 60_000, lastRun: last.toISOString() }));
    const d = deps({ now: () => new Date(last.getTime() + 3 * 60_000) });
    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("not-due");
    expect(d.exec).not.toHaveBeenCalled();
  });

  it("marks a non-guaranteed once-job missed when its entry fires a year late", async () => {
    const at = new Date(2025, 5, 7, 14, 3, 0);
    storage.addJob(job({ type: "once", schedule: at.toISOString(), notifyCommand: undefined }));
    const d = deps({ failureCommand: "fallback", now: () => new Date(2026, 5, 7, 14, 3, 0) });
    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("missed");
    expect(d.exec).not.toHaveBeenCalled();
    expect(d.notify.mock.calls).toEqual([["fallback", expect.objectContaining({ event: "missed", schedule: at.toISOString(), cwd: dir })]]);
    expect(storage.getJob("j1")).toMatchObject({ enabled: false, lastStatus: "error" });
  });

  it("retries a guaranteed job every 10 minutes until it succeeds, holding the job meanwhile", async () => {
    storage.addJob(job({ guaranteed: true }));
    const d = deps();
    d.exec
      .mockResolvedValueOnce({ stdout: "", stderr: "boom", code: 1, killed: false })
      .mockResolvedValueOnce({ stdout: "", stderr: "boom", code: 1, killed: false })
      .mockResolvedValue({ stdout: "ok", stderr: "", code: 0, killed: false });
    const held: Array<number | undefined> = [];
    d.sleep.mockImplementation(async () => {
      held.push(storage.getJob("j1")!.runnerPid);
    });

    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("success");
    expect(d.exec).toHaveBeenCalledTimes(3);
    expect(d.sleep).toHaveBeenCalledWith(10 * 60 * 1000);
    expect(held).toEqual([process.pid, process.pid]);
    expect(storage.getJob("j1")).toMatchObject({ lastStatus: "success", runCount: 3 });
    expect(storage.getJob("j1")!.runnerPid).toBeUndefined();
  });

  const failed = { stdout: "", stderr: "boom", code: 1, killed: false };

  it.each([undefined, "deliver-it"])("reports only the first and final failure with job hook %s", async (notifyCommand) => {
    storage.addJob(job({ guaranteed: true, notifyCommand }));
    vi.stubEnv("PI_SCHEDULE_FAILURE_COMMAND", "fallback");
    const d = deps();
    d.exec.mockResolvedValue(failed);
    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("error");
    expect(d.notify.mock.calls).toEqual([
      [notifyCommand ?? "fallback", expect.objectContaining({
        event: "failed", attempt: 1, maxAttempts: 6, willRetry: true, retryInMs: 600_000, cwd: dir,
      })],
      [notifyCommand ?? "fallback", expect.objectContaining({
        event: "gave-up", attempt: 6, maxAttempts: 6, willRetry: false, cwd: dir,
      })],
    ]);
    expect(storage.getJob("j1")).toMatchObject({ enabled: true, runCount: 6, lastStatus: "error" });
    expect(storage.getJob("j1")?.runnerPid).toBeUndefined();
    expect(d.sleep).toHaveBeenCalledTimes(5);
  });

  it.each([undefined, "deliver-it"])("reports recovery on the second attempt with job hook %s", async (notifyCommand) => {
    storage.addJob(job({ guaranteed: true, notifyCommand }));
    const d = deps({ failureCommand: "fallback" });
    d.exec.mockResolvedValueOnce(failed);
    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("success");
    expect(d.notify.mock.calls).toEqual([
      [notifyCommand ?? "fallback", expect.objectContaining({ event: "failed" })],
      [notifyCommand ?? "fallback", expect.objectContaining({
        event: "recovered", attempt: 2, status: "success", stdout: "water the fish",
      })],
    ]);
  });

  it("disables an exhausted once-job and removes its crontab entry", async () => {
    vi.stubEnv("PI_SCHEDULE_MAX_ATTEMPTS", "2");
    storage.addJob(job({ guaranteed: true, type: "once", schedule: new Date().toISOString() }));
    const d = deps();
    d.crontab.write(renderCronBlock(dir, storage.getAllJobs(), INV).block);
    expect(d.crontab.text).toContain("'j1'");
    d.exec.mockResolvedValue(failed);
    expect(await runCronJob(dir, "j1", { force: true }, d.all)).toBe("error");
    expect(storage.getJob("j1")).toMatchObject({ enabled: false, lastStatus: "error", runCount: 2 });
    expect(storage.getJob("j1")?.nextRun).toBeUndefined();
    expect(storage.getJob("j1")?.runnerPid).toBeUndefined();
    expect(d.crontab.text).not.toContain("'j1'");
  });

  it.each(["0", "-2", "2.5", "3x", "Infinity", "1e2"])("defaults to six attempts for %s with no hooks", async (value) => {
    vi.stubEnv("PI_SCHEDULE_MAX_ATTEMPTS", value);
    storage.addJob(job({ guaranteed: true, notifyCommand: undefined }));
    const d = deps();
    d.exec.mockResolvedValue(failed);
    await runCronJob(dir, "j1", {}, d.all);
    expect(d.exec).toHaveBeenCalledTimes(6);
    expect(d.notify).not.toHaveBeenCalled();
  });

  it("sends only gave-up for a guaranteed fire capped at one attempt", async () => {
    vi.stubEnv("PI_SCHEDULE_MAX_ATTEMPTS", "1");
    storage.addJob(job({ guaranteed: true }));
    const d = deps();
    d.exec.mockResolvedValue(failed);
    await runCronJob(dir, "j1", {}, d.all);
    expect(d.notify.mock.calls).toEqual([
      ["deliver-it", expect.objectContaining({ event: "gave-up", attempt: 1, willRetry: false })],
    ]);
  });

  it("forwards the original result once if the job hook fails, logging a fallback failure", async () => {
    storage.addJob(job());
    const log = vi.fn();
    const d = deps({ failureCommand: "fallback", log });
    d.notify.mockResolvedValueOnce(1).mockResolvedValueOnce("timeout");
    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("success");
    const original = d.notify.mock.calls[0][1];
    expect(d.notify.mock.calls).toEqual([
      ["deliver-it", original],
      ["fallback", { ...original, event: "notify-failed" }],
    ]);
    expect(log).toHaveBeenCalledWith(expect.stringContaining("failure hook failed: timeout"));
  });

  it("stops retrying once the job is disabled", async () => {
    storage.addJob(job({ guaranteed: true }));
    const d = deps();
    d.exec.mockResolvedValue({ stdout: "", stderr: "boom", code: 1, killed: false });
    d.sleep.mockImplementation(async () => {
      storage.updateJob("j1", { enabled: false });
    });
    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("error");
    expect(d.exec).toHaveBeenCalledTimes(1);
    expect(storage.getJob("j1")!.runnerPid).toBeUndefined();
  });
});
