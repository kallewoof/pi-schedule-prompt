import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { runCronJob, type CronRunDeps } from "./cron-run.js";
import { memoryCrontab, renderCronBlock, type RunnerInvocation } from "./cron.js";
import { CronStorage } from "./storage.js";
import type { CronJob } from "./types.js";

const INV: RunnerInvocation = { node: "node", runner: "/src/cron-run.ts", pathEnv: "/usr/bin" };

let dir: string;
let storage: CronStorage;

beforeEach(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), "cron-run-test-"));
  storage = new CronStorage(dir);
});
afterEach(() => {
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
  const notify = vi.fn(async () => {});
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
    expect(d.notify).toHaveBeenCalledWith("deliver-it", expect.objectContaining({ status: "error", exitCode: 3 }));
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
    storage.addJob(job({ type: "once", schedule: at.toISOString() }));
    const d = deps({ now: () => new Date(2026, 5, 7, 14, 3, 0) });
    expect(await runCronJob(dir, "j1", {}, d.all)).toBe("missed");
    expect(d.exec).not.toHaveBeenCalled();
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
