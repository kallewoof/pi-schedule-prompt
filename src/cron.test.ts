import { describe, it, expect } from "vitest";
import {
  ceilToMinute,
  isCronFireDue,
  memoryCrontab,
  nextCronFire,
  renderCronBlock,
  replaceCronBlock,
  shQuote,
  syncCrontab,
  toCrontabSchedule,
  type RunnerInvocation,
} from "./cron.js";
import type { CronJob } from "./types.js";

const INV: RunnerInvocation = { node: "/opt/node/bin/node", runner: "/src/cron-run.ts", pathEnv: "/opt/node/bin:/usr/bin" };
const CWD = "/home/u/project";

function job(overrides: Partial<CronJob> = {}): CronJob {
  return {
    id: "j1",
    name: "reminder",
    schedule: "0 30 9 * * *",
    prompt: "echo hi",
    enabled: true,
    type: "cron",
    createdAt: new Date(2026, 0, 1, 10, 17, 0).toISOString(),
    runCount: 0,
    command: true,
    ...overrides,
  };
}

describe("toCrontabSchedule", () => {
  it("drops a literal seconds field from a 6-field cron expression", () => {
    expect(toCrontabSchedule(job({ schedule: "0 30 9 * * MON-FRI" }))).toEqual({ expr: "30 9 * * MON-FRI", gated: false });
    expect(toCrontabSchedule(job({ schedule: "0 */5 * * * *" }))).toEqual({ expr: "*/5 * * * *", gated: false });
  });

  it("rejects sub-minute cron schedules", () => {
    const r = toCrontabSchedule(job({ schedule: "*/10 * * * * *" }));
    expect(r).toHaveProperty("error");
    expect((r as { error: string }).error).toMatch(/minute resolution/);
  });

  it("rejects croner-only syntax the system crontab doesn't share", () => {
    for (const schedule of ["0 0 0 L * *", "0 0 0 * * 5#2", "0 0 0 15W * *", "0 0 0 ? * MON"]) {
      expect(toCrontabSchedule(job({ schedule }))).toHaveProperty("error");
    }
  });

  it("maps a once-job to its local minute, rounding seconds up so it never fires early", () => {
    const at = new Date(2026, 5, 7, 14, 3, 20);
    expect(toCrontabSchedule(job({ type: "once", schedule: at.toISOString() }))).toEqual({
      expr: "4 14 7 6 *",
      gated: false,
    });
    const onTheMinute = new Date(2026, 5, 7, 14, 3, 0);
    expect(toCrontabSchedule(job({ type: "once", schedule: onTheMinute.toISOString() }))).toEqual({
      expr: "3 14 7 6 *",
      gated: false,
    });
  });

  it("expresses intervals that divide an hour/day exactly, keeping the creation phase", () => {
    const iv = (minutes: number) =>
      toCrontabSchedule(job({ type: "interval", schedule: `${minutes}m`, intervalMs: minutes * 60_000 }));
    expect(iv(1)).toEqual({ expr: "* * * * *", gated: false });
    expect(iv(5)).toEqual({ expr: "2-59/5 * * * *", gated: false }); // created at :17
    expect(iv(60)).toEqual({ expr: "17 0-23/1 * * *", gated: false });
    expect(iv(6 * 60)).toEqual({ expr: "17 4-23/6 * * *", gated: false }); // created 10:17
    expect(iv(24 * 60)).toEqual({ expr: "17 10 * * *", gated: false });
  });

  it("gates intervals cron cannot express exactly", () => {
    const iv = (minutes: number) =>
      toCrontabSchedule(job({ type: "interval", schedule: `${minutes}m`, intervalMs: minutes * 60_000 }));
    expect(iv(7)).toEqual({ expr: "* * * * *", gated: true });
    expect(iv(90)).toEqual({ expr: "17-59/30 * * * *", gated: true });
    expect(iv(5 * 60)).toEqual({ expr: "17 * * * *", gated: true });
    expect(iv(2 * 24 * 60)).toEqual({ expr: "17 10 * * *", gated: true });
  });

  it("rejects sub-minute intervals", () => {
    expect(toCrontabSchedule(job({ type: "interval", schedule: "30s", intervalMs: 30_000 }))).toHaveProperty("error");
    expect(toCrontabSchedule(job({ type: "interval", schedule: "90s", intervalMs: 90_000 }))).toHaveProperty("error");
  });
});

describe("isCronFireDue", () => {
  it("accepts a once-job at its minute and rejects a stale match a year later", () => {
    const at = new Date(2026, 5, 7, 14, 3, 0);
    const j = job({ type: "once", schedule: at.toISOString() });
    expect(isCronFireDue(j, at)).toBe("due");
    expect(isCronFireDue(j, new Date(2025, 5, 7, 14, 3, 0))).toBe("not-due");
    expect(isCronFireDue(j, new Date(2027, 5, 7, 14, 3, 0))).toBe("late");
  });

  it("gates an inexpressible interval on the time since the last run", () => {
    const last = new Date(2026, 0, 1, 12, 0, 0);
    const j = job({ type: "interval", schedule: "7m", intervalMs: 7 * 60_000, lastRun: last.toISOString() });
    expect(isCronFireDue(j, new Date(last.getTime() + 6 * 60_000))).toBe("not-due");
    expect(isCronFireDue(j, new Date(last.getTime() + 7 * 60_000))).toBe("due");
  });

  it("never gates an exactly-expressed schedule", () => {
    expect(isCronFireDue(job(), new Date())).toBe("due");
  });
});

describe("nextCronFire", () => {
  it("follows the crontab expression for cron jobs", () => {
    const from = new Date(2026, 0, 1, 9, 0, 0);
    expect(nextCronFire(job({ schedule: "0 30 9 * * *" }), from)).toEqual(new Date(2026, 0, 1, 9, 30, 0));
  });

  it("is the rounded-up minute for once-jobs", () => {
    const at = new Date(2026, 5, 7, 14, 3, 20);
    expect(nextCronFire(job({ type: "once", schedule: at.toISOString() }))).toEqual(new Date(ceilToMinute(at.getTime())));
  });

  it("honours the interval gate", () => {
    const last = new Date(2026, 0, 1, 12, 0, 0);
    const j = job({ type: "interval", schedule: "7m", intervalMs: 7 * 60_000, lastRun: last.toISOString() });
    expect(nextCronFire(j, new Date(last.getTime() + 60_000))).toEqual(new Date(2026, 0, 1, 12, 7, 0));
  });

  it("is null for disabled jobs", () => {
    expect(nextCronFire(job({ enabled: false }))).toBeNull();
  });
});

describe("crontab block", () => {
  it("renders one entry per enabled command job and reports the ones cron can't run", () => {
    const jobs = [
      job(),
      job({ id: "j2", name: "off", enabled: false }),
      job({ id: "j3", name: "agent", command: false }),
      job({ id: "j4", name: "fast", schedule: "*/10 * * * * *" }),
    ];
    const { block, skipped } = renderCronBlock(CWD, jobs, INV);
    expect(block.split("\n").filter((l) => !l.startsWith("#"))).toHaveLength(1);
    expect(block).toContain("# job j1: reminder");
    expect(block).toContain(`30 9 * * * cd '/home/u/project' && '/opt/node/bin/node'`);
    expect(block).toContain(`'/src/cron-run.ts' . 'j1' >> .pi/schedule-prompts-cron.log 2>&1`);
    // PATH lives in the env sidecar, not on the line (cron's 1000-char limit).
    expect(block).not.toContain("PATH=");
    expect(skipped.map((s) => s.job.id)).toEqual(["j4"]);
  });

  it("refuses a line cron would truncate", () => {
    const { block, skipped } = renderCronBlock("/" + "x".repeat(1000), [job()], INV);
    expect(block).toBe("");
    expect(skipped[0].error).toMatch(/1000/);
  });

  it("escapes % (cron's newline) and quotes paths", () => {
    const { block } = renderCronBlock("/home/u/100% it's", [job()], INV);
    const entry = block.split("\n").find((l) => !l.startsWith("#"))!;
    expect(entry).not.toMatch(/[^\\]%/);
    expect(entry).toContain(shQuote("/home/u/100\\% it's"));
  });

  it("replaces only its own block and leaves the user's entries alone", () => {
    const user = "MAILTO=me\n0 5 * * * /usr/bin/backup\n";
    const first = replaceCronBlock(user, CWD, renderCronBlock(CWD, [job()], INV).block);
    expect(first.startsWith(user)).toBe(true);
    const otherWs = replaceCronBlock(first, "/other", renderCronBlock("/other", [job({ id: "x" })], INV).block);
    const updated = replaceCronBlock(otherWs, CWD, renderCronBlock(CWD, [job({ schedule: "0 0 8 * * *" })], INV).block);
    expect(updated).toContain("0 8 * * *");
    expect(updated).not.toContain("30 9 * * *  PATH");
    expect(updated).toContain("cd '/other'");
    const removed = replaceCronBlock(updated, CWD, "");
    expect(removed).not.toContain(CWD);
    expect(removed).toContain("/usr/bin/backup");
    expect(removed).toContain("cd '/other'");
  });

  it("syncCrontab writes only when the block changes", () => {
    const io = memoryCrontab("0 5 * * * /usr/bin/backup\n");
    let writes = 0;
    const counting = { ...io, write: (t: string) => { writes++; io.write(t); } };
    expect(syncCrontab(CWD, [job()], { io: counting, invocation: INV }).changed).toBe(true);
    expect(syncCrontab(CWD, [job()], { io: counting, invocation: INV }).changed).toBe(false);
    expect(writes).toBe(1);
    expect(io.envs.get(CWD)).toEqual({ PATH: INV.pathEnv });
    syncCrontab(CWD, [], { io: counting, invocation: INV });
    expect(io.text).toBe("0 5 * * * /usr/bin/backup\n");
  });
});
