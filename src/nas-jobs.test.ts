// The scheduling tool, the crontab and `to-nas` against a server that acts as the NAS.
import * as fs from "node:fs";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { runCronJob } from "./cron-run.js";
import { memoryCrontab } from "./cron.js";
import { recipientOf } from "./nas.js";
import { CronScheduler } from "./scheduler.js";
import { CronStorage } from "./storage.js";
import { moveToNas } from "./to-nas.js";
import { createCronTool } from "./tool.js";
import type { CronJob } from "./types.js";

const OWNER = "+810000000001";
const PARTNER = "+810000000002";
const GROUP = Buffer.alloc(32, 0xfb).toString("base64url");
const FAMILY = "family-token";
const GRANT = "personal-grant";

type Call = { method: string; url: string; token: string; body?: any };
let calls: Call[];
let respond: (call: Call) => { status: number; body: unknown };
let server: http.Server;
let dir: string;
let storage: CronStorage;
let scheduler: CronScheduler;
let crontab: ReturnType<typeof memoryCrontab>;
const savedEnv = { ...process.env };

const refuse = (status: number, code: string, message: string) => () => ({ status, body: { error: { code, message } } });
const grantPath = () => path.join(dir, "grant.json");
function writeGrant(mode = 0o600): void {
  fs.writeFileSync(grantPath(), JSON.stringify({ recipient: OWNER, token: GRANT }));
  fs.chmodSync(grantPath(), mode);
}

beforeEach(async () => {
  calls = [];
  respond = ({ method, body }) => ({ status: 200, body: method === "POST" ? { id: `m-${body.source}` } : {} });
  server = http.createServer((req, res) => {
    let text = "";
    req.on("data", (data) => (text += data));
    req.on("end", () => {
      const call: Call = {
        method: req.method!,
        url: req.url!,
        token: String(req.headers.authorization).replace("Bearer ", ""),
        ...(text && { body: JSON.parse(text) }),
      };
      calls.push(call);
      const { status, body } = respond(call);
      res.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  dir = fs.mkdtempSync(path.join(os.tmpdir(), "nas-jobs-"));
  process.env.TZ = "Asia/Tokyo";
  process.env.EQUILIBERATE_URL = `http://127.0.0.1:${(server.address() as AddressInfo).port}/`;
  process.env.AGENT_TOKEN = FAMILY;
  process.env.PI_SCHEDULE_NAS_GRANT_FILE = grantPath();
  delete process.env.PI_SCHEDULE_NOTIFY_COMMAND;
  writeGrant();
  storage = new CronStorage(dir);
  crontab = memoryCrontab();
  const pi = { events: { emit: vi.fn(), on: vi.fn() } };
  scheduler = new CronScheduler(storage, pi as any, vi.fn() as any, crontab, vi.fn());
});
afterEach(async () => {
  scheduler.stop();
  await new Promise((resolve) => server.close(resolve));
  fs.rmSync(dir, { recursive: true });
  process.env = { ...savedEnv };
  vi.useRealTimers();
});

async function use(context: string | undefined, params: object): Promise<string> {
  const tool = createCronTool(() => storage, () => scheduler);
  const ctx = { context, sessionManager: { getEntries: () => [] } };
  const result = await tool.execute("id", params as any, undefined, undefined, ctx as any);
  return result.content.map((c) => (c.type === "text" ? c.text : "")).join("");
}
const reminder = { action: "add", name: "water", schedule: "0 30 9 * * *", prompt: `echo "Water the plants"`, command: true };
const only = () => {
  expect(storage.getAllJobs()).toHaveLength(1);
  return storage.getAllJobs()[0]!;
};

describe("a plain reminder", () => {
  it("made in a group goes to the NAS with the family token", async () => {
    const text = await use(GROUP, reminder);
    const job = only();
    expect(calls).toEqual([
      {
        method: "POST",
        url: "/api/scheduled-messages",
        token: FAMILY,
        body: { schedule: { cron: "0 30 9 * * *" }, text: "Water the plants", recipient: recipientOf(GROUP), source: job.id },
      },
    ]);
    expect(job.nasId).toBe(`m-${job.id}`);
    expect(crontab.text).toBe("");
    expect(text).toContain("Runs from: the NAS");
  });

  it("made in the owner's private chat goes there with the personal grant", async () => {
    await use(OWNER, { ...reminder, jobType: "once", schedule: "2999-01-01T09:30:00+09:00" });
    expect(calls).toMatchObject([
      { token: GRANT, body: { recipient: OWNER, schedule: { at: "2999-01-01T00:30:00.000Z" } } },
    ]);
  });

  it.each([
    ["in another private chat", PARTNER, {}, "no NAS credential"],
    ["outside of Signal", undefined, {}, "not created in a Signal chat"],
    ["that needs the shell", GROUP, { prompt: `echo "$(date)"` }, "not a plain echo"],
    ["with an interval", GROUP, { jobType: "interval", schedule: "1h" }, "no interval schedules"],
  ])("%s stays in the crontab, and the result says why", async (_name, context, change, why) => {
    const text = await use(context, { ...reminder, ...change });
    expect(calls).toEqual([]);
    expect(only().nasId).toBeUndefined();
    expect(crontab.text).toContain(only().id);
    expect(text).toMatch(new RegExp(`Runs from: system crontab.*Not on the NAS: .*${why}`));
  });

  it("stays in the crontab without a word about the NAS when none is configured", async () => {
    delete process.env.EQUILIBERATE_URL;
    expect(await use(GROUP, reminder)).not.toContain("NAS");
    expect(crontab.text).toContain(only().id);
  });
});

describe("a refusal", () => {
  it("is passed on, and the job is not made anywhere", async () => {
    respond = refuse(403, "source_forbidden", `Not yours, ${FAMILY}`);
    expect(await use(GROUP, reminder)).toBe("✗ Error: The NAS refused it: HTTP 403 source_forbidden: Not yours, [token]");
    expect(storage.getAllJobs()).toEqual([]);
    expect(crontab.text).toBe("");
  });

  it("includes a NAS that does not answer", async () => {
    await new Promise((resolve) => server.close(resolve));
    expect(await use(GROUP, reminder)).toContain("✗ Error: The NAS did not answer (ECONNREFUSED)");
    expect(storage.getAllJobs()).toEqual([]);
    server.listen(0);
  });

  it("does not follow a redirect with the token", async () => {
    const other = vi.fn();
    const target = http.createServer((_req, res) => (other(), res.end("{}")));
    await new Promise<void>((resolve) => target.listen(0, "127.0.0.1", resolve));
    server.removeAllListeners("request");
    server.on("request", (_req, res) =>
      res.writeHead(307, { location: `http://127.0.0.1:${(target.address() as AddressInfo).port}/` }).end()
    );
    expect(await use(GROUP, reminder)).toContain("✗ Error");
    expect(other).not.toHaveBeenCalled();
    target.close();
  });

  it("leaves a job as it was when it cannot be deleted", async () => {
    await use(GROUP, reminder);
    const before = only();
    respond = refuse(409, "sending", "Message is being sent.");
    expect(await use(GROUP, { action: "remove", jobId: before.id })).toContain("HTTP 409 sending: Message is being sent.");
    expect(await use(GROUP, { action: "disable", jobId: before.id })).toContain("✗ Error");
    expect(only()).toEqual(before);
  });
});

describe("the personal grant", () => {
  it.each([
    ["remove", {}],
    ["disable", {}],
    ["update", { prompt: "echo changed" }],
    ["update", { prompt: "ls" }],
  ])("cannot be used from a group to %s a private reminder %o", async (action, change) => {
    await use(OWNER, reminder);
    const before = only();
    calls = [];
    expect(await use(GROUP, { action, jobId: before.id, ...change })).toContain("can only be managed from there");
    expect(calls).toEqual([]);
    expect(only()).toEqual(before);
  });

  it("of each person is used only in that person's chat", async () => {
    const grants = [{ recipient: OWNER, token: GRANT }, { recipient: PARTNER, token: "partner-grant" }];
    fs.writeFileSync(grantPath(), JSON.stringify(grants));
    await use(OWNER, reminder);
    await use(PARTNER, { ...reminder, name: "other" });
    expect(calls.map((call) => [call.body.recipient, call.token])).toEqual([[OWNER, GRANT], [PARTNER, "partner-grant"]]);
    calls = [];
    const [owners] = storage.getAllJobs();
    expect(await use(PARTNER, { action: "remove", jobId: owners!.id })).toContain("can only be managed from there");
    expect(calls).toEqual([]);
  });

  it("is not used in a group that has no token of its own", async () => {
    delete process.env.AGENT_TOKEN;
    expect(await use(GROUP, reminder)).toContain("✗ Error: AGENT_TOKEN is not set");
    expect(calls).toEqual([]);
  });

  it("is refused when others can read the file", async () => {
    writeGrant(0o644);
    expect(await use(OWNER, reminder)).toContain("chmod 600");
    expect(calls).toEqual([]);
  });

  it("does not show up in the error about a broken file", async () => {
    fs.writeFileSync(grantPath(), `{"token": "${GRANT}"`);
    const text = await use(OWNER, reminder);
    expect(text).toContain("must contain");
    expect(text).not.toContain(GRANT);
  });

  it("never gets into the job file", async () => {
    await use(OWNER, reminder);
    expect(fs.readFileSync(storage.getStorePath(), "utf-8")).not.toMatch(new RegExp(`${GRANT}|${FAMILY}`));
  });
});

describe("a reminder on the NAS", () => {
  let id: string;
  beforeEach(async () => {
    await use(GROUP, reminder);
    id = only().id;
    calls = [];
  });

  it("is updated in place", async () => {
    await use(GROUP, { action: "update", jobId: id, prompt: "echo Feed the cat" });
    expect(calls).toMatchObject([{ method: "POST", body: { source: id, text: "Feed the cat" } }]);
  });

  it("moves to the crontab when it becomes a real command", async () => {
    expect(await use(GROUP, { action: "update", jobId: id, prompt: "ls" })).toContain("system crontab");
    expect(calls).toMatchObject([{ method: "DELETE", url: `/api/scheduled-messages/m-${id}` }]);
    expect(only().nasId).toBeUndefined();
    expect(crontab.text).toContain(id);
  });

  it("is deleted when disabled and made again when enabled", async () => {
    await use(GROUP, { action: "disable", jobId: id });
    expect(only().nasId).toBeUndefined();
    await use(GROUP, { action: "enable", jobId: id });
    expect(only().nasId).toBe(`m-${id}`);
    expect(calls.map((call) => call.method)).toEqual(["DELETE", "POST"]);
    expect(crontab.text).toBe("");
  });

  it("can be removed when the NAS no longer has it, which is mentioned", async () => {
    respond = refuse(404, "not_found", "Message not found.");
    expect(await use(GROUP, { action: "remove", jobId: id })).toContain("did not have its message any more");
    expect(storage.getAllJobs()).toEqual([]);
  });

  it("never runs on this machine", async () => {
    await expect(scheduler.runJobNow(id)).rejects.toThrow("sent by the NAS");
    const exec = vi.fn();
    expect(await runCronJob(dir, id, { force: true }, { exec, crontab, log: () => {} })).toBe("stale");
    expect(exec).not.toHaveBeenCalled();
    scheduler.start();
    expect(crontab.text).toBe("");
  });
});

it("a one-time message is cleaned up on both sides once it was surely sent", async () => {
  await use(GROUP, { ...reminder, jobType: "once", schedule: "+1h" });
  vi.useFakeTimers({ toFake: ["Date"], now: Date.now() + 3.5 * 3600_000 });
  await use(GROUP, { action: "list" });
  expect(storage.getAllJobs()).toHaveLength(1); // may still be sent late
  vi.setSystemTime(Date.now() + 3600_000);
  expect(await use(GROUP, { action: "list" })).toBe("No cron jobs configured.");
  expect(calls.at(-1)!.method).toBe("DELETE");
});

describe("to-nas", () => {
  const add = (id: string, change: Partial<CronJob>) =>
    storage.addJob({
      id, name: id, schedule: "0 0 8 * * *", prompt: `echo "${id}"`, enabled: true, type: "cron", runCount: 0,
      createdAt: new Date().toISOString(), command: true, targetContext: GROUP, ...change,
    });
  const move = (confirmed: boolean) => moveToNas(storage, confirmed, { io: crontab }).then((lines) => lines.join("\n"));
  beforeEach(() => {
    add("trash", {});
    add("weekly", { targetContext: OWNER });
    add("partner", { targetContext: PARTNER });
    add("script", { prompt: "./report.sh" });
    add("old", { type: "once", schedule: "2020-01-01T00:00:00Z" });
    add("off", { enabled: false });
    scheduler.syncCommandCrontab();
  });

  it("only shows what would move", async () => {
    const before = crontab.text;
    const text = await move(false);
    expect(text).toContain("→ trash: would move");
    expect(text).toContain("→ weekly: would move");
    expect(text).toContain("– partner: stays, there is no NAS credential");
    expect(text).toContain("– script: stays");
    expect(text).toContain("– old: stays, its time has passed");
    expect(text).not.toContain("off:");
    expect(calls).toEqual([]);
    expect(crontab.text).toBe(before);
  });

  it("moves them, each with its own credential", async () => {
    await move(true);
    expect(calls.map((call) => [call.body.source, call.token])).toEqual([["trash", FAMILY], ["weekly", GRANT]]);
    expect(crontab.text).not.toMatch(/job (trash|weekly)/);
    expect(crontab.text).toMatch(/job partner[^]*job script/);
    calls = [];
    await move(true);
    expect(calls).toEqual([]); // nothing left to do
  });

  it("does not send twice when the crontab cannot be updated", async () => {
    const write = vi.spyOn(crontab, "write").mockImplementation(() => {
      throw new Error("no space");
    });
    expect(await move(true)).toMatch(/✓ trash: moved[^]*✗ The crontab could not be updated: no space/);
    write.mockRestore();
    expect(crontab.text).toContain("job trash");
    expect(await runCronJob(dir, "trash", {}, { exec: vi.fn(), crontab, log: () => {} })).toBe("stale");
    expect(crontab.text).not.toContain("job trash");
  });

  it("keeps the crontab entry of a job that the NAS refuses", async () => {
    respond = (call) =>
      call.body.source === "trash" ? refuse(503, "scheduled_messages_disabled", "Off.")() : { status: 200, body: { id: 1 } };
    expect(await move(true)).toContain(
      "✗ trash: stays in the crontab. The NAS refused it: HTTP 503 scheduled_messages_disabled: Off."
    );
    expect(crontab.text).toContain("job trash");
    expect(crontab.text).not.toContain("job weekly");
  });
});
