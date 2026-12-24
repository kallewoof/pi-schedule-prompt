import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import * as os from "os";
import { execSubprocess, resolvePiInvocation, DEFAULT_MAX_OUTPUT_CHARS } from "./exec.js";

// Real child processes and real timers: this module is pure I/O, and the rest of
// the suite runs on fake timers (which would freeze the kill/escalation paths).
beforeEach(() => {
  vi.useRealTimers();
});

afterEach(() => {
  vi.restoreAllMocks();
});

const node = process.execPath;

describe("execSubprocess", () => {
  it("captures stdout, stderr and a zero exit code", async () => {
    const result = await execSubprocess(node, [
      "-e",
      "process.stdout.write('out'); process.stderr.write('err')",
    ]);
    expect(result.stdout).toBe("out");
    expect(result.stderr).toBe("err");
    expect(result.code).toBe(0);
    expect(result.killed).toBe(false);
    expect(result.truncated).toBe(false);
  });

  it("reports a non-zero exit code", async () => {
    const result = await execSubprocess(node, ["-e", "process.exit(3)"]);
    expect(result.code).toBe(3);
    expect(result.killed).toBe(false);
  });

  it("kills on timeout and resolves killed=true with code 0", async () => {
    // code 0 for a signal-terminated child is why the scheduler additionally
    // requires an agent_end event before calling a dedicated run successful.
    const result = await execSubprocess(node, ["-e", "setTimeout(() => {}, 30000)"], {
      timeout: 150,
    });
    expect(result.killed).toBe(true);
    expect(result.code).toBe(0);
  });

  it("resolves (never rejects) when aborted mid-run", async () => {
    const controller = new AbortController();
    const promise = execSubprocess(node, ["-e", "setTimeout(() => {}, 30000)"], {
      signal: controller.signal,
    });
    await new Promise((r) => setTimeout(r, 50));
    controller.abort();
    // Deliberately NOT a rejection: pi-mono's execCommand only ever resolves, and
    // the scheduler's abort handling (host quit, watchdog eviction) depends on it.
    const result = await promise;
    expect(result.killed).toBe(true);
  });

  it("kills a child that was already aborted before spawn", async () => {
    const controller = new AbortController();
    controller.abort();
    const result = await execSubprocess(node, ["-e", "setTimeout(() => {}, 30000)"], {
      signal: controller.signal,
    });
    expect(result.killed).toBe(true);
  });

  it("truncates at maxBuffer, keeps the head, and kills the producer", async () => {
    const result = await execSubprocess(
      node,
      ["-e", "for (let i = 0; i < 5000; i++) process.stdout.write('HEADabcdefghij')"],
      { maxBuffer: 64 }
    );
    expect(result.truncated).toBe(true);
    expect(result.killed).toBe(true);
    // Head-preserving: the child's first bytes survive (in the real thing that is
    // the `{"type":"session"}` line the scheduler needs to locate the session file).
    expect(result.stdout.startsWith("HEAD")).toBe(true);
    expect(result.stdout).toContain("[output truncated: exceeded maxBuffer; process killed]");
    // 64 chars of payload plus the marker; nowhere near the unbounded length.
    expect(result.stdout.length).toBeLessThan(200);
  });

  it("surfaces the reason a command could not be spawned", async () => {
    const result = await execSubprocess("definitely-not-a-real-binary-xyz", []);
    expect(result.code).toBe(1);
    expect(result.killed).toBe(false);
    // Deviation from pi-mono, which discards the error and leaves the scheduler
    // recording a header-only run with no explanation.
    expect(result.stderr).not.toBe("");
    expect(result.stderr).toMatch(/ENOENT|not found|spawn/i);
  });

  it("honors cwd", async () => {
    const tmp = os.tmpdir();
    const result = await execSubprocess(node, ["-e", "process.stdout.write(process.cwd())"], {
      cwd: tmp,
    });
    // macOS reports /private/var for /var, so compare on the tail.
    expect(result.stdout.endsWith(tmp.replace(/^\/private/, ""))).toBe(true);
  });

  it("does not inherit stdin, so a child reading stdin still settles", async () => {
    const result = await execSubprocess(node, [
      "-e",
      "process.stdin.on('data', () => {}); process.stdout.write('ok')",
    ]);
    expect(result.stdout).toBe("ok");
    expect(result.code).toBe(0);
  });

  it("decodes UTF-8 across chunk boundaries without corruption", async () => {
    // Split a multi-byte codepoint across two writes: per-chunk toString() (what
    // pi-mono does) yields U+FFFD here, which can break JSON.parse of an NDJSON
    // line and silently drop the agent_end event.
    const result = await execSubprocess(node, [
      "-e",
      "const b = Buffer.from('日本語テキスト');" +
        "process.stdout.write(b.subarray(0, 4));" +
        "setTimeout(() => process.stdout.write(b.subarray(4)), 30);",
    ]);
    expect(result.stdout).toBe("日本語テキスト");
    expect(result.stdout).not.toContain("�");
  });

  it(
    "escalates to SIGKILL for a child that ignores SIGTERM",
    async () => {
      // pi-mono's `!proc.killed` predicate is always false right after kill(),
      // so its SIGKILL never fires and such a child never settles — leaking the
      // scheduler's host-wide subprocess slot forever.
      const result = await execSubprocess(
        node,
        ["-e", "process.on('SIGTERM', () => {}); setInterval(() => {}, 1000)"],
        { timeout: 100 }
      );
      expect(result.killed).toBe(true);
    },
    15000
  );

  it("names the signal when something else killed the child", async () => {
    const result = await execSubprocess("bash", ["-c", "kill -9 $$"]);
    expect(result).toMatchObject({ killed: false, code: 0, signal: "SIGKILL" });
  });

  it("leaves signal unset for a normal exit and for our own kill", async () => {
    expect(await execSubprocess("bash", ["-c", "exit 0"])).not.toHaveProperty("signal");
    const timedOut = await execSubprocess("bash", ["-c", "exec sleep 30"], { timeout: 100 });
    expect(timedOut.killed).toBe(true);
    expect(timedOut).not.toHaveProperty("signal");
  });

  describe("killGroup", () => {
    const alive = (pid: number) => {
      try {
        process.kill(pid, 0);
        return true;
      } catch {
        return false;
      }
    };

    it("stops the programs the child started, not just the child", async () => {
      const result = await execSubprocess("bash", ["-c", "sleep 30 & echo $!; wait; echo done"], {
        timeout: 200,
        killGroup: true,
      });
      expect(result.killed).toBe(true);
      const pid = Number(result.stdout.trim());
      expect(pid).toBeGreaterThan(0);
      await vi.waitFor(() => expect(alive(pid)).toBe(false));
    });

    it("SIGKILLs a survivor that ignores SIGTERM", async () => {
      // bash dies on SIGTERM at once; the grandchild does not. The escalation has
      // to outlive the direct child.
      const script = `"${node}" -e "process.on('SIGTERM',()=>{});console.log(process.pid);setInterval(()=>{},1000)"; echo done`;
      const result = await execSubprocess("bash", ["-c", script], { timeout: 1000, killGroup: true });
      expect(result.killed).toBe(true);
      const pid = Number(result.stdout.trim());
      expect(pid).toBeGreaterThan(0);
      await vi.waitFor(() => expect(alive(pid)).toBe(false));
    }, 15000);

    it("leaves a background process alone when the command finishes normally", async () => {
      const result = await execSubprocess("bash", ["-c", "sleep 30 >/dev/null 2>&1 & echo $!"], { killGroup: true });
      expect(result).toMatchObject({ code: 0, killed: false });
      const pid = Number(result.stdout.trim());
      expect(alive(pid)).toBe(true);
      process.kill(pid);
    });

    it("removes its signal handlers when done", async () => {
      const before = [process.listenerCount("SIGINT"), process.listenerCount("SIGTERM")];
      await execSubprocess("bash", ["-c", "true"], { killGroup: true });
      expect([process.listenerCount("SIGINT"), process.listenerCount("SIGTERM")]).toEqual(before);
    });
  });

  it("defaults maxBuffer to the shared cap", () => {
    expect(DEFAULT_MAX_OUTPUT_CHARS).toBe(256 * 1024 * 1024);
  });
});

describe("resolvePiInvocation", () => {
  it("re-executes the current runtime with the current entry script", () => {
    const invocation = resolvePiInvocation(["-p", "hi"]);
    expect(invocation.command).toBe(process.execPath);
    expect(invocation.args).toEqual([process.argv[1], "-p", "hi"]);
  });

  it("falls back to PATH when the entry is a Bun virtual script", () => {
    vi.spyOn(process, "argv", "get").mockReturnValue([process.execPath, "/$bunfs/root/pi"]);
    vi.spyOn(process, "execPath", "get").mockReturnValue("/usr/local/bin/bun");
    expect(resolvePiInvocation(["-p", "hi"])).toEqual({ command: "pi", args: ["-p", "hi"] });
  });

  it("uses execPath directly when we are the compiled pi binary", () => {
    vi.spyOn(process, "argv", "get").mockReturnValue(["/usr/local/bin/pi", "/$bunfs/root/pi"]);
    vi.spyOn(process, "execPath", "get").mockReturnValue("/usr/local/bin/pi");
    expect(resolvePiInvocation(["-p", "hi"])).toEqual({
      command: "/usr/local/bin/pi",
      args: ["-p", "hi"],
    });
  });
});
