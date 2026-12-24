/**
 * Session-independent subprocess execution.
 *
 * Why this module exists: `pi.exec` is guarded by pi-mono's
 * `ExtensionRuntime.assertActive()` (core/extensions/loader.ts), and a session
 * replacement (`ctx.newSession`/`fork`/`switchSession`) permanently invalidates
 * the runtime that the extension's captured `pi` closes over
 * (`AgentSession.dispose()` → `_extensionRunner.invalidate()`). Every later call
 * throws "This extension ctx is stale after session replacement or reload."
 *
 * That coupling is wrong for dedicated/standalone/command jobs: the whole point
 * of those job types is process isolation. The child `pi` creates its own
 * session and writes its own JSONL; it needs nothing from the parent session.
 * Routing the spawn through a session-lifetime-bound API meant that a scheduler
 * which outlived its session would fail to launch anything and then record the
 * stale-ctx message as if it were the job's output ("[exit=? killed=?
 * duration=0s] [error] This extension ctx is stale ...").
 *
 * So we spawn directly. This mirrors pi-mono's own reference implementation for
 * running a headless child agent (examples/extensions/subagent/index.ts), and is
 * behaviorally equivalent to `execCommand` (packages/coding-agent/src/core/exec.ts)
 * because `src/scheduler.ts` parses its `stdout`/`stderr`/`code`/`killed`/
 * `truncated` contract in detail. Three deliberate deviations are marked D1-D3
 * below.
 */

import { spawn, type ChildProcess } from "node:child_process";
import * as path from "node:path";
import type { ExecOptions, ExecResult } from "@mariozechner/pi-coding-agent";

export interface SubprocessOptions extends ExecOptions {
  /**
   * Run the child in its own process group, and make a kill (timeout, abort,
   * maxBuffer) reach the whole group instead of only the direct child: SIGTERM,
   * then SIGKILL for whatever is left after the grace period. The result is held
   * back until the group is gone. Descendants that start their own session or
   * group are out of reach. Because the group no longer gets a terminal's Ctrl-C,
   * SIGINT/SIGTERM sent to this process while the child runs are passed on.
   */
  killGroup?: boolean;
}

export interface SubprocessResult extends ExecResult {
  /**
   * Set when a signal we did not send terminated the direct child. `code` is 0
   * then (see the contract below), so callers judging success by exit code alone
   * must check this too.
   */
  signal?: NodeJS.Signals;
}

/**
 * Compatible with `ExtensionAPI["exec"]`, so `pi.exec` remains a drop-in
 * stand-in (which is what the scheduler test suite injects).
 */
export type ExecFn = (command: string, args: string[], options?: SubprocessOptions) => Promise<SubprocessResult>;

/**
 * Default ceiling for captured stdout/stderr, in UTF-16 code units. Mirrors
 * pi-mono's `DEFAULT_MAX_OUTPUT_CHARS`: a runaway child (e.g. a nested
 * `pi --mode json` stuck in a loop) can emit hundreds of MB, and concatenating
 * past V8's max string length (2**29 - 1 ≈ 512 MB) throws
 * `RangeError: Invalid string length` out of a stream "data" handler as an
 * uncaughtException, killing the host.
 */
export const DEFAULT_MAX_OUTPUT_CHARS = 256 * 1024 * 1024;

const TRUNCATION_MARKER = "\n[output truncated: exceeded maxBuffer; process killed]\n";

/** Grace period after `exit` for pipes to fall idle before we destroy them. */
const EXIT_STDIO_GRACE_MS = 100;

/** How long a SIGTERM'd child gets before we escalate to SIGKILL. */
const SIGKILL_ESCALATION_MS = 5000;

/** How often to check whether a killed process group is gone. */
const GROUP_POLL_MS = 50;

/** Signal a process group. False if nothing in it is left. Never throws. */
function signalGroup(pgid: number, signal: NodeJS.Signals | 0): boolean {
  try {
    process.kill(-pgid, signal);
    return true;
  } catch (error) {
    // EPERM: members exist but belong to someone else (e.g. a sudo child).
    return (error as NodeJS.ErrnoException).code === "EPERM";
  }
}

/** Wait for a SIGTERM'd group to disappear; SIGKILL what remains at `deadline`. */
async function waitForGroupExit(pgid: number, deadline: number): Promise<void> {
  while (signalGroup(pgid, 0)) {
    if (Date.now() >= deadline) {
      signalGroup(pgid, "SIGKILL");
      return;
    }
    await new Promise((r) => setTimeout(r, GROUP_POLL_MS));
  }
}

/**
 * Wait for a child to terminate without hanging on stdio handles held open by a
 * detached descendant.
 *
 * Ported from pi-mono `packages/coding-agent/src/utils/child-process.ts`
 * (`waitForChildProcess`). Copied rather than imported: that helper is not part
 * of the package's public exports, and deep-importing a `.ts` path out of the
 * dependency would re-create exactly the coupling this module exists to remove.
 *
 * A short-lived child can `exit` while a descendant keeps its stdout/stderr pipe
 * open. Resolving on a fixed deadline measured from `exit` silently loses output
 * still being written (upstream earendil-works/pi#5303), so after `exit` we wait
 * for the pipes to fall *idle*: the grace timer is re-armed on every chunk, so an
 * actively writing descendant keeps us reading while a quiet inherited handle
 * (which may never let `close` fire) still releases us.
 */
function waitForChildProcess(child: ChildProcess): Promise<number | null> {
  return new Promise((resolve, reject) => {
    let settled = false;
    let exited = false;
    let exitCode: number | null = null;
    let postExitTimer: NodeJS.Timeout | undefined;
    let stdoutEnded = child.stdout === null;
    let stderrEnded = child.stderr === null;

    const cleanup = () => {
      if (postExitTimer) {
        clearTimeout(postExitTimer);
        postExitTimer = undefined;
      }
      child.removeListener("error", onError);
      child.removeListener("exit", onExit);
      child.removeListener("close", onClose);
      child.stdout?.removeListener("end", onStdoutEnd);
      child.stderr?.removeListener("end", onStderrEnd);
      child.stdout?.removeListener("data", onData);
      child.stderr?.removeListener("data", onData);
    };

    const finalize = (code: number | null) => {
      if (settled) return;
      settled = true;
      cleanup();
      child.stdout?.destroy();
      child.stderr?.destroy();
      resolve(code);
    };

    const maybeFinalizeAfterExit = () => {
      if (!exited || settled) return;
      if (stdoutEnded && stderrEnded) {
        finalize(exitCode);
      }
    };

    const armIdleTimer = () => {
      if (postExitTimer) clearTimeout(postExitTimer);
      postExitTimer = setTimeout(() => finalize(exitCode), EXIT_STDIO_GRACE_MS);
    };

    const onData = () => {
      // Output is still arriving after exit; defer finalizing so we don't
      // destroy the stream mid-write and truncate the tail.
      if (exited && !settled) armIdleTimer();
    };

    const onStdoutEnd = () => {
      stdoutEnded = true;
      maybeFinalizeAfterExit();
    };

    const onStderrEnd = () => {
      stderrEnded = true;
      maybeFinalizeAfterExit();
    };

    const onError = (err: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err);
    };

    const onExit = (code: number | null) => {
      exited = true;
      exitCode = code;
      maybeFinalizeAfterExit();
      if (!settled) {
        armIdleTimer();
      }
    };

    const onClose = (code: number | null) => {
      finalize(code);
    };

    child.stdout?.once("end", onStdoutEnd);
    child.stderr?.once("end", onStderrEnd);
    child.stdout?.on("data", onData);
    child.stderr?.on("data", onData);
    child.once("error", onError);
    child.once("exit", onExit);
    child.once("close", onClose);
  });
}

/**
 * Run a command to completion and capture its output.
 *
 * Contract (matched to pi-mono's `execCommand`, because `src/scheduler.ts`
 * depends on the details):
 * - Always **resolves**, never rejects. An abort surfaces as
 *   `{ killed: true, code: 0 }`; a spawn failure as `{ code: 1 }`.
 * - `code` is `exitCode ?? 0`, so a signal-terminated child reports 0 — which is
 *   why the scheduler additionally requires an `agent_end` event before calling
 *   a dedicated run successful. `signal` tells the two apart when the signal
 *   came from outside.
 * - `killed` is true only when *we* initiated the kill (timeout, abort, or
 *   maxBuffer overflow). Not `proc.killed`.
 * - `truncated` is true when either stream hit `maxBuffer`; the head is kept so
 *   the child's leading `{"type":"session"}` line survives.
 * - stdin is `"ignore"`: `pi -p` must not inherit a tty.
 */
export const execSubprocess: ExecFn = (command, args, options) => {
  return new Promise<SubprocessResult>((resolve) => {
    let stdout = "";
    let stderr = "";
    let killed = false;
    let truncated = false;
    let timeoutId: NodeJS.Timeout | undefined;
    let killEscalationId: NodeJS.Timeout | undefined;
    let settled = false;
    let killedAt = 0;
    const killGroup = options?.killGroup ?? false;

    const maxBuffer = options?.maxBuffer ?? DEFAULT_MAX_OUTPUT_CHARS;

    let proc: ChildProcess;
    try {
      proc = spawn(command, args, {
        cwd: options?.cwd,
        shell: false,
        detached: killGroup, // own process group, with pgid === proc.pid
        stdio: ["ignore", "pipe", "pipe"],
      });
    } catch (error) {
      // Synchronous spawn failure (e.g. invalid argv). D3: surface the reason.
      const message = error instanceof Error ? error.message : String(error);
      resolve({ stdout: "", stderr: message, code: 1, killed: false, truncated: false });
      return;
    }

    const sendSignal = (sig: NodeJS.Signals) => {
      if (killGroup && proc.pid !== undefined) signalGroup(proc.pid, sig);
      else proc.kill(sig);
    };

    const killProcess = () => {
      if (killed) return;
      killed = true;
      killedAt = Date.now();
      sendSignal("SIGTERM");
      // D2: pi-mono escalates on `!proc.killed`, but Node sets `killed` as soon
      // as a signal is *successfully sent*, not when the child dies — so its
      // SIGKILL never fires and a child that ignores SIGTERM never settles,
      // leaking the scheduler's host-wide subprocess slot forever. Check actual
      // termination instead.
      killEscalationId = setTimeout(() => {
        if (proc.exitCode === null && proc.signalCode === null) {
          sendSignal("SIGKILL");
        }
      }, SIGKILL_ESCALATION_MS);
      // Don't hold the event loop open just to maybe escalate.
      killEscalationId.unref?.();
    };

    // Pass our own termination on to the group, then die of the same signal.
    const forwardSignal = (sig: NodeJS.Signals) => {
      sendSignal(sig);
      removeForwarders();
      process.kill(process.pid, sig);
    };
    const removeForwarders = () => {
      process.removeListener("SIGINT", forwardSignal);
      process.removeListener("SIGTERM", forwardSignal);
    };
    if (killGroup) {
      process.on("SIGINT", forwardSignal);
      process.on("SIGTERM", forwardSignal);
    }

    const signal = options?.signal;
    if (signal) {
      if (signal.aborted) {
        killProcess();
      } else {
        signal.addEventListener("abort", killProcess, { once: true });
      }
    }

    if (options?.timeout && options.timeout > 0) {
      timeoutId = setTimeout(killProcess, options.timeout);
    }

    // Accumulate a chunk while keeping the buffer strictly under `maxBuffer`
    // (and thus under V8's max string length). On the first overflow keep the
    // head, append a marker, flag truncation, and kill the child so a runaway
    // producer can't keep streaming. Later chunks are dropped.
    const appendBounded = (current: string, chunk: string): string => {
      if (truncated) return current;
      if (current.length + chunk.length <= maxBuffer) return current + chunk;
      const remaining = Math.max(0, maxBuffer - current.length);
      truncated = true;
      killProcess();
      return current + chunk.slice(0, remaining) + TRUNCATION_MARKER;
    };

    // D1: decode with a stateful StringDecoder rather than calling
    // `chunk.toString()` per chunk. Per-chunk decoding turns any multi-byte
    // codepoint straddling a chunk boundary into U+FFFD, which can make a
    // `--mode json` line fail JSON.parse in formatDedicatedRunOutput — silently
    // dropping events (including `agent_end`, whose absence is read as failure).
    proc.stdout?.setEncoding("utf8");
    proc.stderr?.setEncoding("utf8");

    proc.stdout?.on("data", (chunk: string) => {
      stdout = appendBounded(stdout, chunk);
    });
    proc.stderr?.on("data", (chunk: string) => {
      stderr = appendBounded(stderr, chunk);
    });

    const settle = (code: number, exitSignal?: NodeJS.Signals) => {
      if (settled) return;
      settled = true;
      removeForwarders();
      if (timeoutId) clearTimeout(timeoutId);
      if (killEscalationId) clearTimeout(killEscalationId);
      signal?.removeEventListener("abort", killProcess);
      resolve({ stdout, stderr, code, killed, truncated, ...(exitSignal ? { signal: exitSignal } : {}) });
    };

    waitForChildProcess(proc)
      .then(async (code) => {
        // The direct child is gone, but on a kill the rest of its group may still
        // be cleaning up, or ignoring SIGTERM.
        if (killed && killGroup && proc.pid !== undefined) {
          await waitForGroupExit(proc.pid, killedAt + SIGKILL_ESCALATION_MS);
        }
        settle(code ?? 0, killed ? undefined : (proc.signalCode ?? undefined));
      })
      .catch((error: unknown) => {
        // Spawn error (ENOENT, EACCES, ...). D3: pi-mono discards the reason and
        // resolves with empty streams, leaving the scheduler to record a
        // header-only run with no explanation. Keep the message.
        const message = error instanceof Error ? error.message : String(error);
        if (!stderr) stderr = message;
        settle(1);
      });
  });
};

/**
 * Resolve how to invoke `pi` for a child run, preferring the *same* binary that
 * is hosting us over whatever `pi` happens to be on PATH.
 *
 * Mirrors pi-mono's `getPiInvocation()`
 * (packages/coding-agent/examples/extensions/subagent/index.ts).
 */
export function resolvePiInvocation(args: string[]): { command: string; args: string[] } {
  const entry = process.argv[1];
  // A Bun single-file executable reports a virtual script path that cannot be
  // re-executed; fall through to the binary/PATH cases below.
  if (entry && !entry.startsWith("/$bunfs/root/")) {
    return { command: process.execPath, args: [entry, ...args] };
  }
  const execName = path.basename(process.execPath).toLowerCase();
  if (execName !== "node" && execName !== "node.exe" && execName !== "bun" && execName !== "bun.exe") {
    // We are the compiled `pi` binary itself.
    return { command: process.execPath, args };
  }
  return { command: "pi", args };
}
