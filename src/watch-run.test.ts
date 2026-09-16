import { describe, it, expect, beforeEach, afterEach } from "vitest";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import {
  createTailer,
  formatDuration,
  listSessionFiles,
  oneLine,
  parseArgs,
  pendingLabel,
  renderEntry,
  stringifyContent,
  summarizeArgs,
  truncate,
  type Palette,
  type RenderOptions,
} from "./watch-run.js";

const PLAIN: Palette = {
  dim: (s) => s,
  bold: (s) => s,
  cyan: (s) => s,
  green: (s) => s,
  yellow: (s) => s,
  red: (s) => s,
};

const OPTIONS: RenderOptions = { palette: PLAIN, width: 120, full: false, thinking: true };

function entry(timestamp: string, message: Record<string, unknown>): Record<string, unknown> {
  return { type: "message", id: "x", parentId: null, timestamp, message };
}

let tmp: string;

beforeEach(() => {
  tmp = fs.mkdtempSync(path.join(os.tmpdir(), "watch-run-"));
});

afterEach(() => {
  fs.rmSync(tmp, { recursive: true, force: true });
});

describe("formatDuration", () => {
  it("scales from seconds to hours", () => {
    expect(formatDuration(0)).toBe("0s");
    expect(formatDuration(45_000)).toBe("45s");
    expect(formatDuration(60_000)).toBe("1m");
    expect(formatDuration(90_000)).toBe("1m30s");
    expect(formatDuration(3_600_000)).toBe("1h");
    expect(formatDuration(5_400_000)).toBe("1h30m");
  });

  it("never renders a negative duration", () => {
    expect(formatDuration(-5000)).toBe("0s");
  });
});

describe("summarizeArgs", () => {
  it("unwraps a lone string field so a command reads bare", () => {
    expect(summarizeArgs({ command: "npm test" })).toBe("npm test");
  });

  it("keeps JSON when there is more than one field", () => {
    expect(summarizeArgs({ path: "a.ts", limit: 10 })).toBe('{"path":"a.ts","limit":10}');
  });

  it("keeps JSON when the lone field is not a string", () => {
    expect(summarizeArgs({ count: 3 })).toBe('{"count":3}');
  });

  it("handles missing and primitive arguments", () => {
    expect(summarizeArgs(undefined)).toBe("");
    expect(summarizeArgs(null)).toBe("");
    expect(summarizeArgs("raw")).toBe("raw");
  });
});

describe("stringifyContent", () => {
  it("passes strings through and joins text blocks", () => {
    expect(stringifyContent("hello")).toBe("hello");
    expect(stringifyContent([{ type: "text", text: "a" }, { type: "text", text: "b" }])).toBe("a\nb");
  });

  it("ignores blocks without text", () => {
    expect(stringifyContent([{ type: "toolCall", name: "bash" }])).toBe("");
  });
});

describe("oneLine / truncate", () => {
  it("collapses whitespace", () => {
    expect(oneLine("  a\n\n  b  \t c ")).toBe("a b c");
  });

  it("truncates with an ellipsis only when over the limit", () => {
    expect(truncate("abcdef", 10)).toBe("abcdef");
    expect(truncate("abcdef", 4)).toBe("abc…");
  });
});

describe("renderEntry", () => {
  it("shows the gap since the previous entry", () => {
    const previous = new Date("2026-09-16T05:30:00.000Z").getTime();
    const rows = renderEntry(
      entry("2026-09-16T05:32:30.000Z", { role: "assistant", content: [{ type: "text", text: "done" }] }),
      previous,
      OPTIONS
    );
    expect(rows).toHaveLength(1);
    expect(rows[0]).toContain("+2m30s");
    expect(rows[0]).toContain("assistant");
    expect(rows[0]).toContain("done");
  });

  it("omits the gap for the first entry", () => {
    const rows = renderEntry(
      entry("2026-09-16T05:30:00.000Z", { role: "user", content: "go" }),
      undefined,
      OPTIONS
    );
    expect(rows[0]).not.toContain("+");
    expect(rows[0]).toContain("user");
  });

  it("renders one row per content block", () => {
    const rows = renderEntry(
      entry("2026-09-16T05:30:00.000Z", {
        role: "assistant",
        content: [
          { type: "thinking", thinking: "let me look" },
          { type: "toolCall", name: "bash", arguments: { command: "git status" } },
        ],
      }),
      undefined,
      OPTIONS
    );
    expect(rows).toHaveLength(2);
    expect(rows[0]).toContain("thinking");
    expect(rows[1]).toContain("-> bash");
    expect(rows[1]).toContain("git status");
  });

  it("drops thinking blocks when disabled", () => {
    const rows = renderEntry(
      entry("2026-09-16T05:30:00.000Z", {
        role: "assistant",
        content: [{ type: "thinking", thinking: "quiet" }, { type: "text", text: "loud" }],
      }),
      undefined,
      { ...OPTIONS, thinking: false }
    );
    expect(rows).toHaveLength(1);
    expect(rows[0]).toContain("loud");
  });

  it("surfaces a provider error carried on an empty assistant message", () => {
    // The exact shape a timed-out llama.cpp request produces.
    const rows = renderEntry(
      entry("2026-09-16T05:40:38.276Z", {
        role: "assistant",
        content: [],
        stopReason: "error",
        errorMessage: "Request timed out.",
      }),
      undefined,
      OPTIONS
    );
    expect(rows).toHaveLength(1);
    expect(rows[0]).toContain("error");
    expect(rows[0]).toContain("Request timed out.");
  });

  it("summarises a tool result by line count, and quotes errors", () => {
    const ok = renderEntry(
      entry("2026-09-16T05:30:00.000Z", { role: "toolResult", toolName: "bash", content: "a\nb\nc" }),
      undefined,
      OPTIONS
    );
    expect(ok[0]).toContain("<- bash");
    expect(ok[0]).toContain("ok, 3 lines");

    const failed = renderEntry(
      entry("2026-09-16T05:30:00.000Z", {
        role: "toolResult",
        toolName: "bash",
        content: "boom",
        isError: true,
      }),
      undefined,
      OPTIONS
    );
    expect(failed[0]).toContain("ERROR boom");
  });

  it("preserves internal newlines in full mode", () => {
    const rows = renderEntry(
      entry("2026-09-16T05:30:00.000Z", { role: "user", content: "one\ntwo" }),
      undefined,
      { ...OPTIONS, full: true }
    );
    expect(rows).toHaveLength(2);
    expect(rows[1]).toContain("two");
  });

  it("does not crash on a malformed entry", () => {
    expect(() => renderEntry({ type: "message" }, undefined, OPTIONS)).not.toThrow();
    expect(() => renderEntry({ type: "compaction" }, undefined, OPTIONS)).not.toThrow();
    expect(renderEntry({ type: "message", timestamp: "not-a-date" }, undefined, OPTIONS)[0]).toContain("--:--:--");
  });
});

describe("pendingLabel", () => {
  it("names the tool when a turn ended on a tool call", () => {
    expect(
      pendingLabel(
        entry("t", { role: "assistant", content: [{ type: "toolCall", name: "bash", arguments: {} }] })
      )
    ).toBe("running bash");
  });

  it("reports generating after a tool result", () => {
    expect(pendingLabel(entry("t", { role: "toolResult", toolName: "bash", content: "" }))).toBe("generating");
  });

  it("reports a likely finish when a turn ended on prose", () => {
    expect(
      pendingLabel(entry("t", { role: "assistant", content: [{ type: "text", text: "all done" }] }))
    ).toContain("idle");
  });

  it("handles having seen nothing yet", () => {
    expect(pendingLabel(undefined)).toBe("starting up");
  });
});

describe("createTailer", () => {
  it("returns nothing while the file does not exist yet", () => {
    const read = createTailer(path.join(tmp, "absent.jsonl"));
    expect(read()).toEqual([]);
  });

  it("emits only newly appended complete lines", () => {
    const file = path.join(tmp, "s.jsonl");
    fs.writeFileSync(file, '{"a":1}\n{"a":2}\n');
    const read = createTailer(file);
    expect(read()).toEqual(['{"a":1}', '{"a":2}']);
    expect(read()).toEqual([]);

    fs.appendFileSync(file, '{"a":3}\n');
    expect(read()).toEqual(['{"a":3}']);
  });

  it("holds a partial line until its newline arrives", () => {
    const file = path.join(tmp, "s.jsonl");
    fs.writeFileSync(file, '{"a":1}\n{"par');
    const read = createTailer(file);
    expect(read()).toEqual(['{"a":1}']);

    fs.appendFileSync(file, 'tial":true}\n');
    expect(read()).toEqual(['{"partial":true}']);
  });

  it("does not corrupt a multi-byte codepoint split across reads", () => {
    const file = path.join(tmp, "s.jsonl");
    const payload = Buffer.from('{"t":"日本語"}\n', "utf8");
    // Cut mid-codepoint so the first read ends on a continuation byte.
    fs.writeFileSync(file, payload.subarray(0, 9));
    const read = createTailer(file);
    expect(read()).toEqual([]);

    fs.appendFileSync(file, payload.subarray(9));
    expect(read()).toEqual(['{"t":"日本語"}']);
  });

  it("starts the file late, the way SessionManager does", () => {
    // _persist buffers until the first assistant message, then creates the file
    // with the whole backlog at once.
    const file = path.join(tmp, "s.jsonl");
    const read = createTailer(file);
    expect(read()).toEqual([]);

    fs.writeFileSync(file, '{"type":"session"}\n{"type":"message"}\n');
    expect(read()).toEqual(['{"type":"session"}', '{"type":"message"}']);
  });
});

describe("listSessionFiles", () => {
  it("returns an empty list for a missing directory", () => {
    expect(listSessionFiles(path.join(tmp, "nope"))).toEqual([]);
  });

  it("sorts newest first and ignores non-jsonl files", () => {
    fs.writeFileSync(path.join(tmp, "old.jsonl"), "x\n");
    fs.writeFileSync(path.join(tmp, "new.jsonl"), "y\n");
    fs.writeFileSync(path.join(tmp, "notes.txt"), "z\n");
    fs.utimesSync(path.join(tmp, "old.jsonl"), new Date(1000), new Date(1000));
    fs.utimesSync(path.join(tmp, "new.jsonl"), new Date(9000), new Date(9000));

    const files = listSessionFiles(tmp);
    expect(files.map((f) => f.name)).toEqual(["new.jsonl", "old.jsonl"]);
  });
});

describe("parseArgs", () => {
  it("defaults to following the newest run with thinking shown", () => {
    const options = parseArgs([]);
    expect(options.list).toBe(false);
    expect(options.wait).toBe(false);
    expect(options.once).toBe(false);
    expect(options.thinking).toBe(true);
    expect(options.dir).toContain("schedule-prompt-sessions");
  });

  it("accepts the flags and their short forms", () => {
    const options = parseArgs(["-w", "--no-thinking", "--full", "--interval", "250", "--dir", "/tmp/x"]);
    expect(options.wait).toBe(true);
    expect(options.thinking).toBe(false);
    expect(options.full).toBe(true);
    expect(options.pollMs).toBe(250);
    expect(options.dir).toBe("/tmp/x");
  });

  it("rejects unknown arguments and bad values", () => {
    expect(() => parseArgs(["--nope"])).toThrow(/unknown argument/);
    expect(() => parseArgs(["--interval", "0"])).toThrow(/positive/);
    expect(() => parseArgs(["--file"])).toThrow(/needs a value/);
  });
});
