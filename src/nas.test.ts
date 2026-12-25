import { execFileSync } from "node:child_process";
import { describe, expect, it } from "vitest";
import { bareEchoText, recipientOf } from "./nas.js";

describe("bareEchoText", () => {
  it.each([
    [`echo "Take out the trash"`, "Take out the trash"],
    [`echo 'costs $5 \`now\`'`, "costs $5 `now`"],
    [`echo Water   the plants`, "Water the plants"],
    [`  echo "🔔 薬を飲む, ok?"  `, "🔔 薬を飲む, ok?"],
    [`echo 'It'"'"'s time'`, "It's time"],
    [`echo "a & b; c | d > e (f) #g"`, "a & b; c | d > e (f) #g"],
    [`echo "two\nlines"`, "two\nlines"],
    [`echo "" x`, " x"],
  ])("%s", (command, text) => {
    expect(bareEchoText(command)).toBe(text);
    // What bash really prints.
    expect(execFileSync("bash", ["-c", command], { encoding: "utf-8" })).toBe(`${text}\n`);
  });

  it.each([
    `echo "$(date)"`, "echo `date`", `echo "$HOME"`, `echo $HOME`, `echo a | cat`, `echo a > f`, `echo a; ls`,
    `echo a && ls`, `echo a & ls`, `echo a\nls`, `echo "a\\tb"`, `echo a\\ b`, `echo *.md`, `echo ~`, `echo {a,b}`,
    `echo a # b`, `echo -n a`, `echo -e "a"`, `echo "open`, `echo`, `echo ""`, `echo <(ls)`, `FOO=1 echo a`,
    `echoes a`, `/bin/echo a`, `python x.py`, `echo "a" "\${b}"`, `echo !!`,
  ])("stays local: %s", (command) => {
    expect(bareEchoText(command)).toBeUndefined();
  });

  it("agrees with bash on random commands", () => {
    const parts = ["a", "bc", " ", "  ", "'", '"', "'x y'", '"p q"', "é", ",", ".", "-", "$", "\\", "%", ":", "/", "@", "+", "1", "\n", "*", "#"];
    let state = 7;
    const next = (n: number) => (state = (state * 48271) % 2147483647) % n;
    const accepted: string[] = [];
    while (accepted.length < 300) {
      const command = `echo ${Array.from({ length: 1 + next(7) }, () => parts[next(parts.length)]).join("")}`;
      if (bareEchoText(command) !== undefined) accepted.push(command);
    }
    // One bash for all: every output ends with a separator that no command contains.
    const script = accepted.map((command) => `${command}\nprintf '\\0'`).join("\n");
    const outputs = execFileSync("bash", ["-c", script], { encoding: "utf-8", cwd: "/" }).split("\0");
    accepted.forEach((command, i) => expect(outputs[i], command).toBe(`${bareEchoText(command)}\n`));
  });
});

describe("recipientOf", () => {
  it("turns a group's context into the id that signal-cli uses", () => {
    const groupId = Buffer.alloc(32, 0xfb).toString("base64"); // has + and /
    const context = groupId.replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
    expect(recipientOf(context)).toBe(`group.${Buffer.from(groupId).toString("base64")}`);
  });
  it.each([["+819012345678", "+819012345678"], ["my-session", undefined], [undefined, undefined]])("%s", (context, recipient) => {
    expect(recipientOf(context)).toBe(recipient);
  });
});
