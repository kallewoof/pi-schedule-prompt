# pi-schedule-prompt

A "Heartbeat" like prompt scheduling [Pi](https://pi.dev) extension that allows the Agent to self-schedule future prompts to execute at specific times or intervals - for reminders, deferred tasks, and recurring automation.


<img width="600"  alt="image" src="https://github.com/tintinweb/pi-schedule-prompt/raw/master/media/screenshot.png" />




https://github.com/user-attachments/assets/8c723cc4-cf3e-4b6a-abf5-85d4f46c73ba

> **Status:** Production-ready. Natural language scheduling with cron expressions, intervals, relative time, and one-shot timers.

Schedule future prompts with natural language:
- **"schedule 'analyze logs' every hour"** (recurring)
- **"remind me to review PR in 30 minutes"** (one-time)
- **"defer that task until tomorrow at 9am"** (specific time)

## Features

### Core `schedule_prompt` Tool
- **Natural language scheduling**: "schedule X in 5 minutes", "every hour do Y"
- **Multiple formats**: Cron expressions, intervals, ISO timestamps, relative time (+5m, +1h)
- **Job types**: 
  - **Recurring** (cron/interval) — repeats automatically
  - **One-shot** (once) — runs once then auto-disables
- **Actions**: add, remove, list, enable, disable, update, cleanup
- **Auto-cleanup**: Removes disabled jobs on session exit

### Use Cases

#### Schedule (Recurring Tasks)
Execute prompts repeatedly at set intervals:
```
"schedule 'check build status' every 5 minutes"
"run 'analyze metrics' every hour"
"execute 'daily summary' at midnight every day"
```

#### Remind (One-time Notifications)
Get prompted to do something once at a specific time:
```
"remind me to review the PR in 30 minutes"
"remind me to check deployment status in 1 hour"
"remind me tomorrow at 9am to follow up on the issue"
```


### Enhanced Pi Features
- ✓ **Live widget** below editor showing active schedules (auto-hides when empty)
- ✓ **Human-readable display**: "every minute", "daily at 9:00" instead of raw cron expressions
- ✓ **Status tracking**: next run, last run, execution count, errors, prompt preview
- ✓ **Flexible scheduling**: 6-field cron, intervals (5m, 1h), relative time (+10s), ISO timestamps
- ✓ **User commands**: `/schedule-prompt` interactive menu with widget visibility toggle
- ✓ **Safety features**: duplicate name prevention, infinite loop detection, past timestamp handling
- ✓ **Context-aware routing**: in multi-context RPC mode, jobs fire back into the conversation that created them (e.g. the Signal thread or group)
- ✓ **Reasoning prefill**: prime a job's run with the opening of the model's chain of thought, so a complex job starts from the right approach

### Command mode (skip the agent)

A large fraction of scheduled prompts don't need the agent at all — plain reminders, external sends, or script invocations. Pass `command: true` and the `prompt` field is executed as a shell command via `bash -c` instead of being sent to the agent as a user message.

```
"remind me to stretch in 10 minutes"
  → schedule="+10m", prompt='echo "Time to stretch"', command=true

"send me a Signal message every hour reminding me to drink water"
  → schedule="1h", jobType=interval,
    prompt='signal-cli -u +1234567890 send -m "Drink water" +1234567890',
    command=true

"run the nightly backup script at 3am"
  → schedule="0 0 3 * * *", prompt='/usr/local/bin/backup.sh', command=true
```

- **Runs from the system crontab, not inside pi.** pi stores the job and keeps one managed block per workspace in your crontab in sync with it (add/update/enable/disable/remove all work as usual, and `list` still shows it). The job fires whether or not pi is running.
- **Minute resolution:** a cron expression's seconds field must be a single value (`0 30 9 * * *`), intervals must be whole minutes, and one-time jobs are rounded up to the minute. Anything cron can't run is rejected when the job is created.
- **Output:** if the job was created from an RPC context (e.g. a Signal chat via pi-signal-messenger), non-empty output and failures go back to that chat through the `$PI_SCHEDULE_NOTIFY_COMMAND` hook captured at creation (JSON on stdin). Every run is stored in run history for `/schedule-prompt replay <jobId>`. The runner's own log is `.pi/schedule-prompts-cron.log`.
- **Environment:** the command runs in the workspace directory, with the PATH pi had when the entry was installed, plus `PI_SCHEDULE_JOB_ID`, `PI_SCHEDULE_JOB_NAME` and `PI_SCHEDULE_TARGET_CONTEXT`.
- **Timeout:** 2 hours. The command and everything it started are stopped (SIGTERM, then SIGKILL after 5 seconds), except processes that moved to their own session or process group.
- **Killed commands:** a command killed by a signal from outside counts as failed (exit code 128 + signal number).
- **Exit code:** non-zero → job marked `error`; `guaranteed=true` retries every 10 minutes for up to six total attempts per fire.
- **Mutually exclusive** with `dedicatedContext: true` — pick one isolation mode.
- The recursive-scheduling block still applies on the caller side, but command jobs cannot themselves call any tools, so they cannot re-schedule.
- **Requires** `crontab` and Node ≥ 23.6 (the runner is TypeScript executed directly).

Prefer command mode whenever the task can be expressed as a one-liner; reserve the default (agent mode) for prompts that actually need the agent to reason, plan, or call tools.

#### Plain reminders on the NAS

With `EQUILIBERATE_URL` set, a command job that is exactly `echo` with a literal text (no variables, substitutions, escapes, pipes, redirects or further commands) is handed to EquiLiberate's scheduled-messages API, so it arrives even while this machine is off. The extension decides that; the tool result and `list` say where a job is. Everything else stays in the crontab, including intervals and cron schedules when this machine is not in the `Asia/Tokyo` time zone.

| Chat | Credential |
|---|---|
| Group | `AGENT_TOKEN` from the environment (family token, groups only) |
| Private chat | the personal grant, only for its own number and only when the change is made in that chat |
| Private chat without a grant | none: its reminders stay in the crontab |

The personal grant is read from `~/.config/pi-schedule-prompt/nas-grant.json` (or `$PI_SCHEDULE_NAS_GRANT_FILE`), which must have mode 600: `{"recipient": "+<number>", "token": "<token>"}`, or a list of these for several people. It is not in the environment because every chat's pi, and every command it runs, inherits that. Commands run as the same user, though, so the file mode does not stop an agent with shell access from reading it; that takes a guardrail on the path.

If the NAS refuses or does not answer, the action fails with its message and nothing is changed. It never falls back to the crontab by itself.

To move existing reminders, run this in the workspace, with the same environment as pi (here from its `.env`). It only shows what would move until you add `--confirm`:

```bash
node --env-file=.env --disable-warning=MODULE_TYPELESS_PACKAGE_JSON <path to this repo>/src/to-nas.ts
```

#### Command failure notifications

To enable fallback Signal alerts for all your workspaces:

1. Run `crontab -e` as the same user who owns the scheduled jobs. This opens that user's actual crontab in an editor.
2. Paste the following line at the top, above the first `# >>> pi-schedule-prompt` block. Use the plain `NAME="value"` syntax shown here, without a shell `export` prefix.

   ```cron
   PI_SCHEDULE_FAILURE_COMMAND="/path/to/node /path/to/pi-signal-messenger/scheduled-notify.js --env /path/to/deployment/.env --to RECIPIENT --failure-hook"
   ```

3. Replace the three example paths with absolute paths on your machine. The `--env` path points to the Signal deployment's existing `.env` file. Replace `RECIPIENT` with the fallback chat's phone number (including the country code) or base64url group ID.
4. Save and close the editor. Run `crontab -l` to verify that the line appears above the managed job entries. Cron supplies it to subsequent scheduled runs.

The runner pipes JSON to the hook through `bash -c`. A job's saved `notifyCommand` takes precedence over the global fallback. Each attempt still has a run-history record. Intermediate retry failures stay silent.

| Event | When | Destination |
| --- | --- | --- |
| Success (no event) | First attempt succeeds with output | Job hook, if configured. Signal forwards stdout. |
| `failed` | First failure | Job hook or fallback, with retry delay if another attempt is pending. |
| `gave-up` | Guaranteed job exhausts its cap | Job hook or fallback. At a cap of one, this is the only event. |
| `recovered` | A retry succeeds | Job hook or fallback. Only the job hook posts stdout. |
| `missed` | Cron fires too late for a non-guaranteed once-job | Job hook or fallback, with the original schedule. |
| `notify-failed` | The job hook fails or times out | Fallback only. A failure here is recorded in the cron log. |

The default is six attempts per fire (one run plus five retries). To change it, add a separate line such as `PI_SCHEDULE_MAX_ATTEMPTS=2` beside the failure-hook line in `crontab -e`. Invalid values use the default. A recurring job gets a fresh allowance on its next fire. A guaranteed once-job that exhausts its allowance is disabled and removed from the crontab. Each retry executes the entire command, including any side effects that already succeeded.

### Reasoning prefill (priming a job)

A scheduled prompt arrives with no conversation behind it: the model sees the task and nothing about how you want it approached. The optional `prefill` parameter fixes that by supplying the *opening of the model's own reasoning* for the run, which it then continues:

```
"every morning, triage yesterday's CI failures — and start by checking whether
 the failure is already tracked before you open anything"
  → schedule="0 0 8 * * *",
    prompt="Triage yesterday's CI failures.",
    prefill="Before opening any issue I should check the tracker for an existing report of this failure."
```

- Applies to every agent-mode path: the main session, a routed RPC context, and `dedicatedContext` / `standalone` subprocess runs (passed through as `--prefill-thinking`).
- **Rejected with `command: true`** — a shell command runs no model, so there is nothing to prime.
- Update a job's prefill with `action="update"` and a new `prefill`; pass `prefill=""` to clear it.
- Requires pi's response/reasoning prefill support. Only endpoints that accept replayable reasoning carry it (OpenAI-compatible completions such as llama.cpp, vLLM, DeepSeek); elsewhere pi drops it rather than sending something the API would reject and the job runs exactly as it would have — priming is an optimization, never a precondition. A fired prompt that has to wait behind a turn already in progress keeps its prefill and is primed when it is delivered, so a job is never primed on one run and unprimed on the next.

Keep it short and directional ("check X first", "the answer belongs in Y"). It primes the reasoning, not the answer, so it never appears in what the model says.

### Context-aware routing (multi-context RPC mode)

When pi runs in `--mode rpc` with named context sessions (used by bridges like `pi-signal-messenger` where each Signal thread or group is a separate context), `schedule_prompt` automatically captures `ctx.context` at job-creation time and stores it on the job as `targetContext`.

When the job fires, the scheduler delivers the prompt back into that same context session via `pi.sendUserMessageToContext` / `pi.sendMessageToContext` instead of the default session. This keeps each conversation's scheduled prompts (and their replies) isolated to the thread that requested them.

Falls back to the default session when:
- The pi runtime does not expose context routing (older versions, non-RPC modes)
- `ctx.context` is `undefined` (job was created from the main session)

No user action is needed — the routing is transparent.

## Install

**Option A — Install from npm:**
```bash
pi install npm:pi-schedule-prompt
```

**Option B — Load directly (dev):**
```bash
pi -e ~/projects/pi-cron-schedule/src/index.ts
```

**Option C — Install from local folder:**
```bash
pi install ~/projects/pi-cron-schedule
```

Then run `pi` normally; the extension auto-discovers.

## Usage

### LLM-driven (automatic)

The agent automatically uses `schedule_prompt` when you want to schedule, defer, or be reminded:

```
You: Remind me to check the deployment logs in 10 minutes

Agent: [calls schedule_prompt with schedule="+10m", prompt="check the deployment logs"]
✓ Scheduled job "abc123" to run in 10 minutes
```

The widget displays below your editor (only when jobs exist):

```
 Scheduled Prompts (3 jobs)
  ✓ check-logs    every hour      check deployment logs     in 45m    12m ago  5
  ✗ daily-report  daily           analyze metrics           in 8h     never    0
  ✓ review-pr     Feb 13 15:30    review PR #123            in 2h     never    0
```

### Manual commands

| Command | Description |
|---------|-------------|
| `/schedule-prompt` | Interactive menu: view/add/toggle/remove jobs, cleanup, toggle widget visibility |

### Schedule Formats

The tool accepts multiple time formats:

| Format | Example | Type | Description |
|--------|---------|------|-------------|
| **Relative time** | `+5m`, `+1h`, `+30s`, `+2d` | once | Runs once after delay |
| **Interval** | `5m`, `1h`, `30s`, `2d` | interval | Repeats at interval |
| **ISO timestamp** | `2026-02-13T15:30:00Z` | once | Runs once at exact time |
| **Cron expression** | `0 */5 * * * *` | cron | Runs on cron schedule |

**Cron format** (6 fields - **must include seconds**):
```
┌─ second (0-59)
│ ┌─ minute (0-59)
│ │ ┌─ hour (0-23)
│ │ │ ┌─ day of month (1-31)
│ │ │ │ ┌─ month (1-12)
│ │ │ │ │ ┌─ day of week (0-6, Sun-Sat)
│ │ │ │ │ │
0 * * * * *   → every minute
0 0 * * * *   → every hour
0 */5 * * * * → every 5 minutes
0 0 0 * * *   → daily at midnight
0 0 9 * * 1-5 → 9am on weekdays
* * * * * *   → every second
```

**Note:** Traditional 5-field cron expressions (without seconds) are not supported. Use `0 * * * * *` for "every minute", not `* * * * *`.

## How It Works

**Storage:**
- File-based persistence at `.pi/schedule-prompts.json` (project-local)
- Atomic writes prevent corruption
- Auto-creates directory structure

**Scheduler:**
- Uses `croner` library for cron expressions
- Native `setTimeout`/`setInterval` for intervals and one-shots
- Tracks: next run, last run, execution count, status (running/success/error)

**Execution:**
- Sends scheduled prompt as user message to Pi agent
- Displays custom message showing what was triggered
- Updates job statistics after each run

**Safety:**
- **Infinite loop prevention**: Blocks scheduled jobs from creating more schedules
- **Past timestamp detection**: Auto-disables jobs scheduled in the past
- **Duplicate names**: Prevents name collisions
- **Auto-cleanup**: Removes disabled jobs on exit

**Widget:**
- Auto-hides when no jobs configured
- Shows: status icon, name, schedule (human-readable), prompt (truncated), next run, last run, run count
- Human-readable formatting: "every minute", "daily", "Feb 13 15:30" instead of raw cron/ISO
- Auto-refreshes every 30 seconds
- Toggleable visibility via `/schedule-prompt` menu
- Status icons: `✓` enabled, `✗` disabled, `⟳` running, `!` error

## Examples

### One-time reminders
```
"remind me to check logs in 5 minutes"
  → schedule="+5m", type=once

"schedule 'review metrics' for 3pm today"
  → schedule="2026-02-13T15:00:00Z", type=once
```

### Recurring tasks
```
"analyze error rates every 10 minutes"
  → schedule="10m", type=interval

"run daily summary at midnight"
  → schedule="0 0 0 * * *", type=cron

"check build status every hour"
  → schedule="0 0 * * * *", type=cron

"execute every minute"
  → schedule="0 * * * * *", type=cron
```

### Heartbeat monitoring
```
"check system health every 5 minutes"
  → schedule="5m", type=interval
```

### Watching a run in progress

Dedicated and standalone jobs run in a `pi --mode json` subprocess whose output is
only rendered once the run finishes, so a long run is opaque from inside pi —
`/schedule-prompt ps` shows a name and an elapsed counter and nothing else.

`src/watch-run.ts` tails the subprocess's own session JSONL as it is written and
prints one row per entry, with the gap since the previous one, so it is obvious
where the time is going:

```bash
./src/watch-run.ts             # follow the most recent run
./src/watch-run.ts --wait      # wait for the next run to start, then follow
./src/watch-run.ts --once      # dump what is on disk and exit
./src/watch-run.ts --list      # list recorded runs, newest first
```

```
15:00:01     +1s  user      Review the open TODOs and write a report.
                  llamacpp/rotund:31b
15:01:12  +1m12s  thinking  I should start by looking at the context directory…
                  -> bash   cat context/TODO.md
15:01:14     +2s  <- bash   ok, 3 lines
15:08:41  +7m27s  -> bash   npm test
                  ... running bash for 4m30s
```

While an entry is still in progress nothing is appended to the session file, so
the heartbeat line reports what is outstanding and for how long. Note the session
file is created only once the run produces its first assistant message, so a
freshly started run shows nothing for a moment.

It is a separate process on purpose: it keeps working while the pi session is
mid-turn, it can sit in another terminal instead of taking over the editor, it
outlives the session, and it still works when the extension itself is what you
are debugging. Needs Node >= 23.6 (it runs the TypeScript directly, no build).

## Development

**TypeScript check:**
```bash
npx tsc --noEmit
```

**Test with Pi:**
```bash
pi -e ./src/index.ts
```

## Project Structure

```
src/
  types.ts          # CronJob, CronJobType, CronToolParams
  storage.ts        # File-based persistence (.pi/schedule-prompts.json)
  scheduler.ts      # Core scheduling engine with croner
  tool.ts           # schedule_prompt tool definition
  ui/
    cron-widget.ts  # Live status widget below editor
  index.ts          # Extension entry point
  watch-run.ts      # CLI: follow a dedicated/standalone run as it happens
```

## License

MIT (see [LICENSE](LICENSE))

## Author

[tintinweb](https://github.com/tintinweb)
