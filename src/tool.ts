import type { ToolDefinition, Theme } from "@mariozechner/pi-coding-agent";
import { Text } from "@mariozechner/pi-tui";
import { nanoid } from "nanoid";
import type { CronToolParamsType, CronToolDetails, CronJob, CronJobType } from "./types.js";
import { CronToolParams } from "./types.js";
import type { CronStorage } from "./storage.js";
import { CronScheduler } from "./scheduler.js";
import { isSentByNas, placeJob, type Placement } from "./nas.js";
import { NOTIFY_COMMAND_ENV, nextCronFire, toCrontabSchedule } from "./cron.js";

/**
 * Command jobs run from the system crontab, so a schedule cron can't express
 * (sub-minute cron seconds or intervals, croner-only syntax) must be refused
 * now — accepted, it would be stored but never run.
 */
function assertCrontabCompatible(job: Pick<CronJob, "type" | "schedule" | "intervalMs" | "createdAt">): void {
  const sched = toCrontabSchedule(job);
  if ("error" in sched) {
    throw new Error(`command=true: ${sched.error}`);
  }
}
import { formatLocalDateTime, formatISOLocal, formatRelativeHint, formatSchedule, sortJobsByNextRun } from "./utils.js";

/** Tells the agent where a command job went. Empty for other jobs. */
function whereItRuns(job: CronJob, placement: Placement): string {
  if (!job.command || !job.enabled) return "";
  if (job.nasId) return `\nRuns from: the NAS (scheduled message ${job.nasId}); it is sent even while this machine is off`;
  const first = nextCronFire(job);
  const why = placement.reason ? `. Not on the NAS: ${placement.reason}` : "";
  return `\nRuns from: system crontab on this machine${first ? ` (first run ${formatLocalDateTime(first)})` : ""}${why}`;
}

const ALREADY_GONE = "\nThe NAS did not have its message any more.";

/**
 * Cron has no year, so a date in it ("0 0 9 21 12 *") comes back every year. Agents
 * write that for one-time reminders, so say it where they see it.
 */
function yearlyNote(job: Pick<CronJob, "type" | "schedule">): string {
  if (job.type !== "cron") return "";
  const [, , , day, month, weekday] = job.schedule.trim().split(/\s+/);
  const repeatsYearly = /^\d+$/.test(day ?? "") && /^(\d+|[a-z]{3})$/i.test(month ?? "") && /^[*?]$/.test(weekday ?? "");
  return repeatsYearly
    ? "\n⚠ This repeats EVERY YEAR on that date. Unless the user asked for that, change it now: action='update' with jobType='once' and an ISO timestamp as schedule."
    : "";
}

/**
 * Create the schedule_prompt tool definition
 */
export function createCronTool(
  getStorage: () => CronStorage,
  getScheduler: () => CronScheduler
): ToolDefinition<typeof CronToolParams, CronToolDetails> {
  return {
    name: "schedule_prompt",
    label: "Schedule Prompt",
    description:
      "Schedule prompts at times/intervals. For action='add', provide schedule+prompt and optionally jobType ('cron'=recurring default, 'once'=single-shot, 'interval'=repeating). For something on one particular date use 'once' with an ISO timestamp: a cron date repeats every year. Schedule formats: 6-field cron ('0 * * * * *'=every minute), ISO timestamp, relative time (+10s,+5m,+1h), or interval (5m,1h). Actions: add(needs schedule+prompt), list, remove/enable/disable/update(need jobId), cleanup. Set command=true to run the prompt as a shell command via `bash -c` instead of invoking the agent — strongly preferred for plain reminders (use `echo \"do X\"`), Signal/email sends, and script runs. command jobs are installed in the system crontab (they run even when pi is down; minute resolution) and their non-empty output is delivered to the chat they were created from. A command that is exactly `echo` with a literal text may be placed on the NAS instead, where it is sent even while this machine is off; the result says where a job went, and a refusal by the NAS is an error to pass on, not something to work around. Reserve the default (command=false, agent mode) for prompts that actually need the agent to reason, plan, or call other tools. For an agent job whose approach matters, set prefill to the opening of the reasoning the model should continue from when it fires.",
    parameters: CronToolParams,

    async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
      const storage = getStorage();
      const scheduler = getScheduler();
      
      // Prevent recursive scheduling from within scheduled prompts
      if (params.action === "add") {
        const entries = ctx.sessionManager.getEntries();
        const recentEntries = entries.slice(-10); // Check last 10 entries
        const hasScheduledPrompt = recentEntries.some(
          (entry) => entry.type === "custom" && entry.customType === "scheduled_prompt"
        );
        
        if (hasScheduledPrompt) {
          throw new Error(
            "Cannot create scheduled prompts from within a scheduled prompt execution. This prevents infinite loops."
          );
        }
      }
      
      // The chat this call comes from. It decides which NAS credential may be used.
      const caller = (ctx as { context?: string }).context;

      /** Forget one-time messages that the NAS has sent. Best effort: they do no harm. */
      async function dropSentMessages(): Promise<void> {
        for (const job of storage.getAllJobs().filter((j) => isSentByNas(j))) {
          try {
            await placeJob(job, undefined, caller);
          } catch {
            continue;
          }
          if (storage.removeJob(job.id)) scheduler.removeJob(job.id);
        }
      }

      const action = params.action;
      const details: CronToolDetails = {
        action,
        jobs: [],
        timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone,
      };

      function recordChange(job: CronJob) {
        details.jobId = job.id;
        details.jobName = job.name;
        // A persisted nextRun can predate this edit. Report the time computed by
        // the scheduler that owns the timer (including cron's minute rounding).
        const next = job.enabled && action !== "remove" ? scheduler.getNextRun(job.id) : null;
        details.jobs = [{ ...job, nextRun: next?.toISOString() }];
      }

      try {
        switch (action) {
          case "add": {
            if (!params.schedule || !params.prompt) {
              const missing = [];
              if (!params.schedule) missing.push("'schedule'");
              if (!params.prompt) missing.push("'prompt'");
              throw new Error(
                `Missing required parameters for add action: ${missing.join(" and ")}. You must provide both schedule (e.g., '+10s', '*/5 * * * * *') and prompt (the text to execute).`
              );
            }

            if (params.command && (params.dedicatedContext || params.standalone)) {
              throw new Error(
                "command=true is mutually exclusive with dedicatedContext / standalone — use one or the other."
              );
            }

            const prefill = params.prefill?.trim() || undefined;
            if (prefill && params.command) {
              throw new Error(
                "prefill primes the model's reasoning, so it is meaningless with command=true (the prompt runs as a shell command, no model involved). Drop one of the two."
              );
            }

            // Generate name if not provided
            const jobName = params.name || `job-${nanoid(6)}`;

            // Check for duplicate names
            if (storage.hasJobWithName(jobName)) {
              throw new Error(
                `A job named "${jobName}" already exists. Please use a different name or remove the existing job first.`
              );
            }

            const type = (params.jobType || "cron") as CronJobType;
            let intervalMs: number | undefined;
            let schedule = params.schedule;

            // Parse and validate based on type
            if (type === "interval") {
              const parsed = CronScheduler.parseInterval(params.schedule);
              intervalMs = parsed !== null ? parsed : undefined;
              if (!intervalMs) {
                throw new Error(
                  `Invalid interval format: ${params.schedule}. Use format like '5m', '1h', '30s'`
                );
              }
            } else if (type === "once") {
              // Check for relative time first (e.g., "+10s", "+5m")
              const relativeTime = CronScheduler.parseRelativeTime(params.schedule);
              if (relativeTime) {
                schedule = relativeTime;
              } else {
                // Try parsing as ISO timestamp
                const date = new Date(params.schedule);
                if (isNaN(date.getTime())) {
                  throw new Error(
                    `Invalid timestamp: ${params.schedule}. Use ISO format or relative time like '+10s', '+5m'`
                  );
                }
                schedule = date.toISOString();
                
                // Warn if scheduled in the past or very near future
                const now = Date.now();
                const delay = date.getTime() - now;
                if (delay < 0) {
                  throw new Error(
                    `Timestamp is in the past: ${schedule}. Current time: ${new Date().toISOString()}`
                  );
                } else if (delay < 5000) {
                  // Less than 5 seconds warning
                  throw new Error(
                    `Timestamp is too soon (${Math.round(delay / 1000)}s). For delays under 5s, use relative time like '+${Math.ceil(delay / 1000)}s' instead, or schedule at least 5s in the future.`
                  );
                }
              }
            } else {
              // Validate cron expression
              const validation = CronScheduler.validateCronExpression(params.schedule);
              if (!validation.valid) {
                throw new Error(`Invalid cron expression: ${validation.error}`);
              }
            }

            const now = new Date().toISOString();
            if (params.command) {
              assertCrontabCompatible({ type, schedule, intervalMs, createdAt: now });
            }
            const job: CronJob = {
              id: nanoid(10),
              name: jobName,
              schedule,
              prompt: params.prompt,
              enabled: true,
              type,
              intervalMs,
              createdAt: now,
              runCount: 0,
              description: params.jobDescription,
              guaranteed: params.guaranteed ?? false,
              dedicatedContext: params.dedicatedContext ?? false,
              standalone: params.standalone ?? false,
              command: params.command ?? false,
              prefill,
              targetContext: caller,
              // The runner starts under cron with none of pi's environment, so the
              // hook that delivers output (e.g. to Signal) is captured now.
              notifyCommand: params.command ? process.env[NOTIFY_COMMAND_ENV] || undefined : undefined,
            };

            const placement = await placeJob(undefined, job, caller);
            job.nasId = placement.nasId;
            storage.addJob(job);
            scheduler.addJob(job);
            recordChange(job);

            return {
              content: [
                {
                  type: "text",
                  text: `✓ Created cron job "${job.name}" (${job.id})\nType: ${job.type}\nSchedule: ${formatSchedule(job.type, job.schedule)}\n${job.command ? "Command ($): " : "Prompt: "}${job.prompt}${job.prefill ? `\nReasoning prefill: ${job.prefill}` : ""}${whereItRuns(job, placement)}${yearlyNote(job)}`,
                },
              ],
              details,
            };
          }

          case "remove": {
            if (!params.jobId) {
              throw new Error("jobId is required for remove action");
            }

            const job = storage.getJob(params.jobId);
            if (!job) {
              throw new Error(`Job not found: ${params.jobId}`);
            }

            const { alreadyGone } = await placeJob(job, undefined, caller);
            const removed = storage.removeJob(params.jobId);
            if (removed) {
              scheduler.removeJob(params.jobId);
              recordChange(job);

              return {
                content: [
                  {
                    type: "text",
                    text: `✓ Removed cron job "${job.name}" (${params.jobId})${alreadyGone ? ALREADY_GONE : ""}`,
                  },
                ],
                details,
              };
            }
            throw new Error(`Failed to remove job: ${params.jobId}`);
          }

          case "enable":
          case "disable": {
            if (!params.jobId) {
              throw new Error(`jobId is required for ${action} action`);
            }

            const job = storage.getJob(params.jobId);
            if (!job) {
              throw new Error(`Job not found: ${params.jobId}`);
            }

            const enabled = action === "enable";
            const placement = await placeJob(job, { ...job, enabled }, caller);
            const { nasId } = placement;
            if (!storage.updateJob(params.jobId, { enabled, nasId })) throw new Error(`Job not found: ${params.jobId}`);
            const updated = { ...job, enabled, nasId };
            scheduler.updateJob(params.jobId, updated);

            recordChange(updated);

            return {
              content: [
                {
                  type: "text",
                  text: `✓ ${enabled ? "Enabled" : "Disabled"} cron job "${job.name}" (${params.jobId})${whereItRuns(updated, placement)}${placement.alreadyGone ? ALREADY_GONE : ""}`,
                },
              ],
              details,
            };
          }

          case "cleanup": {
            await dropSentMessages();
            // Remove all disabled jobs
            const allJobs = storage.getAllJobs();
            const disabledJobs = allJobs.filter((j) => !j.enabled);
            
            if (disabledJobs.length === 0) {
              details.jobs = [];
              return {
                content: [
                  {
                    type: "text",
                    text: "No disabled jobs to clean up",
                  },
                ],
                details,
              };
            }

            for (const job of disabledJobs) {
              if (storage.removeJob(job.id)) {
                scheduler.removeJob(job.id);
                details.jobs.push(job);
              }
            }

            return {
              content: [
                {
                  type: "text",
                  text: `✓ Removed ${details.jobs.length} disabled job(s):\n${details.jobs.map((j) => `  - ${j.name} (${j.id})`).join("\n")}`,
                },
              ],
              details,
            };
          }

          case "update": {
            if (!params.jobId) {
              throw new Error("jobId is required for update action");
            }

            const job = storage.getJob(params.jobId);
            if (!job) {
              throw new Error(`Job not found: ${params.jobId}`);
            }

            const updates: Partial<CronJob> = {};
            if (params.name) updates.name = params.name;
            if (params.prompt) updates.prompt = params.prompt;
            if (params.jobDescription !== undefined) updates.description = params.jobDescription;
            if (params.guaranteed !== undefined) updates.guaranteed = params.guaranteed;
            if (params.dedicatedContext !== undefined) updates.dedicatedContext = params.dedicatedContext;
            if (params.standalone !== undefined) updates.standalone = params.standalone;
            if (params.command !== undefined) updates.command = params.command;
            // An empty string clears the prefill; that is the only way back to "unprimed".
            if (params.prefill !== undefined) updates.prefill = params.prefill.trim() || undefined;
            if (params.jobType) updates.type = params.jobType as CronJobType;

            const effectiveCommand = updates.command ?? job.command ?? false;
            const effectiveDedicated = updates.dedicatedContext ?? job.dedicatedContext ?? false;
            const effectiveStandalone = updates.standalone ?? job.standalone ?? false;
            if (effectiveCommand && (effectiveDedicated || effectiveStandalone)) {
              throw new Error(
                "command=true is mutually exclusive with dedicatedContext / standalone — use one or the other."
              );
            }

            const effectivePrefill = "prefill" in updates ? updates.prefill : job.prefill;
            if (effectivePrefill && effectiveCommand) {
              throw new Error(
                "prefill primes the model's reasoning, so it is meaningless with command=true (the prompt runs as a shell command, no model involved). Clear one of the two (pass prefill=\"\" to drop the prefill)."
              );
            }

            // Use the new type if being changed, otherwise keep existing
            const effectiveType = (updates.type ?? job.type) as CronJobType;

            // Clear intervalMs when switching away from interval
            if (updates.type && updates.type !== "interval" && job.type === "interval") {
              updates.intervalMs = undefined;
            }

            if (params.schedule) {
              if (effectiveType === "interval") {
                const parsed = CronScheduler.parseInterval(params.schedule);
                const intervalMs = parsed !== null ? parsed : undefined;
                if (!intervalMs) {
                  throw new Error(`Invalid interval format: ${params.schedule}`);
                }
                updates.schedule = params.schedule;
                updates.intervalMs = intervalMs;
              } else if (effectiveType === "once") {
                const relativeTime = CronScheduler.parseRelativeTime(params.schedule);
                if (relativeTime) {
                  updates.schedule = relativeTime;
                } else {
                  const date = new Date(params.schedule);
                  if (isNaN(date.getTime())) {
                    throw new Error(`Invalid timestamp: ${params.schedule}`);
                  }
                  updates.schedule = date.toISOString();
                }
              } else {
                const validation = CronScheduler.validateCronExpression(params.schedule);
                if (!validation.valid) {
                  throw new Error(`Invalid cron expression: ${validation.error}`);
                }
                updates.schedule = params.schedule;
              }
            }

            if (effectiveCommand) {
              assertCrontabCompatible({ ...job, ...updates });
              if (!job.notifyCommand && process.env[NOTIFY_COMMAND_ENV]) {
                updates.notifyCommand = process.env[NOTIFY_COMMAND_ENV];
              }
            }

            const placement = await placeJob(job, { ...job, ...updates }, caller);
            updates.nasId = placement.nasId;
            if (!storage.updateJob(params.jobId, updates)) throw new Error(`Job not found: ${params.jobId}`);
            const updated = { ...job, ...updates };
            scheduler.updateJob(params.jobId, updated);

            recordChange(updated);

            return {
              content: [
                {
                  type: "text",
                  text: `✓ Updated cron job "${updated.name}" (${params.jobId})${whereItRuns(updated, placement)}${placement.alreadyGone ? ALREADY_GONE : ""}${yearlyNote(updated)}`,
                },
              ],
              details,
            };
          }

          case "list": {
            await dropSentMessages();
            const jobs = storage.getAllJobs();

            if (jobs.length === 0) {
              details.jobs = [];
              return {
                content: [{ type: "text", text: "No cron jobs configured." }],
                details,
              };
            }

            const jobsWithNext = sortJobsByNextRun(jobs, id => scheduler.getNextRun(id));
            details.jobs = jobsWithNext.map(({ job }) => job);

            const lines = ["Configured cron jobs:", ""];
            for (const { job, nextRun } of jobsWithNext) {
              const status = job.enabled ? "✓" : "✗";
              const nextHint = nextRun ? formatRelativeHint(nextRun) : "";
              const nextStr = nextRun ? `Next: ${formatLocalDateTime(nextRun)}${nextHint ? ` (${nextHint})` : ""}` : "";
              const lastStr = job.nasId ? "" : job.lastRun ? `Last: ${formatISOLocal(job.lastRun)}` : "Never run";

              lines.push(`${status} ${job.name} (${job.id})`);
              lines.push(`  Type: ${job.type} | Recurring: ${job.type !== "once" ? "yes" : "no"} | Schedule: ${formatSchedule(job.type, job.schedule)} | Guaranteed: ${job.guaranteed ? "yes" : "no"} | Dedicated: ${job.dedicatedContext ? "yes" : "no"} | Standalone: ${job.standalone ? "yes" : "no"}`);
              lines.push(`  ${job.nasId ? "Command ($, sent by the NAS): " : job.command ? "Command ($, runs from system crontab): " : "Prompt: "}${job.prompt}`);
              if (job.prefill) {
                lines.push(`  Reasoning prefill: ${job.prefill}`);
              }
              lines.push(`  ${lastStr} ${nextStr ? `| ${nextStr}` : ""}`);
              // The NAS does not report back, so there is nothing to count here.
              if (!job.nasId) lines.push(`  Runs: ${job.runCount} | Status: ${job.lastStatus || "pending"}`);
              if (job.description) {
                lines.push(`  Description: ${job.description}`);
              }
              lines.push("");
            }

            return {
              content: [{ type: "text", text: lines.join("\n") }],
              details,
            };
          }

          default:
            throw new Error(`Unknown action: ${action}`);
        }
      } catch (error) {
        details.error = error instanceof Error ? error.message : String(error);
        return {
          content: [
            {
              type: "text",
              text: `✗ Error: ${details.error}`,
            },
          ],
          details,
        };
      }
    },

    renderCall(params, theme) {
      const action = params.action;
      const name = params.name || params.jobId || "";
      const actionText = theme.fg("accent", action);
      const nameText = theme.fg("text", name);

      let text: string;
      switch (action) {
        case "add":
          text = `Adding cron job: ${nameText}`;
          break;
        case "remove":
          text = `Removing cron job: ${nameText}`;
          break;
        case "enable":
        case "disable":
          text = `${actionText.charAt(0).toUpperCase() + actionText.slice(1)} job: ${nameText}`;
          break;
        case "update":
          text = `Updating cron job: ${nameText}`;
          break;
        case "list":
          text = `Listing all cron jobs`;
          break;
        default:
          text = `${actionText} cron job`;
      }
      return new Text(text, 0, 0);
    },

    renderResult(result, _options, theme) {
      if (!result.details) {
        const text = result.content.map((c) => (c.type === "text" ? c.text : "")).join("\n");
        return new Text(text, 0, 0);
      }

      const details = result.details;
      const lines: string[] = [];

      // Show action result
      if (details.error) {
        lines.push(theme.fg("error", `✗ Error: ${details.error}`));
      } else {
        const action = details.action;
        const jobName = details.jobName || details.jobId || "";
        lines.push(theme.fg("success", `✓ ${action} ${jobName}`));
      }

      // Show job table for list action
      if (details.action === "list" && details.jobs.length > 0) {
        lines.push("");
        lines.push(theme.bold("Cron Jobs:"));
        for (const job of details.jobs) {
          const status = job.enabled ? theme.fg("success", "✓") : theme.fg("muted", "✗");
          lines.push(`${status} ${theme.fg("text", job.name)} ${theme.fg("dim", `(${job.id})`)}`);
          const recurringStr = job.type !== "once" ? theme.fg("success", "yes") : theme.fg("dim", "no");
          const guaranteedStr = job.guaranteed ? theme.fg("warning", "⚡ yes") : theme.fg("dim", "no");
          const dedicatedStr = job.dedicatedContext ? theme.fg("accent", "🔒 yes") : theme.fg("dim", "no");
          const standaloneStr = job.standalone ? theme.fg("accent", "📋 yes") : theme.fg("dim", "no");
          lines.push(
            `  ${theme.fg("dim", "Type:")} ${job.type} ${theme.fg("dim", "| Recurring:")} ${recurringStr} ${theme.fg("dim", "| Schedule:")} ${formatSchedule(job.type, job.schedule)} ${theme.fg("dim", "| Guaranteed:")} ${guaranteedStr} ${theme.fg("dim", "| Dedicated:")} ${dedicatedStr} ${theme.fg("dim", "| Standalone:")} ${standaloneStr}`
          );
          const promptLabel = job.command
            ? theme.fg("accent", "Command ($):")
            : theme.fg("dim", "Prompt:");
          lines.push(`  ${promptLabel} ${job.prompt}`);
          if (job.prefill) {
            lines.push(`  ${theme.fg("dim", "Reasoning prefill:")} ${job.prefill}`);
          }
          if (job.lastRun) {
            lines.push(`  ${theme.fg("dim", "Last run:")} ${formatISOLocal(job.lastRun)}`);
          }
          lines.push(`  ${theme.fg("dim", "Runs:")} ${job.runCount}`);
        }
      }

      return new Text(lines.join("\n"), 0, 0);
    },
  };
}
