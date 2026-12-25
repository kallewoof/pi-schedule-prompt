#!/usr/bin/env -S node --disable-warning=MODULE_TYPELESS_PACKAGE_JSON
/**
 * Moves a workspace's existing plain reminders from the crontab to the NAS (see
 * nas.ts). New ones go there by themselves.
 *
 *   cd <workspace> && node --env-file=.env --disable-warning=MODULE_TYPELESS_PACKAGE_JSON <this file> [--confirm]
 *
 * Only shows what would move without `--confirm`. It is a script because it is run
 * by the owner of the machine, who may act for every chat: no chat's agent should.
 */
import { pathToFileURL } from "node:url";
import { type CrontabIO, syncCrontab } from "./cron.ts";
import { isNasConfigured, placeJob, plan, URL_ENV } from "./nas.ts";
import { CronStorage } from "./storage.ts";

/** Returns one line per command job in the crontab. */
export async function moveToNas(
  storage: CronStorage,
  confirmed: boolean,
  opts: { io?: CrontabIO } = {}
): Promise<string[]> {
  const lines: string[] = [];
  for (const job of storage.getAllJobs()) {
    if (!job.command || !job.enabled || job.nasId) continue;
    try {
      if (job.type === "once" && new Date(job.schedule).getTime() <= Date.now()) {
        lines.push(`– ${job.name}: stays, its time has passed`);
        continue;
      }
      const planned = plan(job, job.targetContext);
      if ("reason" in planned) {
        lines.push(`– ${job.name}: stays, ${planned.reason}`);
        continue;
      }
      if (confirmed) {
        // On the NAS first. From the moment storage knows, cron-run.ts ignores the
        // job's crontab entry, so it is never sent twice.
        const { nasId } = await placeJob(job, job, job.targetContext);
        storage.updateJob(job.id, { nasId });
      }
      lines.push(`${confirmed ? "✓" : "→"} ${job.name}: ${confirmed ? "moved" : "would move"} to the NAS`);
    } catch (error) {
      lines.push(`✗ ${job.name}: stays in the crontab. ${error instanceof Error ? error.message : String(error)}`);
    }
  }
  if (confirmed) {
    try {
      syncCrontab(storage.getCwd(), storage.getAllJobs(), { io: opts.io });
    } catch (error) {
      lines.push(
        `✗ The crontab could not be updated: ${error instanceof Error ? error.message : String(error)}. ` +
          "Entries of moved reminders do nothing and go away with the next change."
      );
    }
  }
  return lines;
}

async function main(args: string[]): Promise<number> {
  const confirmed = args[0] === "--confirm";
  if (args.length > (confirmed ? 1 : 0)) {
    console.error("usage: to-nas.ts [--confirm]   (in the workspace)");
    return 2;
  }
  if (!isNasConfigured()) {
    console.error(`${URL_ENV} is not set. Run it in the workspace with: node --env-file=.env …`);
    return 2;
  }
  const lines = await moveToNas(new CronStorage(process.cwd()), confirmed);
  console.log(lines.join("\n") || "There are no command jobs in the crontab.");
  if (lines.some((line) => line.startsWith("→"))) console.log("\nNothing was changed. Add --confirm to move them.");
  return lines.some((line) => line.startsWith("✗")) ? 1 : 0;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main(process.argv.slice(2)).then((code) => {
    process.exitCode = code;
  });
}
