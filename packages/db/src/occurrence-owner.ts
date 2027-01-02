import { transaction, type Database } from "./client";
import { sql } from "drizzle-orm";

/**
 * Lock the occurrence, verify it is still pending and write in one short transaction. Leave started, failed or
 * skipped occurrences alone.
 * Always lock the occurrence before chat, message and task rows. If multiple instances hold the same pending
 * occurrence, the first lock holder writes and later callers see it is no longer pending.
 */
export async function withPendingOccurrence<T>(
  occurrenceId: string,
  write: (tx: Database) => Promise<T>,
  /** For a goal's task: every change to a goal locks the goal before the runs of its tasks. */
  goalId?: string,
): Promise<{ owned: true; value: T } | { owned: false }> {
  return transaction(
    async (tx) => {
      if (goalId) await tx.execute(sql`SELECT id FROM goal WHERE id = ${goalId} FOR UPDATE`);
      const rows = await tx.execute<{ status: string }>(sql`
        SELECT status FROM reminder_occurrence WHERE id = ${occurrenceId} FOR UPDATE
      `, "objects");
      if (rows[0]?.status !== "pending") return { owned: false as const };
      const value = await write(tx);
      return { owned: true as const, value };
    },
  );
}
