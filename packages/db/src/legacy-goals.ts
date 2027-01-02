import { and, asc, eq, inArray, isNotNull, ne, sql } from "drizzle-orm";

import { db, transaction, type Database } from "./client";
import { GOAL_PLAN_PREFIX, GOAL_START_PREFIX } from "./deletion";
import { errorReason } from "./failure-reason";
import { FOLLOW_UP, followUpGoal, nextCheckSoon, runsNow, skipQueuedChecks } from "./goal-tasks";
import { goalSpend, withdrawCheckCard, type GoalRow } from "./goals";
import { activityItem, chat, chatStateCache, eventHandler, goal, reminder, reminderOccurrence, type GoalBoard } from "./schema";

/** A goal from before the goal table: one reminder with a cap, whose board also held what are columns now. */
type LegacyBoard = GoalBoard & { postTo?: string; takenOver?: true; pausedFor?: "owner" | "complete" | "access" | "credits" };

const isLegacy = isNotNull(reminder.capMicros);

/**
 * Move the goals from before the goal table into it, with their conversation, checks, spend and watches. The scheduler calls it
 * on every tick before it runs tasks, because the version before this one can still write such a goal while a deployment
 * switches over. Each goal moves by itself: one that fails stays as it was and the next tick tries again, and one whose check
 * works right now waits for its end. Only counts and IDs are logged.
 */
export async function moveLegacyGoals(now = new Date()) {
  const found = await db.select({ id: reminder.id, status: reminder.status, platform: chat.platform }).from(reminder)
    .innerJoin(chat, eq(chat.id, reminder.chatId)).where(isLegacy).orderBy(asc(reminder.createdAt));
  if (!found.length) return { found: {}, moved: 0, working: 0, failed: 0 };
  const counts: Record<string, number> = {};
  for (const { status, platform } of found) counts[`${platform}:${status}`] = (counts[`${platform}:${status}`] ?? 0) + 1;
  console.warn(`Goals to move: ${JSON.stringify(counts)}`);
  const result = { found: counts, moved: 0, working: 0, failed: 0 };
  for (const { id } of found) {
    try {
      result[await transaction(tx => moveGoal(tx, id, now)) ? "moved" : "working"]++;
    } catch (error) {
      result.failed++;
      console.error(`Could not move goal ${id}: ${errorReason(error, "move_failed")}`);
    }
  }
  const left = await db.$count(reminder, isLegacy);
  console.warn(`Goals moved: ${result.moved}, still working: ${result.working}, failed: ${result.failed}, left: ${left}`);
  return result;
}

/** False while a check of it works. */
async function moveGoal(tx: Database, id: string, now: Date) {
  const [row] = await tx.select().from(reminder).where(and(eq(reminder.id, id), isLegacy)).for("update");
  if (!row) return true;
  const [running] = await tx.execute<{ working: boolean }>(sql`SELECT ${runsNow(now, sql`w.id = ${id}`)} AS working`, "objects");
  if (running!.working) return false;

  const target = (await tx.query.chat.findFirst({ where: { id: row.chatId! }, columns: { platform: true, channelId: true } }))!;
  const webThread = target.platform === "web" ? target.channelId : undefined;
  const runs = () => tx.$count(reminderOccurrence, inArray(reminderOccurrence.reminderId, tx.select({ id: reminder.id }).from(reminder)
    .where(sql`${reminder.id} = ${id} OR ${reminder.goalId} = ${id}`)));
  const before = await runs();
  const cached = async (keyPrefix: string) => {
    const saved = await tx.query.chatStateCache.findFirst({ where: { keyPrefix, cacheKey: id }, columns: { value: true } });
    return saved && JSON.parse(saved.value) as unknown;
  };
  const steps = await cached(GOAL_PLAN_PREFIX) as string[] | undefined;
  const start = await cached(GOAL_START_PREFIX) as { turns: string[]; earlier: string[] } | undefined;
  const { postTo, takenOver, pausedFor, approval, waitingFor, waitingSince, plan, progress, log, result } =
    (row.board ?? { plan: [], log: [] }) as LegacyBoard;

  const status = row.status === "cancelled" ? "stopped" : pausedFor === "complete" && row.status === "paused" ? "completed" : row.status as "active" | "paused" | "completed";
  const open = status === "active" || status === "paused";
  const moved: GoalRow = (await tx.insert(goal).values({
    id, organizationId: row.organizationId, chatId: row.chatId!, ownerUserId: row.createdByUserId, title: row.title, instruction: row.instruction,
    visibility: row.visibility as "personal" | "org", capMicros: row.capMicros!, status, pausedFor: status === "paused" ? "owner" : null,
    approvedSteps: steps ?? [], startTurns: start?.turns ?? [], startEarlier: start?.earlier ?? [], postTo,
    board: { plan, progress, log, result, ...(open && waitingFor && { waitingFor, waitingSince }), ...(takenOver && { newSession: true }) },
    createdAt: row.createdAt, updatedAt: row.updatedAt,
  }).returning())[0]!;

  // The reminder becomes the check the model sets for itself, and keeps its past runs.
  const checks = { capMicros: null, board: null, chatId: null, createdByUserId: null, contextMode: null, aisaBudgetMicros: null };
  await tx.update(reminder).set({ ...checks, goalId: id, executionMode: "goal", visibility: "personal", instruction: FOLLOW_UP,
    status: open && row.nextRunAt ? "active" : "completed", scheduleVersion: sql`${reminder.scheduleVersion} + 1` }).where(eq(reminder.id, id));
  await tx.update(activityItem).set({ goalId: id, reminderId: null }).where(eq(activityItem.reminderId, id));

  // Each watch becomes an event task of its own, with the runs its events started.
  const watches = await tx.select().from(eventHandler).where(eq(eventHandler.reminderId, id));
  for (const watch of watches) {
    if (status === "stopped") {
      await tx.delete(eventHandler).where(eq(eventHandler.id, watch.id));
      continue;
    }
    const [task] = await tx.insert(reminder).values({ goalId: id, organizationId: row.organizationId, executionMode: "goal", visibility: "personal", kind: "event",
      timeZone: "UTC", title: watch.title, instruction: FOLLOW_UP, createdAt: watch.createdAt }).returning({ id: reminder.id });
    await tx.update(eventHandler).set({ reminderId: task!.id }).where(eq(eventHandler.id, watch.id));
    await tx.execute(sql`UPDATE reminder_occurrence o SET "reminderId" = ${task!.id} FROM event_handler_run r
      WHERE o."reminderId" = ${id} AND r."handlerId" = ${watch.id} AND r."turnMessageId" = o."messageId"`);
  }

  // A card from before belongs to a version that cannot answer it any more, so the next check asks again.
  const queued = await tx.$count(reminderOccurrence, and(eq(reminderOccurrence.reminderId, id), eq(reminderOccurrence.status, "pending")));
  const card = webThread && await withdrawCheckCard(tx, webThread);
  await skipQueuedChecks(tx, id);
  if (status === "active" && (approval || card || queued)) await followUpGoal(tx, moved, nextCheckSoon());
  // The reason of an older pause was not recorded.
  const reason = pausedFor && pausedFor !== "complete" ? pausedFor : await goalSpend(row.organizationId, id, tx) >= row.capMicros! ? "credits" : "owner";
  if (status === "paused" && reason !== "owner") await tx.update(goal).set({ pausedFor: reason, updatedAt: row.updatedAt }).where(eq(goal.id, id));
  await tx.delete(chatStateCache).where(and(inArray(chatStateCache.keyPrefix, [GOAL_PLAN_PREFIX, GOAL_START_PREFIX]), eq(chatStateCache.cacheKey, id)));

  const tasks = await tx.$count(reminder, and(eq(reminder.goalId, id), ne(reminder.status, "cancelled")));
  if (tasks !== 1 + (status === "stopped" ? 0 : watches.length) || await runs() !== before) throw new Error("goal_move_mismatch");
  return true;
}
