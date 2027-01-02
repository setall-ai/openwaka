import { and, asc, eq, inArray, isNull, lte, sql, type SQL } from "drizzle-orm";

import { db, transaction, type Database } from "./client";
import { GOAL_EVENTS_PREFIX } from "./deletion";
import { createEventTrigger, removeGoalWatch, restoreGoalWatch, type SourceInput, type SubscriptionAction } from "./event-triggers";
import { errorReason } from "./failure-reason";
import { GoalError } from "./goal-error";
import { maySeeTitle, pauseGoal, type GoalRow } from "./goals";
import type { ReminderRow } from "./reminder";
import { noteOccurrenceStartFailed, resolveScheduledTarget, type ScheduledRunJob } from "./reminder-run";
import { MIN_INTERVAL_MINUTES, isIanaTimeZone, nextSlotAfter, onceAtInZone, parseLocalDateTime, scheduleFromColumns, scheduleToColumns, slotsBetween, wallToInstant, type Schedule } from "./reminder-schedule";
import { chat, chatParticipant, chatStateCache, eventHandler, goal, reminder, reminderOccurrence } from "./schema";

type Actor = { organizationId: string; userId: string; memberId: string };
type Match = Record<string, (string | number | boolean)[]>;
export type TaskSchedule =
  | { kind: "once"; at: Date }
  | { kind: "interval"; start: Date; everyMinutes: number }
  | { kind: "weekly"; weekdays: number[]; minuteOfDay: number }
  | { kind: "monthly"; dayOfMonth: number; minuteOfDay: number };
export type TaskInput = { title: string; instruction: string; timeZone: string; schedule: TaskSchedule };
export type GoalTask = {
  id: string; title: string; instruction: string; timeZone: string;
  /** `error` says why an event task gets no events although it is on: WATCH_NEEDS_RECONNECT after a handover, or its last failure. */
  schedule: TaskSchedule | { kind: "event"; sourceId: string; match: Match; error: string | null };
  /** "off" only when the owner turned it off. Whether the goal itself is stopped is on the goal. */
  state: "on" | "off" | "done";
  nextRunAt: Date | null;
  lastRun: { at: Date; status: "running" | "done" | "failed" } | null;
};

/** What a task does that has no work of its own. The check the model sets for itself stays one such task whose time moves, however long the goal runs. */
export const FOLLOW_UP = "Continue the goal with the next step of its plan.";
const version = sql`${reminder.scheduleVersion} + 1`;

/** The next whole minute at least `minutes` from now. */
export const nextCheckSoon = (minutes = 1) => new Date(Math.ceil((Date.now() + minutes * 60_000) / 60_000) * 60_000);

/** The stored columns of a schedule, checked. `now` is past for a check that is due at once. */
function slot(schedule: TaskSchedule, timeZone: string, now = new Date()) {
  const refuse = (message: string) => { throw new GoalError("bad_schedule", message); };
  if (!isIanaTimeZone(timeZone)) refuse("Choose a valid time zone.");
  const start = schedule.kind === "once" ? schedule.at : schedule.kind === "interval" ? schedule.start : null;
  if (start && !Number.isFinite(start.getTime())) refuse("Choose a valid time.");
  let zone = timeZone, stored: Schedule;
  if (start) {
    const local = onceAtInZone(new Date(Math.ceil(start.getTime() / 60_000) * 60_000), timeZone);
    zone = local.timeZone;
    stored = schedule.kind === "interval" ? { kind: "interval", everyMinutes: schedule.everyMinutes, start: local.at } : { kind: "once", at: local.at };
  } else stored = schedule as Schedule;
  const minute = "minuteOfDay" in stored ? stored.minuteOfDay : 0;
  if (!Number.isInteger(minute) || minute < 0 || minute > 1439) refuse("Choose a valid time of day.");
  if (stored.kind === "interval" && (!Number.isInteger(stored.everyMinutes) || stored.everyMinutes < MIN_INTERVAL_MINUTES)) refuse(`An interval is at least ${MIN_INTERVAL_MINUTES} minutes.`);
  if (stored.kind === "weekly" && (!stored.weekdays.length || stored.weekdays.some(day => !Number.isInteger(day) || day < 1 || day > 7))) refuse("Choose weekdays from 1 (Monday) to 7.");
  if (stored.kind === "monthly" && (!Number.isInteger(stored.dayOfMonth) || stored.dayOfMonth < 1 || stored.dayOfMonth > 31)) refuse("Choose a day of the month.");
  const nextRunAt = nextSlotAfter(stored, zone, now);
  if (!nextRunAt) refuse("Choose a future time.");
  return { ...scheduleToColumns(stored), timeZone: zone, nextRunAt };
}

/** Columns every task of a goal shares. Its conversation, owner and credits are the goal's. */
const taskOf = ({ id, organizationId }: Pick<GoalRow, "id" | "organizationId">) =>
  ({ goalId: id, organizationId, executionMode: "goal", visibility: "personal", status: "active" }) as const;

export async function addTask(tx: Database, row: GoalRow, { title, instruction, timeZone, schedule }: TaskInput, createdAt?: Date) {
  const [created] = await tx.insert(reminder).values({ ...taskOf(row), title, instruction, createdAt, ...slot(schedule, timeZone) }).returning();
  return created;
}

/** Nothing that waited for its turn runs later. A run that already works is not in this state. */
export async function skipQueuedChecks(tx: Database, goalId: string, taskId?: string) {
  await tx.execute(sql`UPDATE reminder_occurrence o SET status = 'skipped' FROM reminder t
    WHERE t.id = o."reminderId" AND o.status = 'pending' AND t."goalId" = ${goalId} ${taskId ? sql`AND t.id = ${taskId}` : sql``}`);
}

/** Set the model's own next check, and replace the one it set before. The caller holds the goal. */
export async function followUpGoal(tx: Database, row: Pick<GoalRow, "id" | "organizationId" | "title">, at: Date) {
  const now = new Date(Math.min(Date.now(), at.getTime() - 1));
  if (at.getTime() < Date.now() - 60_000) throw new GoalError("bad_schedule", "Choose a future check time.");
  const next = slot({ kind: "once", at }, "UTC", now);
  const [own] = await tx.select({ id: reminder.id }).from(reminder).where(and(eq(reminder.goalId, row.id), eq(reminder.kind, "once"),
    eq(reminder.instruction, FOLLOW_UP), sql`${reminder.status} IN ('active', 'completed')`)).orderBy(asc(reminder.createdAt)).limit(1);
  if (!own) return void await tx.insert(reminder).values({ ...taskOf(row), title: row.title, instruction: FOLLOW_UP, ...next });
  await skipQueuedChecks(tx, row.id, own.id);
  await tx.update(reminder).set({ ...next, status: "active", scheduleVersion: version }).where(eq(reminder.id, own.id));
}

/** Whether anything will still run by itself: a task with a time, one that waits for its turn, or, with `events`, a watch that works. */
const hasWork = (events = true) => sql`EXISTS (SELECT 1 FROM reminder t WHERE t."goalId" = goal.id AND t.status = 'active' AND (t."nextRunAt" IS NOT NULL
  ${events ? sql`OR EXISTS (SELECT 1 FROM event_handler h WHERE h."reminderId" = t.id AND (h.status = 'active' OR h."lastError" IS NULL))` : sql``}
  OR EXISTS (SELECT 1 FROM reminder_occurrence o WHERE o."reminderId" = t.id AND o.status = 'pending')))`;

/**
 * Put the tasks of a goal that starts again back on their times, counted from now: what passed meanwhile does not run, and a
 * one-off whose time passed is done. A task the owner turned off stays off. With nothing left to run, one check comes soon.
 */
export async function restartTasks(tx: Database, organizationId: string, goalId: string) {
  await skipQueuedChecks(tx, goalId);
  const now = new Date();
  const tasks = await tx.select().from(reminder).where(and(eq(reminder.goalId, goalId), eq(reminder.status, "active"), sql`${reminder.kind} <> 'event'`));
  for (const task of tasks) {
    const nextRunAt = nextSlotAfter(scheduleFromColumns(task)!, task.timeZone, now);
    await tx.update(reminder).set({ nextRunAt, scheduleVersion: version, status: nextRunAt ? "active" : "completed" }).where(eq(reminder.id, task.id));
  }
  const [row] = await tx.select({ id: goal.id, organizationId: goal.organizationId, title: goal.title }).from(goal)
    .where(and(eq(goal.organizationId, organizationId), eq(goal.id, goalId), sql`NOT ${hasWork()}`));
  if (row) await followUpGoal(tx, row, nextCheckSoon());
}

/** Bring the goal's next check forward to `at`. Nothing changes when something runs by then anyway. */
export async function scheduleGoalCheck(organizationId: string, id: string, at: Date) {
  return transaction(async tx => {
    const row = await lockActiveGoal(tx, organizationId, id);
    if (!row) return false;
    const [sooner] = await tx.execute(sql`SELECT 1 FROM reminder t WHERE t."goalId" = ${id} AND t.status = 'active' AND (t."nextRunAt" <= ${at.toISOString()}::timestamp
      OR EXISTS (SELECT 1 FROM reminder_occurrence o WHERE o."reminderId" = t.id AND o.status = 'pending')) LIMIT 1`, "objects");
    if (!sooner) await followUpGoal(tx, row, at);
    return !sooner;
  });
}

/**
 * Give an active goal that has nothing left to run one check: in an hour, or later after each failure in a row, up to a day.
 * A watch is enough to wait for, except after a failure, because the event or time that the failed run was for does not come again.
 * Not when the owner turned one of its tasks off, because then the silence is theirs.
 * `failures`: how many runs in a row failed before the one that failed now. Leave it out after a run that went well.
 * `missed`: a run never started, perhaps for an event that will not come again, so a later check moves up too.
 */
export async function ensureGoalTask(organizationId: string, id: string, failures?: number, missed = false) {
  const hours = Math.min(2 ** (failures ?? 0), 24), at = nextCheckSoon(hours * 60);
  const set = missed ? await scheduleGoalCheck(organizationId, id, at) : await transaction(async tx => {
    const row = await lockActiveGoal(tx, organizationId, id, sql`NOT ${hasWork(failures === undefined)} AND NOT EXISTS (SELECT 1 FROM reminder t WHERE t."goalId" = goal.id AND t.status = 'paused')`);
    if (row) await followUpGoal(tx, row, at);
    return !!row;
  });
  if (set) console.warn(`Goal ${missed ? "missed a run" : "had no next check"}. Scheduled one in ${hours} h.`);
}

async function lockActiveGoal(tx: Database, organizationId: string, id: string, condition?: SQL) {
  const where = and(eq(goal.organizationId, organizationId), eq(goal.id, id), eq(goal.status, "active"));
  const [row] = await tx.select().from(goal).where(where).for("update");
  // Read after the lock, so what its last holder wrote counts.
  return row && (!condition || (await tx.select({ id: goal.id }).from(goal).where(and(where, condition))).length) ? row : undefined;
}

// ---- What people and the chat tool do with tasks ----

const lastRun = sql<{ at: string; status: "running" | "done" | "failed" } | null>`(
  SELECT json_build_object('at', COALESCE(o."executedAt", o."scheduledAt"), 'status', CASE
    WHEN o.status = 'failed' OR m.status = 'failed' THEN 'failed' WHEN m.status = 'unknown' THEN 'running' ELSE 'done' END)
  FROM reminder_occurrence o LEFT JOIN message m ON m."turnId" = o."messageId" AND m.role = 'assistant'
  WHERE o."reminderId" = ${reminder.id} AND o.status IN ('executed', 'failed') ORDER BY o."scheduledAt" DESC, m."createdAt" DESC LIMIT 1)`;
const watch = sql<{ sourceId: string; match: Match; error: string | null } | null>`(
  SELECT json_build_object('sourceId', h."sourceId", 'match', h.match, 'error', h."lastError") FROM event_handler h WHERE h."reminderId" = ${reminder.id} LIMIT 1)`;

type TaskRow = { task: ReminderRow; running: boolean; lastRun: { at: string; status: "running" | "done" | "failed" } | null; watch: { sourceId: string; match: Match; error: string | null } | null };
const taskColumns = { task: reminder, running: sql<boolean>`${goal.status} = 'active'`, lastRun, watch };

function readTask({ task, running, lastRun, watch }: TaskRow): GoalTask {
  const { id, title, instruction, timeZone } = task, stored = scheduleFromColumns(task);
  const at = (local: string) => wallToInstant(parseLocalDateTime(local)!, timeZone);
  return {
    id, title, instruction, timeZone,
    schedule: !stored ? { kind: "event", sourceId: watch?.sourceId ?? "", match: watch?.match ?? {}, error: watch?.error ?? null }
      : stored.kind === "once" ? { kind: "once", at: at(stored.at) }
      : stored.kind === "interval" ? { kind: "interval", start: at(stored.start), everyMinutes: stored.everyMinutes } : stored,
    state: task.status === "active" ? "on" : task.status === "paused" ? "off" : "done",
    nextRunAt: running && task.status === "active" ? task.nextRunAt : null,
    lastRun: lastRun && { at: new Date(lastRun.at + "Z"), status: lastRun.status },
  };
}

/** One page of a goal's tasks, in the order they were added. Whoever may read the goal may read them. */
export async function listGoalTasks(actor: Actor, goalId: string,
  { cursor, limit = 50, state, channels = [] }: { cursor?: string; limit?: number; state?: GoalTask["state"]; channels?: string[] } = {}) {
  const [readable] = await db.select({ id: goal.id }).from(goal).innerJoin(chat, eq(chat.id, goal.chatId))
    .leftJoin(chatParticipant, and(eq(chatParticipant.chatId, chat.id), eq(chatParticipant.memberId, actor.memberId)))
    .where(and(eq(goal.organizationId, actor.organizationId), eq(goal.id, goalId), maySeeTitle(actor, channels),
      sql`EXISTS (SELECT 1 FROM member m WHERE m.id = ${actor.memberId} AND m."organizationId" = ${actor.organizationId} AND m."userId" = ${actor.userId})`));
  if (!readable) throw new GoalError("not_found", "Goal not found.");
  const where = and(eq(reminder.goalId, goalId), state ? eq(reminder.status, ({ on: "active", off: "paused", done: "completed" } as const)[state]) : sql`${reminder.status} <> 'cancelled'`);
  const [after, last] = cursor?.split("_") ?? [];
  if (cursor && (!last || Number.isNaN(Date.parse(after!)))) throw new GoalError("not_found", "Unknown page.");
  const size = Math.min(Math.max(limit, 1), 200);
  const [total, rows] = await Promise.all([db.$count(reminder, where),
    db.select(taskColumns).from(reminder).innerJoin(goal, eq(goal.id, reminder.goalId))
      .where(and(where, cursor ? sql`(${reminder.createdAt}, ${reminder.id}) > (${after}::timestamp, ${last})` : undefined))
      .orderBy(asc(reminder.createdAt), asc(reminder.id)).limit(size + 1)]);
  const page = rows.slice(0, size), end = page.at(-1)?.task;
  return { tasks: page.map(readTask), total, next: rows.length > size && end ? `${end.createdAt.toISOString().slice(0, -1)}_${end.id}` : null };
}

/** Hold the goal for a change by its owner. Every change to its tasks takes this lock first. */
async function ownedGoal(tx: Database, actor: Actor, goalId: string) {
  const [found] = await tx.select({ row: goal, memberId: chat.threadRootId }).from(goal).innerJoin(chat, eq(chat.id, goal.chatId))
    .where(and(eq(goal.organizationId, actor.organizationId), eq(goal.id, goalId))).for("update", { of: goal });
  const member = await tx.query.member.findFirst({ where: { id: actor.memberId, organizationId: actor.organizationId, userId: actor.userId }, columns: { id: true } });
  if (!found || !member) throw new GoalError("not_found", "Goal not found.");
  if (found.row.ownerUserId !== actor.userId || found.memberId !== actor.memberId) throw new GoalError("owner_only", "Only the goal's owner can do this.");
  if (found.row.status !== "active" && found.row.status !== "paused") throw new GoalError("goal_closed", "This goal has ended.");
  return found.row;
}

async function ownedTask(tx: Database, goalId: string, taskId: string) {
  const [task] = await tx.select().from(reminder).where(and(eq(reminder.id, taskId), eq(reminder.goalId, goalId), sql`${reminder.status} <> 'cancelled'`));
  if (!task) throw new GoalError("not_found", "Task not found.");
  return task;
}

const taskNow = async (tx: Database, taskId: string) =>
  readTask((await tx.select(taskColumns).from(reminder).innerJoin(goal, eq(goal.id, reminder.goalId)).where(eq(reminder.id, taskId)))[0]!);

export async function addGoalTask(actor: Actor, goalId: string, input: TaskInput) {
  return transaction(async tx => taskNow(tx, (await addTask(tx, await ownedGoal(tx, actor, goalId), input)).id));
}

/** The task that events from this source start. Each source has one filter per goal, so the same source again changes its task. */
export async function eventTask(tx: Database, row: Pick<GoalRow, "id" | "organizationId">, sourceId: string, { title, instruction }: Pick<TaskInput, "title" | "instruction">) {
  const [known] = await tx.select({ id: reminder.id }).from(reminder).innerJoin(eventHandler, eq(eventHandler.reminderId, reminder.id))
    .where(and(eq(reminder.goalId, row.id), eq(eventHandler.sourceId, sourceId)));
  if (known) await tx.update(reminder).set({ title, instruction, status: "active" }).where(eq(reminder.id, known.id));
  return known?.id ?? (await tx.insert(reminder).values({ ...taskOf(row), title, instruction, kind: "event", timeZone: "UTC" }).returning({ id: reminder.id }))[0]!.id;
}

/** Start a task whenever a matching event arrives. `token` sets up a new webhook. */
export async function addGoalEventTask(actor: Actor, goalId: string,
  { title, instruction, source, match }: { title: string; instruction: string; source: SourceInput; match: Match }, sync?: SubscriptionAction) {
  return transaction(async tx => {
    const row = await ownedGoal(tx, actor, goalId);
    if (row.status !== "active") throw new GoalError("goal_closed", "Resume the goal first.");
    const created = await createEventTrigger(actor, source, { title, instruction, goal: { id: goalId, match } }, sync, tx);
    return { task: await taskNow(tx, created.taskId!), ...created };
  });
}

export async function editGoalTask(actor: Actor, goalId: string, taskId: string, patch: Partial<TaskInput>) {
  return transaction(async tx => {
    await ownedGoal(tx, actor, goalId);
    const task = await ownedTask(tx, goalId, taskId);
    const { title, instruction, schedule, timeZone } = patch;
    if (task.kind === "event" && (schedule || timeZone)) throw new GoalError("bad_schedule", "An event starts this task, so it has no time.");
    const timed = (schedule || timeZone) && slot(schedule ?? readTask({ task, running: true, lastRun: null, watch: null }).schedule as TaskSchedule, timeZone ?? task.timeZone);
    // What was queued for the old time does not run. A one-off that was done gets another go at its new time.
    if (timed) await skipQueuedChecks(tx, goalId, taskId);
    const status = timed && task.status === "completed" ? "active" : task.status;
    await tx.update(reminder).set({ title, instruction, ...timed, status, ...(timed && status === "paused" && { nextRunAt: null }), scheduleVersion: version }).where(eq(reminder.id, taskId));
    return taskNow(tx, taskId);
  });
}

/** Turn a task off or on again, or remove it. A run that already works finishes. Its runs and what they cost stay with the goal. */
export async function setGoalTask(actor: Actor, goalId: string, taskId: string, state: "on" | "off" | "removed", sync?: SubscriptionAction) {
  const { task, sourceId } = await transaction(async tx => {
    await ownedGoal(tx, actor, goalId);
    const row = await ownedTask(tx, goalId, taskId), handler = await tx.query.eventHandler.findFirst({ where: { reminderId: taskId }, columns: { sourceId: true } });
    if (state !== "on") await skipQueuedChecks(tx, goalId, taskId);
    if (state === "off" && handler) await tx.update(eventHandler).set({ status: "paused" }).where(eq(eventHandler.reminderId, taskId));
    const stored = scheduleFromColumns(row), nextRunAt = state === "on" && stored ? nextSlotAfter(stored, row.timeZone, new Date()) : null;
    // A one-off whose time passed while it was off has nothing left to do.
    const status = state === "removed" ? "cancelled" : state === "off" ? row.status === "completed" ? "completed" : "paused" : stored && !nextRunAt ? "completed" : "active";
    await tx.update(reminder).set({ status, nextRunAt, scheduleVersion: version }).where(eq(reminder.id, taskId));
    return { task: await taskNow(tx, taskId), sourceId: handler?.sourceId };
  });
  // A provider that does not answer must not undo the switch. The sweep settles its subscription.
  if (sourceId && state === "removed") await removeGoalWatch(actor, taskId, sourceId, sync).catch(() => console.warn("Could not remove a goal watch yet"));
  if (sourceId && state === "on") await restoreGoalWatch(taskId, sourceId, sync);
  return sourceId && state !== "off" ? { ...task, ...(state === "on" && { ...await taskNow(db, taskId) }) } : task;
}

/** Run a task now, in turn with the others. False when it has not finished, or is off. */
export async function runGoalTask(actor: Actor, goalId: string, taskId: string) {
  return transaction(async tx => {
    const row = await ownedGoal(tx, actor, goalId);
    if (row.status !== "active") throw new GoalError("goal_closed", "Resume the goal first.");
    const task = await ownedTask(tx, goalId, taskId);
    if (task.status !== "active" || await taskUnfinished(tx, taskId)) return { queued: false };
    await manualOccurrence(tx, taskId);
    return { queued: true };
  });
}

// ---- Running them ----

/** Reserve minute boundaries for scheduled runs. Events already have a turn, others queue one. */
export async function manualOccurrence(tx: Database, reminderId: string, messageId?: string) {
  let at = Date.now();
  for (;;) {
    if (at % 60_000 === 0) at++;
    const [saved] = await tx.insert(reminderOccurrence).values({ reminderId, trigger: "manual", scheduledAt: new Date(at++),
      ...(messageId && { status: "executed", executedAt: new Date(), messageId }) })
      .onConflictDoNothing({ target: [reminderOccurrence.reminderId, reminderOccurrence.scheduledAt] }).returning();
    if (saved) return saved;
  }
}

/** As in the event sweep: a run that wrote no outcome by then was cut off. */
const RUN_MAX_MS = 30 * 60_000;

/**
 * A request in the goal's conversation that its runs wait behind: an approval card, or a question that a run asked.
 * The CASE keeps the cast away from the other values in this table, which need not be JSON.
 */
const asksOwner = sql`(g.board ->> 'approval' IS NOT NULL OR EXISTS (SELECT 1 FROM chat c JOIN chat_state_cache s ON s.key_prefix = 'web' AND s.cache_key = 'prompt:' || c."channelId"
  WHERE c.id = g."chatId" AND (s.expires_at IS NULL OR s.expires_at > now()) 
    AND CASE WHEN s.cache_key LIKE 'prompt:%' THEN s.value::jsonb ? 'check' END))`;
/** Whether a run of the tasks `owner` selects works right now. */
export const runsNow = (now: Date, owner: SQL) => sql`EXISTS (SELECT 1 FROM reminder w JOIN reminder_occurrence r ON r."reminderId" = w.id AND r.status = 'executed'
  JOIN message m ON m."turnId" = r."messageId" AND m.role = 'assistant' AND m.status = 'unknown'
  WHERE ${owner} AND r."executedAt" > ${new Date(now.getTime() - RUN_MAX_MS).toISOString()}::timestamp)`;
/** All tasks of a goal share its conversation, so the next one starts when nothing in it runs or waits for the owner. */
const busy = (now: Date) => sql`(${asksOwner} OR ${runsNow(now, sql`w."goalId" = g.id`)})`;

export async function goalBusy(tx: Database, goalId: string, now = new Date()) {
  const [row] = await tx.execute<{ busy: boolean }>(sql`SELECT ${busy(now)} AS busy FROM goal g WHERE g.id = ${goalId}`, "objects");
  return row?.busy === true;
}

export const taskQueued = async (tx: Database, taskId: string) => !!await tx.query.reminderOccurrence.findFirst({ where: { reminderId: taskId, status: "pending" }, columns: { id: true } });

/** Whether this task waits for its turn, runs, or is the one whose request waits for the owner. */
async function taskUnfinished(tx: Database, taskId: string, now = new Date()) {
  const [row] = await tx.execute<{ unfinished: boolean }>(sql`SELECT (
    EXISTS (SELECT 1 FROM reminder_occurrence o WHERE o."reminderId" = t.id AND o.status = 'pending') OR ${runsNow(now, sql`w.id = t.id`)}
    OR (${asksOwner} AND t.id = (SELECT w.id FROM reminder w JOIN reminder_occurrence r ON r."reminderId" = w.id AND r.status = 'executed'
      WHERE w."goalId" = g.id ORDER BY r."executedAt" DESC LIMIT 1))) AS unfinished
    FROM reminder t JOIN goal g ON g.id = t."goalId" WHERE t.id = ${taskId}`, "objects");
  return row?.unfinished === true;
}

/** What an event told that came while the goal was busy. The next run of its task gets all of them at once. */
export type GoalEvent = {
  ids: Record<string, unknown>; omitted: string[]; matched?: Record<string, string | number | boolean>;
  webhookAuth?: "hmac_sha256" | "shared_token"; slack?: { runId: string; teamId: string; channel: string; ts: string; threadId: string };
};
const MAX_HELD_EVENTS = 50;

/** Events that come while the goal works, or waits for its owner, become one run of their task. The caller holds the goal. */
export async function holdEvent(tx: Database, taskId: string, event: GoalEvent) {
  const pending = await tx.query.reminderOccurrence.findFirst({ where: { reminderId: taskId, status: "pending" }, orderBy: { scheduledAt: "asc" }, columns: { id: true } })
    ?? await manualOccurrence(tx, taskId);
  const key = { keyPrefix: GOAL_EVENTS_PREFIX, cacheKey: pending.id };
  const held = await tx.query.chatStateCache.findFirst({ where: key, columns: { value: true } });
  const value = JSON.stringify([...held ? JSON.parse(held.value) as GoalEvent[] : [], event].slice(-MAX_HELD_EVENTS));
  const expiresAt = new Date(Date.now() + 90 * 86_400_000);
  await tx.insert(chatStateCache).values({ ...key, value, expiresAt }).onConflictDoUpdate({
    target: [chatStateCache.keyPrefix, chatStateCache.cacheKey], set: { value, expiresAt } });
}

/** Turn what is due into waiting runs. A task that has not finished since its last time passes this one over without a trace. */
async function queueDueTasks(now: Date, goalIds?: string[]) {
  const due = await db.select({ task: reminder }).from(reminder).innerJoin(goal, eq(goal.id, reminder.goalId))
    .where(and(eq(goal.status, "active"), eq(reminder.status, "active"), lte(reminder.nextRunAt, now), goalIds && inArray(goal.id, goalIds)))
    .orderBy(asc(reminder.nextRunAt), asc(reminder.id)).limit(500);
  for (const { task: { id, goalId } } of due) {
    await transaction(async tx => {
      const [active] = await tx.select({ id: goal.id }).from(goal).where(and(eq(goal.id, goalId!), eq(goal.status, "active"))).for("update");
      const [task] = active ? await tx.select().from(reminder).where(and(eq(reminder.id, id), eq(reminder.status, "active"), lte(reminder.nextRunAt, now))) : [];
      const schedule = task && scheduleFromColumns(task);
      if (!schedule) return;
      const latest = slotsBetween(schedule, task.timeZone, task.nextRunAt!, now, 1).at(-1) ?? task.nextRunAt!;
      // A one-off has no next time, so it waits behind its own earlier run.
      if (!await (schedule.kind === "once" ? taskQueued(tx, id) : taskUnfinished(tx, id, now))) await tx.insert(reminderOccurrence).values({ reminderId: id, scheduledAt: latest }).onConflictDoNothing();
      await tx.update(reminder).set({ nextRunAt: nextSlotAfter(schedule, task.timeZone, now), updatedAt: sql`${reminder.updatedAt}` }).where(eq(reminder.id, id));
    });
  }
}

/** At most this many goals start a run per tick, each one run. */
const GOAL_BUDGET = 100;

/**
 * Queue what is due and hand out the next run of every goal that is free, oldest first. `startScheduledTurn` checks again that
 * the goal is free before it claims one. Returns the goals that stopped because their owner can no longer be reached.
 */
export async function pollGoalTasks({ now = new Date(), goalIds, dispatch }: { now?: Date; goalIds?: string[]; dispatch: (job: ScheduledRunJob) => void }) {
  await queueDueTasks(now, goalIds);
  const only = goalIds ? sql`AND g.id = ANY(${sql.param(goalIds)}::text[])` : sql``;
  const next = await db.execute<{ id: string; goalId: string }>(sql`SELECT id, "goalId" FROM (
    SELECT DISTINCT ON (t."goalId") o.id, t."goalId", o."scheduledAt" FROM reminder_occurrence o JOIN reminder t ON t.id = o."reminderId" JOIN goal g ON g.id = t."goalId"
    WHERE o.status = 'pending' AND t.status = 'active' AND g.status = 'active' AND NOT ${busy(now)} ${only}
    ORDER BY t."goalId", o."scheduledAt", o.id) AS first ORDER BY "scheduledAt", id LIMIT ${GOAL_BUDGET}`, "objects");
  const stopped: string[] = [];
  for (const { id, goalId } of next) {
    try {
      const row = (await db.query.goal.findFirst({ where: { id: goalId } }))!;
      const resolved = await resolveScheduledTarget({ ...row, executionMode: "turn", createdByUserId: row.ownerUserId });
      if (!resolved.ok || !resolved.target.memberId) {
        if (await pauseGoal(row.organizationId, goalId, "access")) stopped.push(goalId);
        continue;
      }
      const occurrence = (await db.query.reminderOccurrence.findFirst({ where: { id }, with: { reminder: true } }))!;
      dispatch(goalJob(row, occurrence.reminder, occurrence, resolved.target));
    } catch (error) {
      const gaveUp = await noteOccurrenceStartFailed(id, errorReason(error, "execute_failed")).catch(() => false);
      if (gaveUp) await ensureGoalTask((await db.query.goal.findFirst({ where: { id: goalId }, columns: { organizationId: true } }))!.organizationId, goalId);
    }
  }
  return stopped;
}

export function goalJob(row: GoalRow, task: ReminderRow, { id, trigger, scheduledAt }: typeof reminderOccurrence.$inferSelect, target: ScheduledRunJob["target"]): ScheduledRunJob {
  return {
    occurrenceId: id, goal: row, trigger: trigger === "manual" ? "manual" : "schedule", scheduleKind: task.kind, reminderId: task.id, title: task.title,
    instruction: task.instruction, visibility: row.visibility, contextMode: "conversation", aisaBudgetMicros: null, timeZone: task.timeZone, scheduledAt,
    createdByUserId: row.ownerUserId, target,
  };
}

/** Complete a one-off that has no time left. Hand back what events were held for this run, once. */
export async function claimedGoalRun(tx: Database, taskId: string, id: string): Promise<GoalEvent[]> {
  await tx.update(reminder).set({ status: "completed", scheduleVersion: version })
    .where(and(eq(reminder.id, taskId), eq(reminder.kind, "once"), eq(reminder.status, "active"), isNull(reminder.nextRunAt)));
  const [held] = await tx.delete(chatStateCache).where(and(eq(chatStateCache.keyPrefix, GOAL_EVENTS_PREFIX), eq(chatStateCache.cacheKey, id))).returning({ value: chatStateCache.value });
  return held ? JSON.parse(held.value) as GoalEvent[] : [];
}

