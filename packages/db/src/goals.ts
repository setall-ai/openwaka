import { and, desc, eq, getColumns, gt, inArray, isNotNull, ne, notInArray, or, sql } from "drizzle-orm";
import { settleGoalQuestion, settleWaitingApproval, type QuestionOutcome } from "./activity";
import { CHARGE_ROW_ID_PREFIX, asyncChargeId, ensureChat, parseWebThreadId, webConversationThreadId } from "./chat";
import { db, transaction, type Database } from "./client";
import { billingEnabled, readCreditMarkup } from "./credits";
import { moveConversation } from "./deletion";
import { restoreGoalWatch, WATCH_NEEDS_RECONNECT, type SubscriptionAction } from "./event-triggers";
import { GoalError } from "./goal-error";
import { addTask, followUpGoal, nextCheckSoon, restartTasks, skipQueuedChecks, type TaskInput } from "./goal-tasks";
import { aisaAsyncJob, chat, chatParticipant, chatStateCache, chatStateLists, eventHandler, eventSource, goal, member, message, reminder, reminderOccurrence, slackConnection, user, type GoalBoard } from "./schema";
import { queueSessionEnds } from "./session-ends";

export type GoalRow = typeof goal.$inferSelect;
/** With what its tasks say: the earliest time one runs, and how many there are. Both are read each time and never stored. */
export type Goal = GoalRow & { nextRunAt: Date | null; taskCount: number };
type Creator = { organizationId: string; userId: string; memberId: string };
type Place = { app: "slack"; teamId: string; threadId: string; postTo?: never } | { app: "web"; threadId: string; teamId?: never; webAudience?: string; postTo?: string };
export type GoalActor = Creator & Place & { wakeId?: string; personalAccountsOnly?: boolean };
type OwnerChange = { action: "pause" } | { action: "complete" } | { action: "stop" } | { action: "resume"; capMicros?: bigint } | { action: "cap"; capMicros: bigint }
  | { action: "visibility"; visibility: "personal" | "org" };
type GoalChange = OwnerChange
  | { action: "check"; at: Date }
  | { action: "update"; plan?: GoalBoard["plan"]; progress: string; waitingFor?: string; at?: Date }
  | { action: "finish"; result: string; plan?: GoalBoard["plan"] };

// The column is written out: in a select from one table Drizzle names it "id" alone, which would be the task's.
const taskNumbers = {
  nextRunAt: sql<Date | null>`CASE WHEN goal.status = 'active' THEN (SELECT MIN(t."nextRunAt") FROM reminder t WHERE t."goalId" = goal.id AND t.status = 'active') END`
    .mapWith(goal.createdAt).as("next_run_at"),
  taskCount: sql<number>`(SELECT count(*)::int FROM reminder t WHERE t."goalId" = goal.id AND t.status <> 'cancelled')`.as("task_count"),
};

/**
 * The charges a goal's cap covers, one row each: those of every run of its tasks, and those of the work that began with its
 * approval. The talk before the approval has the same anchor as that work, so only what was charged after the goal was
 * created counts.
 */
const capped = (organizationId: string, ids: string[]) => sql`
  SELECT t."goalId" AS goal, m.id, m."costMicrosUsd" AS cost
  FROM reminder t JOIN reminder_occurrence o ON o."reminderId" = t.id JOIN message m ON m."turnId" = ${CHARGE_ROW_ID_PREFIX} || o."messageId"
  WHERE t."goalId" IN ${ids} AND m."organizationId" = ${organizationId} AND m.role = 'assistant'
  UNION ALL
  SELECT g.id, m.id, m."costMicrosUsd"
  FROM goal g JOIN message m ON m."turnId" = ANY(g."startTurns")
  WHERE g.id IN ${ids} AND m."organizationId" = ${organizationId} AND m.role = 'assistant'
    AND m."createdAt" >= g."createdAt" AND m.id <> ALL(g."startEarlier")`;

const spentOn = (cost: ReturnType<typeof sql>) => sql`COALESCE(SUM(round(${cost} * ${readCreditMarkup()}::numeric)), 0)::text`;

// All charges, including child runs and late async settlements, use the submitting turn's
// content-free anchor. Round markup per charge, as in markedUpMicros. No other interactive turns.
// A goal without charges is not in the map.
export async function goalSpends(organizationId: string, ids: string[], tx: Database = db) {
  if (!ids.length) return new Map<string, bigint>();
  const rows = await tx.execute<{ id: string; spent: string }>(sql`
    SELECT goal AS id, ${spentOn(sql`cost`)} AS spent FROM (${capped(organizationId, ids)}) AS charge GROUP BY goal
  `, "objects");
  return new Map(rows.map(({ id, spent }) => [id, BigInt(spent)]));
}

export async function goalSpend(organizationId: string, id: string, tx: Database = db) {
  return (await goalSpends(organizationId, [id], tx)).get(id) ?? BigInt(0);
}

/** What the owner's talk in the conversation of a web goal cost outside its cap. Null for a goal in Slack. */
export async function goalTalkSpend(organizationId: string, id: string) {
  const [row] = await db.execute<{ spent: string }>(sql`
    SELECT ${spentOn(sql`m."costMicrosUsd"`)} AS spent
    FROM goal g JOIN chat c ON c.id = g."chatId" AND c.platform = 'web'
      LEFT JOIN message m ON m."chatId" = c.id AND m."organizationId" = ${organizationId} AND m.role = 'assistant'
        AND m."costMicrosUsd" IS NOT NULL AND m.id NOT IN (SELECT id FROM (${capped(organizationId, [id])}) AS charge)
    WHERE g.id = ${id} AND g."organizationId" = ${organizationId}
    GROUP BY g.id
  `, "objects");
  return row ? BigInt(row.spent) : null;
}

/** The highest spend among the latest three completed checks with charges, or null before one finishes. */
export async function goalCheckCost(organizationId: string, id: string) {
  const [row] = await db.execute<{ highest: string | null }>(sql`
    SELECT MAX(spent)::text AS highest FROM (
      SELECT SUM(round(charge."costMicrosUsd" * ${readCreditMarkup()}::numeric)) AS spent
      FROM reminder t JOIN reminder_occurrence o ON o."reminderId" = t.id
        JOIN message charge ON charge."turnId" = ${CHARGE_ROW_ID_PREFIX} || o."messageId" AND charge.role = 'assistant'
      WHERE t."goalId" = ${id} AND charge."organizationId" = ${organizationId}
        AND EXISTS (SELECT 1 FROM message run WHERE run."turnId" = o."messageId" AND run.role = 'assistant' AND run."finishedAt" IS NOT NULL)
      GROUP BY o.id ORDER BY o."scheduledAt" DESC LIMIT 3
    ) AS checks
  `, "objects");
  return row?.highest ? BigInt(row.highest) : null;
}

/** What a goal keeps of the turn that starts it. Jobs submitted before the approval settle later under the same anchor. */
async function startCharges(tx: Database, organizationId: string, turn?: string) {
  if (!turn) return {};
  const jobs = await tx.select({ jobId: aisaAsyncJob.jobId }).from(aisaAsyncJob)
    .where(and(eq(aisaAsyncJob.organizationId, organizationId), eq(aisaAsyncJob.anchorMessageId, turn), eq(aisaAsyncJob.status, "pending")));
  return { startTurns: [turn], startEarlier: jobs.map(({ jobId }) => asyncChargeId(organizationId, jobId)) };
}

const startedIn = (organizationId: string, turns: string[]) =>
  and(eq(goal.organizationId, organizationId), sql`${goal.startTurns} && ${sql.param(turns)}::text[]`);

/** Count a subagent's turn, or one that goes on after credits returned, with the first work of the goal that `turns` belong to. */
export async function joinGoalStart(organizationId: string, turns: string[], turn: string) {
  if (!turns.length) return;
  await db.update(goal).set({ startTurns: sql`array_append(${goal.startTurns}, ${turn})`, updatedAt: sql`${goal.updatedAt}` })
    .where(and(startedIn(organizationId, turns), sql`${turn} <> ALL(${goal.startTurns})`));
}

/** The active goal whose first work ran in this turn, with its cap. */
export async function goalStartedBy(organizationId: string, turn: string) {
  const [row] = await db.select({ id: goal.id, capMicros: goal.capMicros }).from(goal)
    .where(and(startedIn(organizationId, [turn]), eq(goal.status, "active")));
  return row;
}

async function membership(tx: Database, actor: Creator, teamId?: string) {
  const { organizationId, userId, memberId } = actor;
  const current = await tx.query.member.findFirst({ where: { organizationId, userId, id: memberId }, columns: { role: true } });
  if (!current || (teamId !== undefined && !await tx.query.slackConnection.findFirst({ where: { organizationId, slackTeamId: teamId }, columns: { id: true } }))) {
    throw new GoalError("member_unavailable", "A current member is required.");
  }
  return current;
}

const ownedBy = (actor: Creator) => and(eq(goal.ownerUserId, actor.userId), eq(chat.threadRootId, actor.memberId));
const goalsOf = (organizationId: string) => eq(goal.organizationId, organizationId);

// Whoever may read a goal's conversation cannot act in it. Keep chat actions and notifications owner-only.
// A shared Slack channel still requires the verified Slack thread.
function scope(actor: Creator, thread?: GoalActor, includeShared = false) {
  const own = ownedBy(actor);
  const shared = eq(goal.visibility, "org");
  return and(goalsOf(actor.organizationId),
    thread ? and(eq(chat.platform, thread.app), eq(chat.channelId, thread.threadId),
      thread.app === "web" || thread.threadId.startsWith("D") ? own : shared,
      thread.wakeId ? eq(goal.id, thread.wakeId) : undefined)
      : or(own, includeShared ? and(eq(chat.platform, "web"), shared) : undefined));
}

const slackChannel = sql<string>`split_part(${chat.channelId}, ':', 1)`;

/**
 * Who may read the whole of an unfinished web goal, with its conversation and files, and take it over once the membership that
 * owns it has ended: an admin while its owner is not in the team, or the owner after coming back as a new member. All of it is
 * read each time and never stored, so the right ends when any of it changes.
 */
export const mayTakeOver = ({ organizationId, userId }: Pick<Creator, "organizationId" | "userId">) => sql<boolean>`(
  ${and(eq(chat.platform, "web"), isUnfinished)}
  AND NOT EXISTS (SELECT 1 FROM member m WHERE m.id = ${chat.threadRootId})
  AND EXISTS (SELECT 1 FROM member m WHERE m."organizationId" = ${organizationId} AND m."userId" = ${userId} AND (m."userId" = ${goal.ownerUserId}
    OR m.role = 'admin' AND NOT EXISTS (SELECT 1 FROM member o WHERE o."organizationId" = ${organizationId} AND o."userId" = ${goal.ownerUserId}))))`;

/**
 * Who may see a goal's title and what is behind it: its owner, a person the owner added, the team for a web goal that is open
 * to it, whoever may take it over, and for a goal in a Slack channel whoever can open that channel. The list,
 * the goal page and the team view all ask here. `channels` are the ones Slack just confirmed for this member, so without an
 * answer a title stays hidden.
 */
export const maySeeTitle = (actor: Creator, channels: string[]) => or(ownedBy(actor), mayTakeOver(actor),
  and(eq(chat.platform, "web"), or(eq(goal.visibility, "org"), isNotNull(chatParticipant.memberId))),
  and(eq(chat.platform, "slack"), inArray(slackChannel, channels)));

// Shared Slack threads have one chat per speaker. Exclude other goals by the
// workspace and full Slack thread address instead of comparing member-bound chat IDs.
export async function sharedThreadHasGoal(organizationId: string, threadId: string, tx: Database = db) {
  const [row] = await tx.select({ id: goal.id }).from(goal).innerJoin(chat, eq(chat.id, goal.chatId))
    .where(and(goalsOf(organizationId), eq(chat.platform, "slack"), eq(chat.channelId, threadId), isUnfinished)).limit(1);
  return !!row;
}

const columns = { ...getColumns(goal), ...taskNumbers };

async function selectGoals(actor: Creator, id?: string, thread?: GoalActor): Promise<Goal[]> {
  await membership(db, actor, thread?.teamId);
  return db.select(columns).from(goal).innerJoin(chat, eq(chat.id, goal.chatId))
    .where(and(scope(actor, thread), id !== undefined ? eq(goal.id, id) : undefined)).orderBy(desc(goal.createdAt), desc(goal.id));
}

/** The goals in this conversation. */
export function listGoals(actor: GoalActor, id?: string) {
  return selectGoals(actor, id, actor);
}

export function listOwnGoals(actor: Creator) {
  return selectGoals(actor);
}

/** One goal this member may read, whoever owns it. */
export async function getGoal(actor: Creator, id: string, channels: string[] = []): Promise<Goal> {
  const [found] = await visibleGoals(actor, id, channels);
  if (!found) throw new GoalError("not_found", "Goal not found.");
  return found.row;
}

const isUnfinished = inArray(goal.status, ["active", "paused"]);

/** The goals whose title this member may see. Without `channels` those that others have in Slack are left out. */
export async function visibleGoals(actor: Creator, id?: string, channels: string[] = []) {
  await membership(db, actor);
  const query = () => db.select({ row: columns, participant: chatParticipant.memberId, takeOver: mayTakeOver(actor), name: user.name, platform: chat.platform, threadId: chat.channelId, memberId: chat.threadRootId })
    .from(goal).innerJoin(chat, eq(chat.id, goal.chatId)).innerJoin(user, eq(user.id, goal.ownerUserId))
    .leftJoin(chatParticipant, and(eq(chatParticipant.chatId, chat.id), eq(chatParticipant.memberId, actor.memberId)));
  const visible = and(goalsOf(actor.organizationId), maySeeTitle(actor, channels));
  if (id !== undefined) return query().where(and(visible, eq(goal.id, id)));
  const [unfinished, finished] = await Promise.all([
    query().where(and(visible, isUnfinished)).orderBy(desc(goal.createdAt), desc(goal.id)),
    query().where(and(visible, inArray(goal.status, ["completed", "stopped"]))).orderBy(desc(goal.updatedAt), desc(goal.id)).limit(100),
  ]);
  return [...unfinished, ...finished];
}

/** The team's unfinished goals whose title this member may not see. They are only counted, so their titles are not read. */
export async function untitledGoals(actor: Creator, channels: string[]) {
  return db.select({ id: goal.id, status: goal.status, board: goal.board, userId: user.id, name: user.name })
    .from(goal).innerJoin(chat, eq(chat.id, goal.chatId)).innerJoin(user, eq(user.id, goal.ownerUserId))
    .leftJoin(chatParticipant, and(eq(chatParticipant.chatId, chat.id), eq(chatParticipant.memberId, actor.memberId)))
    .where(and(goalsOf(actor.organizationId), isUnfinished, sql`(${maySeeTitle(actor, channels)}) IS NOT TRUE`));
}

/** The Slack channels where others have goals, those with an unfinished one first. A direct message is always private, so none is listed. */
export async function goalChannels(actor: Creator, id?: string) {
  const rows = await db.select({ channel: slackChannel }).from(goal).innerJoin(chat, eq(chat.id, goal.chatId))
    .where(and(goalsOf(actor.organizationId), eq(chat.platform, "slack"), sql`${chat.channelId} NOT LIKE 'D%'`,
      sql`(${ownedBy(actor)}) IS NOT TRUE`, id !== undefined ? eq(goal.id, id) : undefined))
    .groupBy(slackChannel).orderBy(desc(sql`bool_or(${isUnfinished})`), desc(sql`max(${goal.updatedAt})`))
    // Each one is a call to Slack, which allows about 50 a minute.
    .limit(50);
  return rows.map(({ channel }) => channel);
}

/** Serialize replacement on the goal. Return only new grants for post-commit notices. */
export async function setGoalPeople(actor: Creator, id: string, memberIds: string[]) {
  return transaction(async tx => {
    const { organizationId, userId } = actor;
    await membership(tx, actor);
    const [row] = await tx.select({ chatId: chat.id, title: goal.title, owner: user.name, platform: chat.platform })
      .from(goal).innerJoin(chat, eq(chat.id, goal.chatId)).innerJoin(user, eq(user.id, goal.ownerUserId))
      .where(and(scope(actor), eq(goal.id, id))).for("update", { of: goal });
    if (!row) return { error: "not_found" } as const;
    if (row.platform !== "web" || memberIds.includes(actor.memberId)) {
      return { error: "invalid_input" } as const;
    }
    const { chatId } = row;
    const people = memberIds.length ? await tx.select({ memberId: member.id, email: user.email, locale: user.locale })
      .from(member).innerJoin(user, eq(user.id, member.userId))
      .where(and(eq(member.organizationId, organizationId), inArray(member.id, memberIds))) : [];
    if (people.length !== memberIds.length) return { error: "invalid_input" } as const;
    await tx.delete(chatParticipant).where(and(eq(chatParticipant.chatId, chatId),
      memberIds.length ? notInArray(chatParticipant.memberId, memberIds) : undefined));
    // Someone who is added again later needs a new offer.
    await tx.delete(chatStateCache).where(and(offerOf(id), memberIds.length ? notInArray(chatStateCache.value, memberIds) : undefined));
    const added = people.length ? await tx.insert(chatParticipant)
      .values(memberIds.map(memberId => ({ organizationId, chatId, memberId, addedByUserId: userId })))
      .onConflictDoNothing().returning({ id: chatParticipant.memberId }) : [];
    return { owner: row.owner, title: row.title, recipients: people.filter(person => added.some(row => row.id === person.memberId)) };
  });
}

const OFFER_MS = 14 * 86_400_000;
const offerOf = (id: string) => and(eq(chatStateCache.keyPrefix, "web"), eq(chatStateCache.cacheKey, `goal-offer:${id}`));

/** Who the owner offered this unfinished goal to. Only someone who is still in the goal and in the team counts. */
export async function goalOffer(id: string, tx: Database = db) {
  const [offer] = await tx.select({ memberId: member.id, name: user.name }).from(chatStateCache)
    .innerJoin(goal, and(eq(goal.id, id), isUnfinished))
    .innerJoin(chatParticipant, and(eq(chatParticipant.chatId, goal.chatId), eq(chatParticipant.memberId, chatStateCache.value)))
    .innerJoin(member, eq(member.id, chatParticipant.memberId)).innerJoin(user, eq(user.id, member.userId))
    .where(and(offerOf(id), gt(chatStateCache.expiresAt, new Date())));
  return offer ?? null;
}

/** Holds the row of an unfinished web goal, so an offer, its answer and the goal's end follow one another. */
async function lockWebGoal(tx: Database, actor: Creator, id: string) {
  await membership(tx, actor);
  const [found] = await tx.select({ row: goal, threadId: chat.channelId, memberId: chat.threadRootId, owner: user.name, takeOver: mayTakeOver(actor) })
    .from(goal).innerJoin(chat, eq(chat.id, goal.chatId)).innerJoin(user, eq(user.id, goal.ownerUserId))
    .where(and(goalsOf(actor.organizationId), eq(chat.platform, "web"), isUnfinished, eq(goal.id, id))).for("update", { of: goal });
  return found && { ...found, mine: found.row.ownerUserId === actor.userId && found.memberId === actor.memberId };
}

/** Offer a goal to someone in it. The goal itself does not change, so its tasks go on. Return whom to tell. */
export async function offerGoal(actor: Creator, id: string, memberId: string) {
  return transaction(async tx => {
    const found = await lockWebGoal(tx, actor, id);
    if (!found?.mine) return { error: "conflict" } as const;
    const [person] = await tx.select({ email: user.email, locale: user.locale }).from(chatParticipant)
      .innerJoin(member, eq(member.id, chatParticipant.memberId)).innerJoin(user, eq(user.id, member.userId))
      .where(and(eq(chatParticipant.chatId, found.row.chatId), eq(member.id, memberId)));
    if (!person) return { error: "invalid_input" } as const;
    const known = (await goalOffer(id, tx))?.memberId === memberId;
    const offer = { value: memberId, expiresAt: new Date(Date.now() + OFFER_MS) };
    await tx.insert(chatStateCache).values({ keyPrefix: "web", cacheKey: `goal-offer:${id}`, ...offer })
      .onConflictDoUpdate({ target: [chatStateCache.keyPrefix, chatStateCache.cacheKey], set: offer });
    return { owner: found.owner, title: found.row.title, recipients: known ? [] : [person] };
  });
}

/** The owner takes the offer back, or the person it was made to declines. */
export async function endGoalOffer(actor: Creator, id: string) {
  return transaction(async tx => {
    const found = await lockWebGoal(tx, actor, id), offer = await goalOffer(id, tx);
    if (!found || !offer || (!found.mine && offer.memberId !== actor.memberId)) return { error: "conflict" } as const;
    await tx.delete(chatStateCache).where(offerOf(id));
    return { by: found.mine ? "owner" : "person" } as const;
  });
}

/**
 * The person a goal was offered to takes it over, or whoever `mayTakeOver` names. It stays the same goal with its tasks, runs,
 * spend, people and credits, and its conversation moves to the new owner. What does not come along is what the old owner allowed
 * for themselves: their accounts, the AI session that holds their approvals, and the open card. A watch on an account of theirs
 * stops until the new owner connects it again. `entry` says in the log who took over from whom.
 */
export async function acceptGoal(actor: Creator, id: string, { entry, capMicros, postTo }: { entry: string; capMicros?: bigint; postTo?: string }) {
  return transaction(async tx => {
    const found = await lockWebGoal(tx, actor, id);
    if (!found || (!found.takeOver && (await goalOffer(id, tx))?.memberId !== actor.memberId)) throw new GoalError("not_found", "This goal is not offered to you.");
    const { organizationId, userId, memberId } = actor, { row } = found;
    const cap = capMicros ?? row.capMicros;
    await requireCredits(tx, row, cap);
    await settleGoalQuestion(tx, row, "withdrawn");
    const asked = await withdrawCheckCard(tx, found.threadId);
    if (asked) await queueSessionEnds(tx, [asked]);
    await tx.delete(chatStateCache).where(offerOf(id));
    // The goal first, so the conversation has its new owner's member in the same statement order as a start.
    const { approval: _card, ...board } = row.board;
    await tx.update(goal).set({
      ownerUserId: userId, capMicros: cap, status: "active", pausedFor: null, postTo: postTo ?? null,
      board: { ...board, waitingSince: board.waitingFor && board.waitingSince, log: appendLog(board, entry), newSession: true },
    }).where(eq(goal.id, id));
    const { conversation } = parseWebThreadId(found.threadId)!;
    await tx.update(chat).set({ threadRootId: memberId, channelId: webConversationThreadId(memberId, conversation) }).where(eq(chat.id, row.chatId));
    await moveConversation(tx, found.memberId, memberId, conversation!);
    await tx.delete(chatParticipant).where(and(eq(chatParticipant.chatId, row.chatId), eq(chatParticipant.memberId, memberId)));
    if (await tx.query.member.findFirst({ where: { id: found.memberId, organizationId }, columns: { id: true } })) {
      await tx.insert(chatParticipant).values({ organizationId, chatId: row.chatId, memberId: found.memberId, addedByUserId: userId }).onConflictDoNothing();
    }
    // A watch on something the team shares goes on for the new owner.
    const personal = tx.select({ id: eventSource.id }).from(eventSource).where(and(eq(eventSource.organizationId, organizationId), isNotNull(eventSource.ownerMemberId)));
    const watches = and(eq(eventHandler.organizationId, organizationId), watchesOf(tx, id));
    await tx.update(eventHandler).set({ status: "paused", lastError: WATCH_NEEDS_RECONNECT }).where(and(watches, inArray(eventHandler.sourceId, personal)));
    await tx.update(eventHandler).set({ createdByUserId: userId }).where(and(watches, notInArray(eventHandler.sourceId, personal)));
    await restartTasks(tx, organizationId, id);
    return { id };
  });
}

/** The first run in a new session has the old log now. Later ones read only the board, as in every goal. */
export async function goalLogGiven(id: string) {
  await db.execute(sql`UPDATE goal SET board = board - 'newSession' WHERE id = ${id}`);
}

/** Keep the SDK list while the goal is open, including pauses without a next check. What expired stays expired, also before its cleanup. */
async function retainHistory(tx: Database, threadId: string, open: boolean) {
  const expiresAt = open ? null : sql`now() + interval '90 days'`;
  await tx.update(chatStateLists).set({ expiresAt })
    .where(and(eq(chatStateLists.keyPrefix, "web"), eq(chatStateLists.listKey, "msg-history:" + threadId),
      sql`(${chatStateLists.expiresAt} IS NULL OR ${chatStateLists.expiresAt} > now())`));
  await tx.execute(sql`UPDATE chat_state_cache SET expires_at = ${expiresAt} WHERE key_prefix = 'web' AND (expires_at IS NULL OR expires_at > now())
    AND (cache_key LIKE 'answered:%' OR cache_key LIKE 'uploads:%' OR cache_key LIKE 'sign-in-settled:%' OR cache_key LIKE 'prompt:%')
    AND right(cache_key, ${threadId.length + 1}) = ${":" + threadId}`);
}

const watchesOf = (tx: Database, id: string) => inArray(eventHandler.reminderId, tx.select({ id: reminder.id }).from(reminder).where(eq(reminder.goalId, id)));

/**
 * The card of a check takes no answer now, so no task waits behind it, here or in Activity. A card for the owner's own message
 * still works. With `close` the record stays as `over`, and the web channel ends the check, so the messages behind it go on.
 * Returns the session of that check.
 */
export async function withdrawCheckCard(tx: Database, webThread: string, close = false) {
  const record = and(eq(chatStateCache.keyPrefix, "web"), eq(chatStateCache.cacheKey, `prompt:${webThread}`));
  const prompt = await tx.query.chatStateCache.findFirst({ where: { keyPrefix: "web", cacheKey: `prompt:${webThread}` }, columns: { value: true } });
  const { id: card, check } = JSON.parse(prompt?.value ?? "{}") as { id?: string; check?: { sessionId: string } };
  if (!check) return;
  if (card) await settleWaitingApproval(check.sessionId, card, "withdrawn", undefined, tx);
  await (close ? tx.update(chatStateCache).set({ value: JSON.stringify({ id: card, over: check }) }).where(record) : tx.delete(chatStateCache).where(record));
  return check.sessionId;
}

/** Everything that ends with a goal. `webThread` is its conversation, if it has one here. */
async function leaveGoal(tx: Database, row: GoalRow, webThread?: string, question: QuestionOutcome | null = "withdrawn", stopped = false) {
  const { id } = row, watches = watchesOf(tx, id);
  await skipQueuedChecks(tx, id);
  if (stopped) {
    // The event subscription sweep retires sources that lost their last handler.
    await tx.update(reminder).set({ status: "cancelled" }).where(and(eq(reminder.goalId, id), eq(reminder.kind, "event")));
    await tx.delete(eventHandler).where(watches);
  } else {
    await tx.update(eventHandler).set({ status: "paused" }).where(and(watches, eq(eventHandler.status, "active")));
  }
  // After the handler: a member who leaves takes both locks in this order too.
  await settleGoalQuestion(tx, row, question);
  if (!webThread) return;
  await retainHistory(tx, webThread, false);
  await tx.delete(chatStateCache).where(offerOf(id));
  await withdrawCheckCard(tx, webThread, true);
}

/** The goal in this conversation, if any. Never substitute progress or a revised plan for a missing approval. */
export async function approvedGoal(actor: Creator, platform: "slack" | "web", threadId: string, id?: string) {
  const [row] = await db.select({ title: goal.title, doneWhen: goal.instruction, createdAt: goal.createdAt,
    owner: sql<boolean>`${ownedBy(actor)}`, plan: goal.approvedSteps }).from(goal)
    .innerJoin(chat, eq(chat.id, goal.chatId))
    .where(and(goalsOf(actor.organizationId), eq(chat.platform, platform), eq(chat.channelId, threadId), isUnfinished,
      id ? eq(goal.id, id) : undefined));
  return row && (row.owner && row.plan.length ? row : null);
}

const grantsKey = (actor: GoalActor, id: string) => `goal-grants:${id}:${actor.userId}:${actor.threadId}`;

/** A reviewed start in main chat creates a new session. Only its first wake can claim the grants. */
export async function claimGoalGrants(actor: GoalActor) {
  if (actor.app !== "web" || !actor.wakeId || parseWebThreadId(actor.threadId)?.memberId !== actor.memberId) return [];
  const [saved] = await db.delete(chatStateCache).where(and(eq(chatStateCache.keyPrefix, "web"),
    eq(chatStateCache.cacheKey, grantsKey(actor, actor.wakeId)), gt(chatStateCache.expiresAt, new Date()))).returning();
  return saved ? JSON.parse(saved.value) as string[] : [];
}

export async function startGoal(actor: GoalActor, input: {
  title: string; instruction: string; capMicros: bigint; plan: string[]; visibility?: "personal" | "org"; transferGrants?: string[];
  /** The charge anchor of the turn that starts the goal and goes on to work on it. */
  turn?: string;
  /** Working time allowed after approval, or zero when unlimited. */
  turnMinutes?: number;
  /** Empty or absent: one check is set, and the model sets the next ones. */
  tasks?: TaskInput[];
}) {
  const web = parseWebThreadId(actor.threadId);
  if (actor.wakeId || (actor.app === "web" ? !web?.conversation || web.memberId !== actor.memberId
    : !/^[DCG][A-Z0-9]+:\d+\.\d+$/.test(actor.threadId))) throw new Error("Start in a goal conversation or an internal Slack thread.");
  return transaction(async tx => {
    await membership(tx, actor, actor.teamId);
    const direct = actor.app === "web" || actor.threadId.startsWith("D");
    if (!direct) {
      // Serialize starts by installation. The per-chat unique index alone only covers a single speaker.
      await tx.select({ id: slackConnection.id }).from(slackConnection)
        .where(eq(slackConnection.organizationId, actor.organizationId)).for("update");
      if (await sharedThreadHasGoal(actor.organizationId, actor.threadId, tx)) throw new GoalError("thread_busy", "This thread already has an unfinished goal.");
    }
    const target = await ensureChat({ organizationId: actor.organizationId, platform: actor.app, channelId: actor.threadId,
      chatType: direct ? "p2p" : "group", threadRootId: actor.memberId }, tx);
    if (actor.app === "web" && await tx.query.goal.findFirst({ where: { chatId: target.id }, columns: { id: true } })) {
      throw new GoalError("thread_busy", "Start a new conversation for another goal.");
    }
    const board: GoalBoard = { plan: input.plan.map(step => ({ step, done: false })), log: [] };
    const [created] = await tx.insert(goal).values({
      title: input.title, instruction: input.instruction, capMicros: input.capMicros, board, postTo: actor.postTo,
      organizationId: actor.organizationId, ownerUserId: actor.userId, chatId: target.id, approvedSteps: input.plan,
      visibility: actor.app === "web" ? input.visibility ?? "personal" : direct ? "personal" : "org",
      ...await startCharges(tx, actor.organizationId, input.turn),
    }).onConflictDoNothing().returning();
    if (!created) throw new GoalError("thread_busy", "This thread already has an unfinished goal.");
    // The list goes by the time a task was added, which is the same for everything in one transaction.
    for (const [i, task] of (input.tasks ?? []).entries()) await addTask(tx, created, task, new Date(created.createdAt.getTime() + i));
    // An interrupted approval may never settle. Save a fallback beyond its working window in this transaction.
    // Starts elsewhere need the check now. Both dispatchers must see the same whole-minute slot.
    if (actor.app === "web" && !input.turn) await followUpGoal(tx, created, new Date(Math.floor(Date.now() / 60_000) * 60_000));
    else if (!input.tasks?.length) await followUpGoal(tx, created, nextCheckSoon(Math.max(60, (input.turnMinutes ?? 0) + 1)));
    if (actor.app === "web") await retainHistory(tx, actor.threadId, true);
    if (actor.app === "web" && input.transferGrants?.length) {
      await tx.insert(chatStateCache).values({ keyPrefix: "web", cacheKey: grantsKey(actor, created.id),
        value: JSON.stringify(input.transferGrants), expiresAt: new Date(Date.now() + 86_400_000) });
    }
    return readGoal(tx, created.id);
  });
}

const readGoal = async (tx: Database, id: string): Promise<Goal> => (await tx.select(columns).from(goal).where(eq(goal.id, id)))[0]!;

/** A change by someone on the goal's page, or outside its conversation. */
export function changeVisibleGoal(actor: Creator, id: string, change: OwnerChange, sync?: SubscriptionAction) {
  if (!["pause", "complete", "resume", "stop", "cap", "visibility"].includes(change.action)) throw new Error("This goal change is unavailable.");
  return applyChange(actor, id, change, undefined, sync);
}

/** A change from the goal's own conversation, by its owner or by one of its runs. */
export function changeGoal(actor: GoalActor, id: string, change: GoalChange, sync?: SubscriptionAction) {
  return applyChange(actor, id, change, actor, sync);
}

async function requireCredits(tx: Database, { organizationId, id }: GoalRow, capMicros: bigint) {
  if (billingEnabled() && capMicros <= await goalSpend(organizationId, id, tx)) throw new GoalError("cap_spent", "Choose a cap above the credits already spent.");
}

function appendLog(board: GoalBoard, entry: string) {
  const text = entry.length > 500 ? entry.slice(0, 499) + "…" : entry;
  if (board.log.at(-1)?.text === text) return board.log;
  return [...board.log, { at: new Date().toISOString(), text }].slice(-50);
}

/** A run that is already working finishes when its owner pauses the goal or marks it complete. Every other end stops it. */
export const runMayFinish = (row: Pick<GoalRow, "status" | "pausedFor">) =>
  row.status === "active" || row.status === "completed" || (row.status === "paused" && row.pausedFor === "owner");

async function applyChange(actor: Creator, id: string, change: GoalChange, thread?: GoalActor, sync?: SubscriptionAction) {
  let watches: { reminderId: string | null; sourceId: string }[] = [];
  const changed = await transaction(async tx => {
    const { role } = await membership(tx, actor, thread?.teamId);
    const [found] = await tx.select({ row: goal, platform: chat.platform, threadId: chat.channelId, memberId: chat.threadRootId }).from(goal).innerJoin(chat, eq(chat.id, goal.chatId))
      .where(and(scope(actor, thread, change.action === "cap" && role === "admin"), eq(goal.id, id))).for("update", { of: goal });
    if (!found) throw new GoalError("not_found", "This goal change is unavailable.");
    const { row, platform, threadId } = found, { board: previous } = row;
    const wake = thread?.wakeId;
    const owner = row.ownerUserId === actor.userId && found.memberId === actor.memberId;
    if (!owner && !(role === "admin" && change.action === "cap")) throw new GoalError("owner_only", "Only the goal's owner can do this.");
    const open = row.status === "active" || row.status === "paused";
    if (wake ? !runMayFinish(row) || !["update", "check", "finish", "pause"].includes(change.action)
      : !open && change.action !== "visibility" && !(change.action === "resume" && row.status === "completed")) {
      throw new GoalError("goal_closed", "This goal change is unavailable.");
    }
    const webThread = platform === "web" ? threadId : undefined;
    const save = async (patch: Partial<typeof goal.$inferInsert>) => {
      await tx.update(goal).set(patch).where(eq(goal.id, id));
      const saved = await readGoal(tx, id);
      return { ...saved, startedWaiting: !!saved.board.waitingSince && !previous.waitingSince };
    };
    if (change.action === "visibility") {
      if (!webThread) throw new GoalError("invalid_input", "Only web goals can be shared.");
      return save({ visibility: change.visibility, updatedAt: row.updatedAt });
    }
    if (change.action === "stop") {
      await leaveGoal(tx, row, webThread, "withdrawn", true);
      return save({ status: "stopped", pausedFor: null });
    }
    if (change.action === "complete") {
      await leaveGoal(tx, row, webThread);
      // An open card does not come back with the goal. The next run asks again.
      return save({ status: "completed", pausedFor: null, board: { ...previous, approval: undefined, waitingSince: previous.waitingFor && previous.waitingSince } });
    }
    if (change.action === "finish") {
      // Someone's own words led Waka to finish. A check may have found the result without an answer.
      if (open) await leaveGoal(tx, row, webThread, wake ? null : "answered");
      return save({ status: "completed", pausedFor: null,
        board: { plan: change.plan ?? previous.plan, result: change.result, log: appendLog(previous, change.result) } });
    }
    if (change.action === "pause") {
      if (!open) throw new GoalError("goal_closed", "This goal has ended.");
      await skipQueuedChecks(tx, id);
      return save({ status: "paused", pausedFor: "owner" });
    }
    if (change.action === "cap" || change.action === "resume") {
      const capMicros = change.capMicros ?? row.capMicros;
      await requireCredits(tx, row, capMicros);
      const outOfCap = billingEnabled() && await goalSpend(actor.organizationId, id, tx) >= row.capMicros;
      // Resuming an active goal changes nothing. A new cap only restarts a goal that stopped at the old one.
      if (!owner || row.status === "active" || (change.action === "cap" && !outOfCap)) return save({ capMicros });
      if (row.status === "completed") {
        if (!webThread) {
          // Another speaker may have started a new goal in this thread since completion.
          await tx.select({ id: slackConnection.id }).from(slackConnection)
            .where(eq(slackConnection.organizationId, actor.organizationId)).for("update");
          if (await sharedThreadHasGoal(actor.organizationId, threadId, tx)) throw new GoalError("thread_busy", "This thread already has an unfinished goal.");
        } else await retainHistory(tx, webThread, true);
      }
      await restartTasks(tx, actor.organizationId, id);
      watches = await tx.select({ reminderId: eventHandler.reminderId, sourceId: eventHandler.sourceId }).from(eventHandler)
        .innerJoin(reminder, and(eq(reminder.id, eventHandler.reminderId), eq(reminder.status, "active")))
        .where(and(eq(reminder.goalId, id), eq(eventHandler.status, "paused")));
      return save({ status: "active", pausedFor: null, capMicros, board: { ...previous, result: undefined } });
    }
    if (!wake && row.status !== "active") throw new GoalError("goal_closed", "Resume the goal first.");
    // A goal that is paused or complete by now gets no further check from the run that is finishing.
    if (change.at && row.status === "active") await followUpGoal(tx, row, change.at);
    if (change.action === "check") return save({ updatedAt: new Date() });
    // A check can put an open question in other words. Nobody answered it then.
    if (change.waitingFor !== previous.waitingFor && !(wake && change.waitingFor)) await settleGoalQuestion(tx, row, "answered");
    return save({ board: {
      ...previous, plan: change.plan ?? previous.plan, progress: change.progress, waitingFor: change.waitingFor,
      waitingSince: change.waitingFor || previous.approval ? previous.waitingSince ?? new Date().toISOString() : undefined,
      log: appendLog(previous, change.progress),
    } });
  });
  // A rejected change never touches a subscription. The scheduled tasks go on even if reconnection fails.
  for (const { reminderId, sourceId } of watches) await restoreGoalWatch(reminderId!, sourceId, sync);
  return changed;
}

/**
 * Record the card that waits for the creator in this thread, or clear it. Only the creator's own page shows it.
 * `ended`: how the question it replaces ended, null when that is not known.
 */
export async function setGoalApproval(actor: GoalActor, prompt: string | null, kind: "approval" | "question" = "approval", ended: QuestionOutcome | null = "answered") {
  return transaction(async tx => {
    const [item] = await tx.select({ row: goal }).from(goal).innerJoin(chat, eq(chat.id, goal.chatId))
      .where(and(scope(actor, actor), eq(goal.ownerUserId, actor.userId), isUnfinished)).for("update", { of: goal });
    const board = item?.row.board;
    const field = kind === "question" ? "waitingFor" : "approval";
    if (!board || (board[field] ?? null) === prompt) return;
    if (kind === "question") await settleGoalQuestion(tx, item.row, ended);
    const started = prompt && !board.waitingSince;
    board[field] = prompt?.slice(0, 500);
    board.waitingSince = board.approval || board.waitingFor ? board.waitingSince ?? new Date().toISOString() : undefined;
    await tx.update(goal).set({ board }).where(eq(goal.id, item.row.id));
    if (started) return item.row.id;
  });
}

/** Stop a goal that cannot go on. True when this call stopped it, so only one notice goes out. `cap`: only while this is still its cap. */
export async function pauseGoal(organizationId: string, id: string, reason: "credits" | "access", { cap, tx }: { cap?: bigint; tx?: Database } = {}) {
  const pause = async (tx: Database) => {
    const [changed] = await tx.update(goal).set({ status: "paused", pausedFor: reason })
      .where(and(eq(goal.organizationId, organizationId), eq(goal.id, id), eq(goal.status, "active"), cap === undefined ? undefined : eq(goal.capMicros, cap)))
      .returning({ id: goal.id });
    if (changed) await skipQueuedChecks(tx, id);
    return !!changed;
  };
  return tx ? pause(tx) : transaction(pause);
}

const MAX_FAILED_WAKES = 6;

/** Error codes of the runs of any of its tasks that failed in a row just before this one, newest first. */
export async function goalFailures(id: string, segmentId: string) {
  const runs = await db.select({ status: message.status, error: message.error }).from(reminder)
    .innerJoin(reminderOccurrence, eq(reminderOccurrence.reminderId, reminder.id))
    .innerJoin(message, and(eq(message.turnId, reminderOccurrence.messageId), eq(message.role, "assistant")))
    .where(and(eq(reminder.goalId, id), ne(message.id, segmentId)))
    .orderBy(desc(message.createdAt), desc(message.id)).limit(MAX_FAILED_WAKES);
  const end = runs.findIndex(run => run.status !== "failed");
  return (end < 0 ? runs : runs.slice(0, end)).map(run => run.error);
}
