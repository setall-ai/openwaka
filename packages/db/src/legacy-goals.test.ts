import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, test, type TestContext } from "node:test";
import { and, eq, inArray, isNotNull } from "drizzle-orm";

import { CHARGE_ROW_ID_PREFIX, ensureChat, webConversationThreadId } from "./chat.ts";
import { db } from "./client.ts";
import { GOAL_PLAN_PREFIX, GOAL_START_PREFIX } from "./deletion.ts";
import { enqueueEvent, startEventRun } from "./event-triggers.ts";
import { FOLLOW_UP, listGoalTasks, pollGoalTasks } from "./goal-tasks.ts";
import { changeVisibleGoal, getGoal, goalSpend } from "./goals.ts";
import { moveLegacyGoals } from "./legacy-goals.ts";
import { startScheduledTurn, type ScheduledRunJob } from "./reminder-run.ts";
import * as tables from "./schema.ts";
import { dropTestOrgs, dropTestUsers, endGoalRuns, makeTestMember, makeTestOrg, makeTestUser } from "./testing.ts";

after(() => db.$client.end());

const credit = 1_000_000, hour = 3_600_000;
const due = new Date(Math.ceil(Date.now() / 60_000) * 60_000 + 2 * hour);
const places = ["web", "slack", "teams"] as const;
/** What the old version stored for each state: the status of the reminder, its next check and what its board said. */
const states = {
  active: { status: "active", next: due },
  waiting: { status: "active", next: due, board: { waitingFor: "Which store?", waitingSince: "2026-12-30T10:00:00.000Z" }, becomes: { board: { waitingFor: "Which store?" } } },
  card: { status: "active", next: due, board: { approval: "Send the email?", waitingSince: "2026-12-30T10:00:00.000Z" }, soon: true },
  "queued check": { status: "active", next: due, queued: true, soon: true },
  "taken over": { status: "active", next: due, board: { takenOver: true, takenFrom: "earlier" }, becomes: { board: { newSession: true } } },
  "paused by its owner": { status: "paused", board: { pausedFor: "owner" }, becomes: { status: "paused", pausedFor: "owner" } },
  "without access": { status: "paused", board: { pausedFor: "access" }, becomes: { status: "paused", pausedFor: "access" } },
  "out of credits": { status: "paused", board: { pausedFor: "credits" }, becomes: { status: "paused", pausedFor: "credits" } },
  "paused before reasons were kept": { status: "paused", becomes: { status: "paused", pausedFor: "owner" } },
  "marked complete": { status: "paused", board: { pausedFor: "complete", finishCurrentCheck: true }, becomes: { status: "completed" } },
  completed: { status: "completed", board: { result: "Total: 12" }, becomes: { status: "completed", board: { result: "Total: 12" } } },
  stopped: { status: "cancelled", becomes: { status: "stopped" } },
} as Record<string, { status: string; next?: Date; board?: object; queued?: boolean; soon?: boolean; becomes?: object }>;

async function workspace(t: TestContext) {
  const organizationId = await makeTestOrg(), userId = await makeTestUser();
  await makeTestMember(organizationId, userId);
  await db.update(tables.user).set({ emailVerified: true }).where(eq(tables.user.id, userId));
  const logged: string[] = [];
  for (const method of ["warn", "error"] as const) t.mock.method(console, method, (line: string) => { logged.push(line); });
  t.after(async () => { await dropTestOrgs([organizationId]); await dropTestUsers([userId]); });
  const memberId = `m-${organizationId}-${userId}`, owner = { organizationId, userId, memberId };

  /** A goal with one finished check that cost 3 credits, one watch and one run of it, in the columns of the version before. */
  async function legacy(place: typeof places[number], { status, next, board, queued }: typeof states[string]) {
    const platform = place === "slack" ? "slack" : "web";
    const channelId = platform === "slack" ? `DOWNER:${Math.floor(Math.random() * 1e9)}.1` : webConversationThreadId(memberId, "goal-" + randomUUID());
    const chat = await ensureChat({ organizationId, platform, channelId, threadRootId: memberId, chatType: "p2p" });
    const ended = status === "completed" || status === "cancelled";
    const [row] = await db.insert(tables.reminder).values({
      organizationId, createdByUserId: userId, chatId: chat.id, title: "Secret orders", instruction: "All confirmed", kind: "once", timeZone: "UTC",
      localStart: due, nextRunAt: next ?? null, visibility: "org", executionMode: "turn", contextMode: "conversation", capMicros: BigInt(100 * credit), status,
      board: { plan: [{ step: "Ask", done: true }], progress: "Asked", log: [{ at: "2026-12-30T10:00:00.000Z", text: "Asked" }], ...(place === "teams" && { postTo: "{\"room\":1}" }), ...board } as never,
    }).returning();
    const { id } = row!, base = { organizationId, chatId: chat.id, parts: [] };
    const turn = async (cost: number) => {
      const turnId = randomUUID(), anchor = CHARGE_ROW_ID_PREFIX + turnId;
      await db.insert(tables.message).values([{ ...base, id: turnId, turnId, role: "user" }, { ...base, id: anchor, turnId: anchor, role: "user" }]);
      await db.insert(tables.message).values([{ ...base, id: randomUUID(), turnId, role: "assistant", status: "done" },
        { ...base, id: randomUUID(), turnId: anchor, role: "assistant", status: "done", costMicrosUsd: cost * credit }]);
      return turnId;
    };
    const [check, event] = [await turn(2), await turn(1)];
    await db.insert(tables.reminderOccurrence).values([
      { reminderId: id, scheduledAt: new Date(Date.now() - 2 * hour), status: "executed", executedAt: new Date(Date.now() - 2 * hour), messageId: check },
      { reminderId: id, scheduledAt: new Date(Date.now() - hour), trigger: "manual", status: "executed", executedAt: new Date(Date.now() - hour), messageId: event },
      ...queued ? [{ reminderId: id, scheduledAt: new Date(), trigger: "manual" as const }] : [],
    ]);
    const [source] = await db.insert(tables.eventSource).values({ organizationId, createdByUserId: userId, kind: "webhook", name: "Shop", webhookAuthMode: "shared_token", webhookSecretSealed: "v1:x" }).returning();
    const [watch] = await db.insert(tables.eventHandler).values({ organizationId, createdByUserId: userId, sourceId: source!.id, reminderId: id, title: "New order",
      instruction: "Continue the goal.", match: { type: ["order"] }, status: ended || status === "paused" && (board as { pausedFor?: string })?.pausedFor === "complete" ? "paused" : "active" }).returning();
    await db.insert(tables.eventHandlerRun).values({ organizationId, sourceId: source!.id, handlerId: watch!.id, deliveryId: randomUUID(), status: "completed", turnMessageId: event } as never);
    await db.insert(tables.activityItem).values({ organizationId, userId, kind: "question", title: "Which store?", outcome: "answered", at: new Date(), reminderId: id });
    await db.insert(tables.chatStateCache).values([
      { keyPrefix: GOAL_PLAN_PREFIX, cacheKey: id, value: JSON.stringify(["Ask", "Count"]) },
      { keyPrefix: GOAL_START_PREFIX, cacheKey: id, value: JSON.stringify({ turns: ["turn"], earlier: ["job"] }) }]);
    return { id, chatId: chat.id, check, event, sourceId: source!.id };
  }
  async function tick(goalId: string, now: Date) {
    const jobs: ScheduledRunJob[] = [];
    await pollGoalTasks({ now, goalIds: [goalId], dispatch: job => jobs.push(job) });
    const row = (await db.query.goal.findFirst({ where: { id: goalId } }))!;
    for (const job of jobs) assert.ok(await startScheduledTurn({ occurrenceId: job.occurrenceId, organizationId, goalId, chatId: row.chatId, createdByUserId: userId, parts: [], now }));
    await endGoalRuns(goalId);
    return jobs.length;
  }
  return { organizationId, userId, owner, legacy, tick, logged };
}

test("every goal from before moves with its conversation, state, watches, runs and spend, and runs again", async t => {
  const w = await workspace(t);
  const made: { place: string; state: string; old: Awaited<ReturnType<typeof w.legacy>> }[] = [];
  for (const place of places) for (const [state, stored] of Object.entries(states)) made.push({ place, state, old: await w.legacy(place, stored) });
  const result = await moveLegacyGoals();
  assert.partialDeepStrictEqual(result, { moved: made.length, working: 0, failed: 0 });
  assert.partialDeepStrictEqual(result.found, { "web:active": 10, "slack:active": 5, "web:cancelled": 2, "slack:paused": 5 });
  assert.equal(await db.$count(tables.reminder, and(eq(tables.reminder.organizationId, w.organizationId), isNotNull(tables.reminder.capMicros))), 0);
  assert.doesNotMatch(w.logged.join(), /Secret|Which store|Asked/, "only counts and IDs");

  for (const { place, state, old } of made) {
    const label = `${state} in ${place}`, { becomes = {}, soon, next } = states[state]!;
    const goal = (await db.query.goal.findFirst({ where: { id: old.id } }))!;
    assert.partialDeepStrictEqual(goal, { chatId: old.chatId, ownerUserId: w.userId, title: "Secret orders", instruction: "All confirmed", visibility: "org", capMicros: BigInt(100 * credit),
      status: "active", postTo: place === "teams" ? "{\"room\":1}" : null, approvedSteps: ["Ask", "Count"], startTurns: ["turn"], startEarlier: ["job"],
      pausedFor: null, ...becomes, board: { plan: [{ step: "Ask", done: true }], progress: "Asked", log: [{ text: "Asked" }], ...(becomes as { board?: object }).board } }, label);
    assert.equal(goal.board.approval, undefined, label);
    assert.doesNotMatch(JSON.stringify(goal.board), /postTo|takenOver|takenFrom|pausedFor|finishCurrentCheck/, label);
    assert.equal(await goalSpend(w.organizationId, old.id), BigInt(3 * credit), label);
    const stopped = goal.status === "stopped";
    const tasks = await db.query.reminder.findMany({ where: { goalId: old.id }, with: { occurrences: true }, orderBy: { kind: "desc" } });
    assert.deepEqual(tasks.map(task => task.kind), stopped ? ["once"] : ["once", "event"], label);
    const [own, event] = tasks;
    assert.partialDeepStrictEqual(own!, { id: old.id, instruction: FOLLOW_UP, capMicros: null, board: null, chatId: null, createdByUserId: null }, label);
    assert.deepEqual(own!.occurrences.filter(run => run.status === "executed").map(run => run.messageId), stopped ? [old.check, old.event] : [old.check], label);
    if (event) assert.deepEqual(event.occurrences.map(run => run.messageId), [old.event], label);
    assert.equal(await db.$count(tables.eventHandler, eq(tables.eventHandler.sourceId, old.sourceId)), stopped ? 0 : 1, label);
    assert.deepEqual((await db.query.activityItem.findMany({ where: { goalId: old.id } })).map(item => item.reminderId), [null], label);
    assert.equal(await db.$count(tables.chatStateCache, and(inArray(tables.chatStateCache.keyPrefix, [GOAL_PLAN_PREFIX, GOAL_START_PREFIX]), eq(tables.chatStateCache.cacheKey, old.id))), 0, label);
    const at = own!.nextRunAt?.getTime();
    if (soon) assert.ok(at && at <= Date.now() + 2 * 60_000, label + " is checked soon, because its card or its turn is gone");
    else assert.equal(at, next?.getTime(), label);

    // It can be read, resumed when it had stopped, and then runs one check.
    const now = new Date(due.getTime() + hour);
    if (stopped) {
      assert.equal(await w.tick(old.id, now), 0, label);
      continue;
    }
    if (place !== "slack") assert.equal((await listGoalTasks(w.owner, old.id)).total, 2, label);
    if (goal.status !== "active") {
      assert.equal(await w.tick(old.id, now), 0, label);
      await changeVisibleGoal(w.owner, old.id, { action: "resume" });
      assert.equal((await db.query.eventHandler.findFirst({ where: { sourceId: old.sourceId } }))!.status, "active", label);
      // A watch is enough to wait for. Without one a check comes soon.
      await db.delete(tables.eventHandler).where(eq(tables.eventHandler.sourceId, old.sourceId));
      await changeVisibleGoal(w.owner, old.id, { action: "pause" });
      await changeVisibleGoal(w.owner, old.id, { action: "resume" });
    }
    assert.equal(await w.tick(old.id, now), 1, label);
    assert.equal(await w.tick(old.id, now), 0, label);
  }
});

test("a moved watch still wakes its goal", async t => {
  const w = await workspace(t);
  const old = await w.legacy("web", states.active!);
  await moveLegacyGoals();
  const payload = { type: "order", id: "A-7" };
  const { runs } = await enqueueEvent(w.organizationId, old.sourceId, 1, undefined, "delivery", payload);
  const started = await startEventRun(runs[0]!.id, undefined, payload);
  assert.partialDeepStrictEqual(started, { scheduled: { goal: { id: old.id }, title: "New order" } });
});

test("one goal that cannot move holds up no other, and the next pass tries it and a working one again", async t => {
  const w = await workspace(t);
  const [good, bad, working] = [await w.legacy("web", states.active!), await w.legacy("web", states.active!), await w.legacy("web", states.active!)];
  await db.update(tables.chatStateCache).set({ value: "{not json" }).where(and(eq(tables.chatStateCache.keyPrefix, GOAL_PLAN_PREFIX), eq(tables.chatStateCache.cacheKey, bad.id)));
  await db.update(tables.reminderOccurrence).set({ executedAt: new Date() }).where(eq(tables.reminderOccurrence.messageId, working.check));
  const run = (status: "unknown" | "done") => db.update(tables.message).set({ status }).where(and(eq(tables.message.turnId, working.check), eq(tables.message.role, "assistant")));
  await run("unknown");
  assert.partialDeepStrictEqual(await moveLegacyGoals(), { moved: 1, working: 1, failed: 1 });
  assert.ok(await getGoal(w.owner, good.id));
  assert.ok(w.logged.some(line => line.includes(bad.id)), "the error names the goal");
  const left = await db.query.reminder.findMany({ where: { id: { in: [bad.id, working.id] } } });
  assert.deepEqual(left.map(row => [row.capMicros, row.goalId, row.status]), left.map(() => [BigInt(100 * credit), null, "active"]), "as they were");

  await run("done");
  await db.update(tables.chatStateCache).set({ value: "[]" }).where(and(eq(tables.chatStateCache.keyPrefix, GOAL_PLAN_PREFIX), eq(tables.chatStateCache.cacheKey, bad.id)));
  assert.partialDeepStrictEqual(await moveLegacyGoals(), { moved: 2, working: 0, failed: 0 });
  assert.deepEqual(await moveLegacyGoals(), { found: {}, moved: 0, working: 0, failed: 0 });
});

test("two passes at the same time move a goal once", async t => {
  const w = await workspace(t);
  const old = await w.legacy("web", states.waiting!);
  await Promise.all([moveLegacyGoals(), moveLegacyGoals()]);
  assert.equal(await db.$count(tables.goal, eq(tables.goal.id, old.id)), 1);
  assert.equal(await db.$count(tables.reminder, eq(tables.reminder.goalId, old.id)), 2);
});
