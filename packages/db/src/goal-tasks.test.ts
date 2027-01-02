import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, test, type TestContext } from "node:test";
import { and, eq } from "drizzle-orm";

import { CHARGE_ROW_ID_PREFIX, webConversationThreadId } from "./chat.ts";
import { db } from "./client.ts";
import { enqueueEvent, startEventRun } from "./event-triggers.ts";
import {
  addGoalEventTask, addGoalTask, editGoalTask, ensureGoalTask, FOLLOW_UP, listGoalTasks, pollGoalTasks, runGoalTask, setGoalTask, type TaskInput, type TaskSchedule,
} from "./goal-tasks.ts";
import { acceptGoal, changeGoal, changeVisibleGoal, getGoal, goalSpend, offerGoal, pauseGoal, setGoalApproval, setGoalPeople, startGoal } from "./goals.ts";
import { createReminder } from "./reminder.ts";
import { pollDueReminders, startScheduledTurn, type ScheduledRunJob } from "./reminder-run.ts";
import * as tables from "./schema.ts";
import { dropTestOrgs, dropTestUsers, endGoalRuns, makeTestMember, makeTestOrg, makeTestUser, moveGoalCheck } from "./testing.ts";

process.env.BETTER_AUTH_SECRET = "local-test-secret-at-least-32-chars";
after(() => db.$client.end());

const minute = 60_000, day = 86_400_000;
const credit = BigInt(1_000_000);
/** Midnight UTC, `days` from today. */
const midnight = (days: number) => new Date((Math.floor(Date.now() / day) + days) * day);
const at = (days: number, hours: number) => new Date(midnight(days).getTime() + hours * 3_600_000);
const daily = (hour: number): TaskSchedule => ({ kind: "weekly", weekdays: [1, 2, 3, 4, 5, 6, 7], minuteOfDay: hour * 60 });
const task = (title: string, schedule: TaskSchedule): TaskInput => ({ title, instruction: "Do " + title, timeZone: "UTC", schedule });

async function workspace(t: TestContext, tasks: TaskInput[] = []) {
  const organizationId = await makeTestOrg(), [ada, bob] = [await makeTestUser(), await makeTestUser()];
  const person = (userId: string) => ({ organizationId, userId, memberId: `m-${organizationId}-${userId}` });
  for (const userId of [ada, bob]) await makeTestMember(organizationId, userId);
  const billing = process.env.WAKA_BILLING;
  process.env.WAKA_BILLING = "1";
  t.after(async () => {
    if (billing === undefined) delete process.env.WAKA_BILLING;
    else process.env.WAKA_BILLING = billing;
    await dropTestOrgs([organizationId]);
    await dropTestUsers([ada, bob]);
  });
  const owner = person(ada), actor = { ...owner, app: "web" as const, threadId: webConversationThreadId(owner.memberId, "goal-" + randomUUID()) };
  const row = await startGoal(actor, { title: "Orders", instruction: "All confirmed", plan: ["Ask"], capMicros: BigInt(100) * credit, tasks });
  // The first check is not what these tests are about.
  const [first] = await db.query.reminder.findMany({ where: { goalId: row.id, instruction: FOLLOW_UP } });
  await db.update(tables.reminder).set({ status: "completed", nextRunAt: null }).where(eq(tables.reminder.id, first!.id));

  /** One tick of the scheduler: the titles of the tasks whose run it started. */
  async function tick(now: Date) {
    const jobs: ScheduledRunJob[] = [], started: string[] = [];
    await pollGoalTasks({ now, goalIds: [row.id], dispatch: job => jobs.push(job) });
    for (const job of jobs) {
      if (await startScheduledTurn({ occurrenceId: job.occurrenceId, organizationId, goalId: row.id, chatId: row.chatId, createdByUserId: ada, parts: [], now })) started.push(job.title);
    }
    return started;
  }
  const end = () => endGoalRuns(row.id);
  /** Every run that is due by `now`, one after another. */
  async function runAll(now: Date) {
    const done: string[] = [];
    for (;;) {
      const started = await tick(now);
      if (!started.length) return done;
      assert.equal(started.length, 1, "never two runs of one goal at once");
      done.push(...started);
      await end();
    }
  }
  async function spend(credits: number) {
    const run = await db.query.reminderOccurrence.findFirst({ where: { reminder: { goalId: row.id }, status: "executed" }, orderBy: { executedAt: "desc" } });
    const turnId = CHARGE_ROW_ID_PREFIX + run!.messageId, charge = { organizationId, chatId: row.chatId, turnId, parts: [] };
    await db.insert(tables.message).values({ ...charge, id: turnId, role: "user" });
    await db.insert(tables.message).values({ ...charge, id: randomUUID(), role: "assistant", status: "done", costMicrosUsd: credits * Number(credit) });
  }
  const list = async () => (await listGoalTasks(owner, row.id)).tasks.filter(({ id }) => id !== first!.id);
  const goalNow = () => getGoal(owner, row.id);
  return { organizationId, owner, actor, other: person(bob), row, tick, end, runAll, spend, list, goalNow };
}

test("a goal with 50 tasks lists them in pages and runs each due one once, one after another", async t => {
  const names = Array.from({ length: 50 }, (_, i) => "Store " + i);
  const w = await workspace(t, names.map(name => task(name, daily(9))));
  const first = await listGoalTasks(w.owner, w.row.id, { limit: 20, state: "on" });
  assert.deepEqual([first.tasks.length, first.total], [20, 50]);
  const second = await listGoalTasks(w.owner, w.row.id, { limit: 20, state: "on", cursor: first.next! });
  const third = await listGoalTasks(w.owner, w.row.id, { limit: 20, state: "on", cursor: second.next! });
  assert.equal(third.next, null);
  assert.deepEqual(new Set([first, second, third].flatMap(page => page.tasks.map(({ title }) => title))), new Set(names));
  assert.deepEqual(first.tasks[0]!.schedule, daily(9));

  const due = at(1, 9);
  assert.equal((await w.tick(due)).length, 1);
  assert.deepEqual(await w.tick(due), [], "the others wait for it");
  await w.end();
  assert.equal((await w.runAll(due)).length, 49);
  const runs = await db.query.reminderOccurrence.findMany({ where: { reminder: { goalId: w.row.id } } });
  assert.equal(new Set(runs.map(run => run.reminderId)).size, 50);
  assert.equal(runs.length, 50);
});

test("two schedulers in the same minute start each of two due tasks once, never both at a time", async t => {
  const w = await workspace(t, [task("North", daily(9)), task("South", daily(9))]);
  const due = at(1, 9);
  const started = (await Promise.all([w.tick(due), w.tick(due), w.tick(due)])).flat();
  assert.equal(started.length, 1);
  await w.end();
  const next = (await Promise.all([w.tick(due), w.tick(due)])).flat();
  assert.deepEqual([...started, ...next].sort(), ["North", "South"]);
  await w.end();
  assert.deepEqual(await w.tick(due), []);
});

test("at the cap all tasks stop with one notice, and a higher cap lets them go on from now", async t => {
  const w = await workspace(t, [task("North", daily(9)), task("South", daily(10))]);
  await w.tick(at(1, 9));
  await w.spend(100);
  await w.end();
  assert.equal(await goalSpend(w.organizationId, w.row.id), BigInt(100) * credit);
  assert.deepEqual(await Promise.all([pauseGoal(w.organizationId, w.row.id, "credits"), pauseGoal(w.organizationId, w.row.id, "credits")]).then(all => all.sort()), [false, true]);
  assert.deepEqual(await w.runAll(at(2, 11)), []);
  await assert.rejects(changeGoal(w.actor, w.row.id, { action: "resume" }), { code: "cap_spent" });
  await changeGoal(w.actor, w.row.id, { action: "cap", capMicros: BigInt(200) * credit });
  assert.partialDeepStrictEqual(await w.goalNow(), { status: "active", pausedFor: null });
  assert.deepEqual((await w.list()).map(({ state }) => state), ["on", "on"]);
  assert.deepEqual(await w.runAll(at(3, 11)), ["North", "South"]);
});

for (const ending of ["complete", "pause"] as const) test(`after ${ending} nothing runs, and a resumed goal counts from now and leaves off what was off`, async t => {
  const soon = new Date(Date.now() + 30 * minute);
  const w = await workspace(t, [task("Daily", daily(9)), task("Off", daily(9)), task("Once", { kind: "once", at: soon })]);
  const off = (await w.list()).find(({ title }) => title === "Off")!;
  assert.equal((await setGoalTask(w.owner, w.row.id, off.id, "off")).state, "off");
  await changeVisibleGoal(w.owner, w.row.id, { action: ending });
  assert.equal((await w.goalNow()).nextRunAt, null);
  assert.deepEqual((await w.list()).map(({ state, nextRunAt }) => [state, nextRunAt]), [["on", null], ["off", null], ["on", null]], "only the owner's switch is stored");
  assert.deepEqual(await w.runAll(at(5, 12)), []);

  // As if the goal had been stopped for days: every stored time has passed.
  await db.update(tables.reminder).set({ localStart: at(-3, 9), nextRunAt: at(-3, 9) }).where(and(eq(tables.reminder.goalId, w.row.id), eq(tables.reminder.title, "Once")));
  await db.update(tables.reminder).set({ nextRunAt: at(-3, 9) }).where(and(eq(tables.reminder.goalId, w.row.id), eq(tables.reminder.title, "Daily")));
  await changeVisibleGoal(w.owner, w.row.id, { action: "resume" });
  assert.deepEqual(await w.tick(new Date()), [], "no catch-up");
  assert.deepEqual((await w.list()).map(({ title, state }) => [title, state]), [["Daily", "on"], ["Off", "off"], ["Once", "done"]]);
  assert.deepEqual(await w.runAll(at(6, 12)), ["Daily"], "missed days become one run");
});

test("an open approval card holds the tasks back: each waits at most once, and the one that asked skips its days", async t => {
  const w = await workspace(t, [task("Asks", daily(9)), task("Other", daily(10))]);
  assert.deepEqual(await w.tick(at(1, 9)), ["Asks"]);
  await setGoalApproval(w.actor, "Send the email?");
  await w.end();
  assert.deepEqual(await w.tick(at(1, 10)), []);
  for (const days of [2, 3]) for (const hour of [9, 10]) assert.deepEqual(await w.tick(at(days, hour)), []);
  assert.equal((await w.goalNow()).board.approval, "Send the email?");
  await setGoalApproval(w.actor, null);
  assert.deepEqual(await w.runAll(at(3, 11)), ["Other"], "one run for the three days, and none of the task that asked");
  assert.deepEqual(await w.runAll(at(4, 11)), ["Asks", "Other"]);
});

test("a task that takes longer than its interval is skipped, not run back to back", async t => {
  const start = at(1, 0);
  const w = await workspace(t, [task("Poll", { kind: "interval", start, everyMinutes: 10 })]);
  const after = (minutes: number) => new Date(start.getTime() + minutes * minute);
  assert.deepEqual(await w.tick(after(0)), ["Poll"]);
  assert.deepEqual(await w.tick(after(10)), []);
  assert.deepEqual(await w.tick(after(20)), []);
  await w.end();
  assert.deepEqual(await w.tick(after(21)), []);
  assert.deepEqual(await w.tick(after(30)), ["Poll"]);
});

test("a new owner gets the same goal, with its tasks, their switches, its runs and what it spent", async t => {
  const w = await workspace(t, [task("North", daily(9)), task("South", daily(10))]);
  const [, south] = await w.list();
  await setGoalTask(w.owner, w.row.id, south!.id, "off");
  await w.tick(at(1, 9));
  await w.spend(30);
  await w.end();
  await setGoalPeople(w.owner, w.row.id, [w.other.memberId]);
  await offerGoal(w.owner, w.row.id, w.other.memberId);
  assert.deepEqual(await acceptGoal(w.other, w.row.id, { entry: "Bob took over." }), { id: w.row.id });
  const mine = await getGoal(w.other, w.row.id);
  assert.partialDeepStrictEqual(mine, { ownerUserId: w.other.userId, chatId: w.row.chatId, capMicros: w.row.capMicros, status: "active", board: { newSession: true } });
  assert.equal(await goalSpend(w.organizationId, w.row.id), BigInt(30) * credit);
  assert.equal(await db.$count(tables.goal, eq(tables.goal.organizationId, w.organizationId)), 1);
  const tasks = (await listGoalTasks(w.other, w.row.id)).tasks.filter(({ title }) => title !== "Orders");
  assert.deepEqual(tasks.map(({ id, state }) => [id, state]), (await w.list()).map(({ id, state }) => [id, state]));
  assert.deepEqual(tasks.map(({ state, lastRun }) => [state, lastRun?.status]), [["on", "done"], ["off", undefined]]);
  await assert.rejects(addGoalTask(w.owner, w.row.id, task("More", daily(9))), { code: "owner_only" });
  await addGoalTask(w.other, w.row.id, task("More", daily(11)));
  assert.deepEqual(await w.runAll(at(2, 12)), ["North", "More"]);
});

test("the owner adds, edits, turns off, runs and removes tasks, and nobody else does", async t => {
  const w = await workspace(t);
  const added = await addGoalTask(w.owner, w.row.id, task("Report", { kind: "monthly", dayOfMonth: 31, minuteOfDay: 480 }));
  assert.partialDeepStrictEqual(added, { title: "Report", state: "on", lastRun: null, schedule: { kind: "monthly", dayOfMonth: 31 } });
  const edit = (patch: Partial<TaskInput>) => editGoalTask(w.owner, w.row.id, added.id, patch);
  const edited = await edit({ title: "Weekly report", schedule: daily(8) });
  assert.partialDeepStrictEqual(edited, { title: "Weekly report", instruction: "Do Report", schedule: daily(8) });
  assert.equal(edited.nextRunAt!.getUTCHours(), 8);
  assert.equal((await edit({ timeZone: "Asia/Shanghai" })).nextRunAt!.getUTCHours(), 0);
  for (const schedule of [{ kind: "interval", start: at(1, 0), everyMinutes: 5 }, { kind: "once", at: at(-1, 0) }, { kind: "weekly", weekdays: [], minuteOfDay: 0 },
    { kind: "monthly", dayOfMonth: 32, minuteOfDay: 0 }] satisfies TaskSchedule[]) await assert.rejects(edit({ schedule }), { code: "bad_schedule" });
  await assert.rejects(edit({ timeZone: "Nowhere" }), { code: "bad_schedule" });

  assert.deepEqual(await runGoalTask(w.owner, w.row.id, added.id), { queued: true });
  assert.deepEqual(await runGoalTask(w.owner, w.row.id, added.id), { queued: false }, "it waits for its turn");
  assert.deepEqual(await w.tick(new Date()), ["Weekly report"]);
  assert.deepEqual(await runGoalTask(w.owner, w.row.id, added.id), { queued: false }, "it runs");
  assert.equal((await w.list())[0]!.lastRun?.status, "running");
  assert.equal((await setGoalTask(w.owner, w.row.id, added.id, "off")).lastRun?.status, "running", "a run that works finishes");
  await w.end();
  assert.deepEqual(await runGoalTask(w.owner, w.row.id, added.id), { queued: false }, "it is off");
  const once = await addGoalTask(w.owner, w.row.id, task("Once", { kind: "once", at: new Date(Date.now() + 2 * minute) }));
  assert.deepEqual(await w.runAll(new Date(Date.now() + 3 * minute)), ["Once"]);
  assert.equal((await w.list())[1]!.state, "done");
  assert.partialDeepStrictEqual(await editGoalTask(w.owner, w.row.id, once.id, { schedule: { kind: "once", at: at(2, 9) } }), { state: "on", nextRunAt: at(2, 9) });

  await setGoalPeople(w.owner, w.row.id, [w.other.memberId]);
  assert.equal((await listGoalTasks(w.other, w.row.id)).tasks.length, 3, "people in the goal read its tasks");
  await assert.rejects(setGoalTask(w.other, w.row.id, added.id, "on"), { code: "owner_only" });
  await setGoalPeople(w.owner, w.row.id, []);
  await assert.rejects(listGoalTasks(w.other, w.row.id), { code: "not_found" });
  const stranger = await workspace(t);
  await assert.rejects(listGoalTasks(stranger.owner, w.row.id), { code: "not_found" });
  await assert.rejects(addGoalTask(stranger.owner, w.row.id, task("Mine", daily(9))), { code: "not_found" });
  await assert.rejects(setGoalTask(stranger.owner, stranger.row.id, added.id, "off"), { code: "not_found" }, "a task of another goal");

  await setGoalTask(w.owner, w.row.id, added.id, "removed");
  assert.deepEqual((await w.list()).map(({ title }) => title), ["Once"]);
  assert.equal(await db.$count(tables.reminderOccurrence, eq(tables.reminderOccurrence.reminderId, added.id)), 1, "its run stays with the goal");
  await changeVisibleGoal(w.owner, w.row.id, { action: "complete" });
  await assert.rejects(addGoalTask(w.owner, w.row.id, task("Late", daily(9))), { code: "goal_closed" });
});

test("events that come while the goal works become one run with all of them, and a task that is off gets none", async t => {
  const w = await workspace(t, [task("Daily", daily(9))]);
  const source = { kind: "webhook", name: "Shop", authMode: "shared_token" } as const;
  const { task: event, sourceId, token } = await addGoalEventTask(w.owner, w.row.id, { title: "New order", instruction: "Read it", source, match: { type: ["order"] } });
  assert.ok(token);
  assert.partialDeepStrictEqual(event, { title: "New order", state: "on", nextRunAt: null, schedule: { kind: "event", sourceId, match: { type: ["order"] }, error: null } });
  await assert.rejects(editGoalTask(w.owner, w.row.id, event.id, { schedule: daily(9) }), { code: "bad_schedule" });
  const fire = async (id: string) => {
    const payload = { id, type: "order" };
    const { runs } = await enqueueEvent(w.organizationId, sourceId, 1, undefined, id, payload);
    return Promise.all(runs.map(async run => {
      const started = await startEventRun(run.id, undefined, payload);
      return started && "events" in started ? started.events.map(({ ids }) => ids.id) : undefined;
    }));
  };
  assert.deepEqual(await w.tick(at(1, 9)), ["Daily"]);
  // The run counts as working for half an hour of the real clock.
  await db.update(tables.reminderOccurrence).set({ executedAt: new Date() }).where(eq(tables.reminderOccurrence.status, "executed"));
  for (const id of ["a", "b", "c"]) assert.deepEqual(await fire(id), [undefined], "held");
  assert.deepEqual(await w.tick(new Date()), []);
  await w.end();
  const jobs: ScheduledRunJob[] = [];
  await pollGoalTasks({ goalIds: [w.row.id], dispatch: job => jobs.push(job) });
  assert.deepEqual(jobs.map(({ title }) => title), ["New order"]);
  const claim = { occurrenceId: jobs[0]!.occurrenceId, organizationId: w.organizationId, goalId: w.row.id, chatId: w.row.chatId, createdByUserId: w.owner.userId, parts: [] };
  const turn = await startScheduledTurn(claim);
  assert.deepEqual(turn?.events?.map(({ ids }) => ids.id), ["a", "b", "c"]);
  await w.end();
  assert.deepEqual(await w.tick(new Date()), []);
  const [alone] = await fire("d");
  assert.deepEqual(alone, ["d"], "a free goal takes an event at once");
  await w.end();

  assert.equal((await setGoalTask(w.owner, w.row.id, event.id, "off")).state, "off");
  assert.deepEqual(await fire("e"), []);
  await changeVisibleGoal(w.owner, w.row.id, { action: "pause" });
  await changeVisibleGoal(w.owner, w.row.id, { action: "resume" });
  assert.equal((await w.list())[1]!.state, "off");
  assert.deepEqual(await fire("f"), []);
  assert.equal((await setGoalTask(w.owner, w.row.id, event.id, "on")).state, "on");
  assert.equal((await fire("g")).length, 1);
});

test("a goal gets a check of its own only when nothing else will run and nobody chose the silence", async t => {
  const w = await workspace(t, [task("Daily", daily(9))]);
  const next = async () => (await w.goalNow()).nextRunAt;
  const [dailyTask] = await w.list(), planned = await next();
  await ensureGoalTask(w.organizationId, w.row.id);
  assert.deepEqual(await next(), planned);
  await setGoalTask(w.owner, w.row.id, dailyTask!.id, "off");
  await ensureGoalTask(w.organizationId, w.row.id);
  assert.equal(await next(), null, "the owner turned it off");
  await setGoalTask(w.owner, w.row.id, dailyTask!.id, "removed");
  const { sourceId } = await addGoalEventTask(w.owner, w.row.id, { title: "New order", instruction: "Read it", match: { type: ["order"] },
    source: { kind: "webhook", name: "Shop", authMode: "shared_token" } });
  await ensureGoalTask(w.organizationId, w.row.id);
  assert.equal(await next(), null, "an event is enough to wait for");
  const inHours = async () => Math.round(((await next())!.getTime() - Date.now()) / 3_600_000);
  await ensureGoalTask(w.organizationId, w.row.id, 0);
  assert.equal(await inHours(), 1, "what a failed run was for does not come again");
  await moveGoalCheck(w.row.id, new Date(Date.now() + 1000));
  await db.update(tables.reminder).set({ status: "completed", nextRunAt: null }).where(and(eq(tables.reminder.goalId, w.row.id), eq(tables.reminder.kind, "once")));
  await ensureGoalTask(w.organizationId, w.row.id, 3);
  assert.equal(await inHours(), 8);
  await db.update(tables.reminder).set({ status: "completed", nextRunAt: null }).where(and(eq(tables.reminder.goalId, w.row.id), eq(tables.reminder.kind, "once")));
  await db.delete(tables.eventSource).where(eq(tables.eventSource.id, sourceId));
  await ensureGoalTask(w.organizationId, w.row.id);
  assert.equal(await inHours(), 1);
});

test("the version before this one still writes its tasks, and its scheduler passes goal tasks by", async t => {
  const w = await workspace(t, [task("North", daily(9))]);
  const base = { organizationId: w.organizationId, createdByUserId: w.owner.userId, title: "Old", instruction: "Do it", timeZone: "UTC", nextRunAt: at(1, 9) };
  // Exactly the columns it knows, for each schedule, a memory task and a goal as it stored one.
  const rows = await db.insert(tables.reminder).values([
    { ...base, kind: "once", localStart: at(1, 9), visibility: "personal" },
    { ...base, kind: "interval", localStart: at(1, 9), everyMinutes: 60, visibility: "personal" },
    { ...base, kind: "weekly", weekdays: [1], minuteOfDay: 540, visibility: "org", chatId: w.row.chatId },
    { ...base, kind: "monthly", dayOfMonth: 1, minuteOfDay: 540, visibility: "org", chatId: w.row.chatId, aisaBudgetMicros: 5 },
    { ...base, kind: "weekly", weekdays: [1], minuteOfDay: 540, visibility: "org", chatId: w.row.chatId, createdByUserId: null, executionMode: "memory" },
  ]).returning({ id: tables.reminder.id });
  assert.equal(rows.length, 5);
  for (const wrong of [{ goalId: w.row.id }, { executionMode: "goal" as const }, { kind: "event" as const, localStart: null }]) {
    await assert.rejects(db.insert(tables.reminder).values({ ...base, kind: "once", localStart: at(1, 9), visibility: "personal", ...wrong }), /reminder/);
  }
  const ordinary = await createReminder({ organizationId: w.organizationId, createdByUserId: w.owner.userId, chatId: null, visibility: "personal",
    title: "Ordinary", instruction: "Do it", timeZone: "UTC", schedule: { kind: "once", at: at(1, 9).toISOString().slice(0, 16) } });
  const goalTasks = await db.query.reminder.findMany({ where: { goalId: w.row.id }, columns: { id: true } });
  const { outcomes } = await pollDueReminders({ now: at(1, 9), reminderIds: [ordinary.id, ...goalTasks.map(({ id }) => id)], dispatch() {} });
  assert.deepEqual([...new Set(outcomes.map(({ reminderId }) => reminderId))], [ordinary.id]);
  assert.equal(await db.$count(tables.reminderOccurrence, eq(tables.reminderOccurrence.reminderId, (await w.list())[0]!.id)), 0);
});
