import { randomUUID } from "node:crypto";

/**
 * Write a goal the way `startGoal` leaves it: its row, and the one-off task that brings the next check at `next`. The task
 * has the goal's ID here, so a spec can add runs and watches with the one ID it knows.
 * `board` may hold `pausedFor` and `postTo`, which are columns. `created` and `updated` are dates or ISO strings.
 */
export async function insertGoal(t, { id = randomUUID(), teamId, userId, chatId, title, instruction = title, capMicros, board, status = "active",
  next = null, visibility = "personal", created = new Date(), updated = created }) {
  const { pausedFor = "owner", postTo = null, ...rest } = board;
  const at = value => value && new Date(value).toISOString();
  await t.query(`INSERT INTO goal (id,"organizationId","chatId","ownerUserId",title,instruction,visibility,"capMicros",status,"pausedFor","postTo",board,"createdAt","updatedAt")
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`,
  [id, teamId, chatId, userId, title, instruction, visibility, capMicros, status, status === "paused" ? pausedFor : null, postTo,
    JSON.stringify({ log: [], plan: [], ...rest }), at(created), at(updated)]);
  await t.query(`INSERT INTO reminder (id,"organizationId","goalId","executionMode",title,instruction,visibility,kind,"localStart","nextRunAt","timeZone","updatedAt")
    VALUES ($1,$2,$1,'goal',$3,'Continue the goal with the next step of its plan.','personal','once',date_trunc('minute',now()),$4,'UTC',now())`,
  [id, teamId, title, at(next)]);
  return id;
}

/** Change only the status, as if it happened elsewhere. */
export const setGoalStatus = (t, id, status, pausedFor = "owner") =>
  t.query(`UPDATE goal SET status=$2, "pausedFor"=$3, "updatedAt"=now() WHERE id=$1`, [id, status, status === "paused" ? pausedFor : null]);
