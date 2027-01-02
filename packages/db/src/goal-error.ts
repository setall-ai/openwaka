export type GoalErrorCode = "not_found" | "owner_only" | "goal_closed" | "thread_busy" | "cap_spent" | "bad_schedule" | "invalid_input" | "member_unavailable";

/** Why a change to a goal or one of its tasks was refused. The message is for the model; pages and routes read the code. */
export class GoalError extends Error {
  constructor(readonly code: GoalErrorCode, message: string) {
    super(message);
    this.name = "GoalError";
  }
}
