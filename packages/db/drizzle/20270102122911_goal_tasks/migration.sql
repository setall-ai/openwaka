CREATE TABLE "goal" (
	"id" text PRIMARY KEY,
	"organizationId" text NOT NULL,
	"chatId" text NOT NULL,
	"ownerUserId" text,
	"title" text NOT NULL,
	"instruction" text NOT NULL,
	"visibility" text NOT NULL,
	"capMicros" bigint NOT NULL,
	"status" text DEFAULT 'active' NOT NULL,
	"pausedFor" text,
	"approvedSteps" text[] DEFAULT '{}'::text[] NOT NULL,
	"startTurns" text[] DEFAULT '{}'::text[] NOT NULL,
	"startEarlier" text[] DEFAULT '{}'::text[] NOT NULL,
	"postTo" text,
	"board" jsonb NOT NULL,
	"createdAt" timestamp(3) DEFAULT CURRENT_TIMESTAMP NOT NULL,
	"updatedAt" timestamp(3) NOT NULL,
	CONSTRAINT "goal_cap_check" CHECK ("capMicros" > 0),
	CONSTRAINT "goal_visibility_check" CHECK ("visibility" IN ('personal', 'org')),
	CONSTRAINT "goal_status_check" CHECK ("status" IN ('active', 'paused', 'completed', 'stopped')),
	CONSTRAINT "goal_paused_check" CHECK (("status" = 'paused') = ("pausedFor" IS NOT NULL) AND
    ("pausedFor" IS NULL OR "pausedFor" IN ('owner', 'credits', 'access')))
);
--> statement-breakpoint
ALTER TABLE "activity_item" ADD COLUMN "goalId" text;--> statement-breakpoint
ALTER TABLE "reminder" ADD COLUMN "goalId" text;--> statement-breakpoint
CREATE UNIQUE INDEX "goal_org_id_key" ON "goal" ("organizationId","id");--> statement-breakpoint
CREATE UNIQUE INDEX "goal_unfinished_key" ON "goal" ("chatId") WHERE "status" IN ('active', 'paused');--> statement-breakpoint
CREATE INDEX "goal_chatId_idx" ON "goal" ("chatId");--> statement-breakpoint
CREATE INDEX "reminder_goalId_idx" ON "reminder" ("goalId");--> statement-breakpoint
ALTER TABLE "activity_item" ADD CONSTRAINT "activity_item_goal_fkey" FOREIGN KEY ("organizationId","goalId") REFERENCES "goal"("organizationId","id") ON DELETE CASCADE;--> statement-breakpoint
ALTER TABLE "goal" ADD CONSTRAINT "goal_organizationId_organization_id_fkey" FOREIGN KEY ("organizationId") REFERENCES "organization"("id") ON DELETE CASCADE ON UPDATE CASCADE;--> statement-breakpoint
ALTER TABLE "goal" ADD CONSTRAINT "goal_ownerUserId_user_id_fkey" FOREIGN KEY ("ownerUserId") REFERENCES "user"("id") ON DELETE SET NULL ON UPDATE CASCADE;--> statement-breakpoint
ALTER TABLE "goal" ADD CONSTRAINT "goal_chat_fkey" FOREIGN KEY ("chatId","organizationId") REFERENCES "chat"("id","organizationId") ON DELETE CASCADE ON UPDATE CASCADE;--> statement-breakpoint
ALTER TABLE "reminder" ADD CONSTRAINT "reminder_goal_fkey" FOREIGN KEY ("organizationId","goalId") REFERENCES "goal"("organizationId","id") ON DELETE CASCADE ON UPDATE CASCADE;--> statement-breakpoint
ALTER TABLE "reminder" ADD CONSTRAINT "reminder_goal_task_check" CHECK (("executionMode" = 'goal') = ("goalId" IS NOT NULL) AND
    ("kind" <> 'event' OR "goalId" IS NOT NULL) AND
    ("goalId" IS NULL OR "visibility" = 'personal' AND num_nonnulls("chatId", "createdByUserId",
      "capMicros", "board", "contextMode", "aisaBudgetMicros") = 0));--> statement-breakpoint
ALTER TABLE "reminder" DROP CONSTRAINT "reminder_execution_mode_check", ADD CONSTRAINT "reminder_execution_mode_check" CHECK ((("executionMode" = ANY (ARRAY['turn'::text, 'memory'::text, 'goal'::text])) AND (("executionMode" <> 'memory'::text) OR (("chatId" IS NOT NULL) AND (visibility = 'org'::text) AND ("createdByUserId" IS NULL)))));--> statement-breakpoint
ALTER TABLE "reminder" DROP CONSTRAINT "reminder_schedule_check", ADD CONSTRAINT "reminder_schedule_check" CHECK (((weekdays IS NOT NULL) AND (((kind = 'once'::text) AND ("localStart" IS NOT NULL) AND ("minuteOfDay" IS NULL) AND (cardinality(weekdays) = 0) AND ("dayOfMonth" IS NULL) AND ("everyMinutes" IS NULL)) OR ((kind = 'weekly'::text) AND ("localStart" IS NULL) AND (("minuteOfDay" >= 0) AND ("minuteOfDay" <= 1439)) AND ((cardinality(weekdays) >= 1) AND (cardinality(weekdays) <= 7)) AND (weekdays <@ ARRAY[1, 2, 3, 4, 5, 6, 7]) AND ("dayOfMonth" IS NULL) AND ("everyMinutes" IS NULL)) OR ((kind = 'monthly'::text) AND ("localStart" IS NULL) AND (("minuteOfDay" >= 0) AND ("minuteOfDay" <= 1439)) AND (cardinality(weekdays) = 0) AND (("dayOfMonth" >= 1) AND ("dayOfMonth" <= 31)) AND ("everyMinutes" IS NULL)) OR ((kind = 'interval'::text) AND ("localStart" IS NOT NULL) AND ("minuteOfDay" IS NULL) AND (cardinality(weekdays) = 0) AND ("dayOfMonth" IS NULL) AND ("everyMinutes" >= 10)) OR ((kind = 'event'::text) AND ("localStart" IS NULL) AND ("minuteOfDay" IS NULL) AND (cardinality(weekdays) = 0) AND ("dayOfMonth" IS NULL) AND ("everyMinutes" IS NULL)))));--> statement-breakpoint
ALTER TABLE "activity_item" DROP CONSTRAINT "activity_item_kind_check", ADD CONSTRAINT "activity_item_kind_check" CHECK (CASE "kind"
    WHEN 'approval' THEN "title" IS NOT NULL AND "channel" IS NOT NULL AND num_nonnulls("goalId", "reminderId", "occurrenceId") = 0
    WHEN 'question' THEN "title" IS NOT NULL AND num_nonnulls("goalId", "reminderId") = 1 AND num_nonnulls("channel", "room", "url", "occurrenceId") = 0
    WHEN 'run' THEN "occurrenceId" IS NOT NULL AND num_nonnulls("title", "channel", "room", "url", "goalId", "reminderId") = 0
    ELSE false END);