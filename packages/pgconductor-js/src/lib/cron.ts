import { CronExpressionParser } from "cron-parser";

export function nextCronOccurrence(expression: string, now: Date): Date {
	return CronExpressionParser.parse(expression, { currentDate: now, tz: "UTC" }).next().toDate();
}

// How often registration and ctx.schedule() move a schedule's first slot on when its occurrence
// was claimed or ended before they ran
export const MAX_SLOT_RETRIES = 10;
