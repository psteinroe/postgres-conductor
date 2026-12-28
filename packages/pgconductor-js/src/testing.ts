import type { Pool } from "pg";
import { parseDuration, type DurationInput } from "./lib/duration.js";

export type TestClock = {
	/** Current time: the faked time, or the system time */
	now(): Date;
	/** Fake database time, which keeps running from `date` */
	set(date: Date): Promise<void>;
	/** Move time forward, starting from the system time if it is not faked */
	advance(duration: DurationInput): Promise<void>;
	/** Return to real time */
	reset(): Promise<void>;
};

/**
 * Control time for everything that uses `pool`; pass the clock to `Conductor.create({ clock })` so workers follow it.
 * Fake time is a session setting, so `pool` must have a single connection (`max: 1`).
 */
export function createTestClock(pool: Pool): TestClock {
	if (pool.options.max !== 1) {
		throw new Error("createTestClock() needs a pool with a single connection: set max: 1");
	}
	let offsetMs = 0;
	let offset = "";

	// the database clock keeps the offset, so database and worker time run on together
	const setOffset = async (expression: string, values: unknown[]) => {
		const { rows } = await pool.query<{ offset: string; offset_ms: string }>(
			`with o as materialized (select ${expression} as value)
			select
				set_config('pgconductor.fake_offset', coalesce(o.value::text, ''), false) as offset,
				(coalesce(extract(epoch from o.value) * 1000, 0)::float8)::text as offset_ms
			from o`,
			values,
		);
		offset = rows[0]?.offset || "";
		// Date has millisecond precision; rounding up keeps now() from reading before the time set
		offsetMs = Math.ceil(Number(rows[0]?.offset_ms || 0));
	};

	// node-postgres replaces a connection that was idle for long, or whose `pool.query()` failed
	const { onConnect } = pool.options;
	pool.options.onConnect = async (client) => {
		// may return a promise, which its type does not say
		await Promise.resolve(onConnect?.(client));
		if (offset) {
			await client.query("select set_config('pgconductor.fake_offset', $1, false)", [offset]);
		}
	};

	return {
		now: () => new Date(Date.now() + offsetMs),
		set: (date) => setOffset("$1::timestamptz - clock_timestamp()", [date.toISOString()]),
		advance: (duration) =>
			setOffset(
				`coalesce(nullif(current_setting('pgconductor.fake_offset', true), '')::interval, interval '0')
					+ $1::float8 * interval '1 millisecond'`,
				[parseDuration(duration)],
			),
		reset: () => setOffset("null::interval", []),
	};
}
