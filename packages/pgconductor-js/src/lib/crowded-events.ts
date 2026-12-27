/** Matching an event is only looked into when it took this long */
const SLOW_MATCH_MS = 100;
/** How long the answer for an event name is kept before it is checked again */
const CHECK_INTERVAL_MS = 60_000;

/**
 * Remembers the event names whose matching gains from skipping crowded fields (see
 * `QueryBuilder.skipCrowdedFields()`). A name is checked after a slow match, at most once a
 * minute, and checked again every minute while it is crowded. So a database whose events match
 * quickly never runs the check nor the other statement. Being wrong costs time, never a match.
 */
export class CrowdedEvents {
	private readonly checks = new Map<string, { at: number; crowded: boolean }>();

	hasAny(names: string[]): boolean {
		return names.some((name) => this.checks.get(name)?.crowded);
	}

	isCheckDue(names: string[], elapsedMs: number): boolean {
		return names.some((name) => {
			const check = this.checks.get(name);
			if (check && performance.now() - check.at < CHECK_INTERVAL_MS) return false;
			return check?.crowded || elapsedMs >= SLOW_MATCH_MS;
		});
	}

	record(names: string[], crowded: string[]): void {
		const at = performance.now();
		for (const name of names) {
			const isCrowded = crowded.includes(name);
			// The events of this batch may only have lacked the shared value (another tenant), so the
			// next slow match of a name that was crowded is checked without waiting
			if (!isCrowded && this.checks.get(name)?.crowded) this.checks.delete(name);
			else this.checks.set(name, { at, crowded: isCrowded });
		}
	}
}
