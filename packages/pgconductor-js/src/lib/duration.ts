export type DurationUnit = "ms" | "s" | "m" | "h" | "d";
export type DurationInput = number | `${number}${DurationUnit}`;

const DURATION_UNITS: Record<DurationUnit, number> = {
	ms: 1,
	s: 1_000,
	m: 60_000,
	h: 3_600_000,
	d: 86_400_000,
};

/** Parse a non-negative duration into integer milliseconds. */
export function parseDuration(value: DurationInput): number {
	if (typeof value === "number") {
		if (!Number.isFinite(value) || value < 0) {
			throw new Error("duration must be a non-negative finite number");
		}
		const milliseconds = Math.trunc(value);
		if (!Number.isSafeInteger(milliseconds)) {
			throw new Error("duration is too large");
		}
		return milliseconds;
	}

	const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/.exec(value);
	if (!match) {
		throw new Error(`invalid duration: ${value}`);
	}

	const product = Number(match[1]) * DURATION_UNITS[match[2] as DurationUnit];
	if (product > Number.MAX_SAFE_INTEGER) {
		throw new Error(`duration is too large: ${value}`);
	}
	// 15 digits drop the floating-point error: 1.1 * 3_600_000 is 3960000.0000000005
	return Number.isInteger(product) ? product : Math.trunc(Number(product.toPrecision(15)));
}
