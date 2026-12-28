import { describe, expect, test } from "vitest";
import { parseDuration } from "../../src/index";

describe("duration API", () => {
	test("parses numeric and unit durations", () => {
		expect(parseDuration(12.9)).toBe(12);
		expect(parseDuration("1.5s")).toBe(1500);
		expect(parseDuration("2m")).toBe(120000);
	});

	test("accepts fractions that floating point cannot multiply exactly", () => {
		expect(parseDuration("1.1h")).toBe(3_960_000);
		expect(parseDuration("2.3h")).toBe(8_280_000);
		expect(parseDuration("1.1d")).toBe(95_040_000);
		expect(parseDuration("4.35m")).toBe(261_000);
		expect(parseDuration("1.001s")).toBe(1001);
		// Like the number 0.5
		expect(parseDuration("0.5ms")).toBe(0);
	});

	test("rejects durations too large for an integer", () => {
		expect(() => parseDuration("9007199254740992ms")).toThrow("too large");
		expect(() => parseDuration("999999999999d")).toThrow("too large");
	});

	test("rejects invalid durations", () => {
		for (const value of [-1, Number.NaN, Number.POSITIVE_INFINITY, "", "1", "-1s", "1x"] as const) {
			expect(() => parseDuration(value as never)).toThrow();
		}
	});
});
