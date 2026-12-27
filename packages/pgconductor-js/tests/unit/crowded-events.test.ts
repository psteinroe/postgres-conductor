import { afterEach, expect, test, vi } from "vitest";
import { CrowdedEvents } from "../../src/lib/crowded-events";

let now = 0;

function create(): CrowdedEvents {
	now = 1_000;
	vi.spyOn(performance, "now").mockImplementation(() => now);
	return new CrowdedEvents();
}

afterEach(() => {
	vi.restoreAllMocks();
});

test("only a slow match makes a check due, at most once a minute", () => {
	const events = create();
	expect(events.isCheckDue(["a"], 99)).toBe(false);
	expect(events.isCheckDue(["a"], 100)).toBe(true);
	events.record(["a"], []);
	expect(events.isCheckDue(["a"], 100)).toBe(false);
	expect(events.isCheckDue(["a", "b"], 100)).toBe(true);
	now += 60_000;
	expect(events.isCheckDue(["a"], 99)).toBe(false);
	expect(events.isCheckDue(["a"], 100)).toBe(true);
});

test("a crowded name is checked every minute, however fast its matches are", () => {
	const events = create();
	events.record(["a", "b"], ["a"]);
	expect(events.hasAny(["a"])).toBe(true);
	expect(events.hasAny(["b"])).toBe(false);
	expect(events.hasAny(["b", "a"])).toBe(true);
	expect(events.isCheckDue(["a"], 1)).toBe(false);
	now += 60_000;
	expect(events.isCheckDue(["a"], 1)).toBe(true);
});

test("a name that is no longer crowded is checked again at its next slow match", () => {
	const events = create();
	events.record(["a"], ["a"]);
	events.record(["a"], []);
	expect(events.hasAny(["a"])).toBe(false);
	expect(events.isCheckDue(["a"], 1)).toBe(false);
	expect(events.isCheckDue(["a"], 100)).toBe(true);
	events.record(["a"], []);
	expect(events.isCheckDue(["a"], 100)).toBe(false);
});
