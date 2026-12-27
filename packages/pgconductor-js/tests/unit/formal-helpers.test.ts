import { describe, expect, test } from "vitest";
import { Valve, intercept } from "../formal/control";
import {
	behaviorOf,
	compareState,
	counterexample,
	parseTlcTrace,
	simulate,
	stepLabel,
	stepsOf,
} from "../formal/replay";
import { conform, TraceRecorder } from "../formal/trace";
import {
	formatTla,
	matches,
	parseActionLabel,
	parseTla,
	toJson,
	type TlaValue,
} from "../formal/values";

describe("TLA+ values", () => {
	test("parses what everystate prints", () => {
		expect(toJson(parseTla("{}"))).toEqual([]);
		expect(toJson(parseTla("{s2, s1}"))).toEqual(["s1", "s2"]);
		expect(toJson(parseTla('"pending"'))).toBe("pending");
		expect(toJson(parseTla('"a \\"b\\""'))).toBe('a "b"');
		expect(toJson(parseTla("-3"))).toBe(-3);
		expect(toJson(parseTla("TRUE"))).toBe(true);
		expect(toJson(parseTla("<<1, <<>>, {a}>>"))).toEqual([1, [], ["a"]]);
		expect(toJson(parseTla('[status |-> "running", n |-> 2]'))).toEqual({
			status: "running",
			n: 2,
		});
		expect(toJson(parseTla('(w1 :> "idle" @@ w2 :> "busy")'))).toEqual({
			w1: "idle",
			w2: "busy",
		});
		expect(toJson(parseTla("(1 :> TRUE)"))).toEqual({ "1": true });
		expect(() => parseTla("{a")).toThrow();
		expect(() => parseTla("a b")).toThrow();
	});

	test("prints values back", () => {
		for (const text of ["{s1, s2}", '<<1, "x">>', "[a |-> TRUE]", "(k :> 1 @@ j :> 2)", "m1"]) {
			expect(formatTla(parseTla(text))).toBe(text);
		}
	});

	test("matches JSON the way conform does", () => {
		const set = parseTla("{s1, s2}");
		expect(matches(set, ["s2", "s1"])).toBe(true);
		expect(matches(set, ["s1"])).toBe(false);
		expect(matches(set, ["s1", "s1"])).toBe(false);
		expect(matches(parseTla("<<1, 2>>"), [2, 1])).toBe(false);
		expect(matches(parseTla("<<1, 2>>"), [1, 2])).toBe(true);
		expect(matches(parseTla("<<1, 2>>"), { "2": 2, "...": 0 })).toBe(true);
		expect(matches(parseTla("m1"), "m1")).toBe(true);
		expect(matches(parseTla('"3"'), 3)).toBe(false);
		const record = parseTla("[a |-> 1, b |-> {x}]");
		expect(matches(record, { a: 1, b: ["x"] })).toBe(true);
		expect(matches(record, { a: 1 })).toBe(false);
		expect(matches(record, { a: 1, "...": 0 })).toBe(true);
		expect(matches(parseTla("(w1 :> 0)"), { w1: 0 })).toBe(true);
	});

	test("parses action labels", () => {
		expect(parseActionLabel("Claim")).toEqual({ action: "Claim", params: [] });
		const { action, params } = parseActionLabel('Lease(w1, 2, "x")');
		expect(action).toBe("Lease");
		expect(params.map(toJson)).toEqual(["w1", 2, "x"]);
	});
});

const ERROR_TRACE = `Starting...
Error: Invariant NoLostSignal is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
/\\ stored = {}
/\\ status = "pending"

State 2: <Claim line 60, col 3 to line 63, col 71 of module SignalSettlement>
/\\ stored = {}
/\\ status = "running"

State 3: <Send(s1) line 52, col 3 to line 56, col 78 of module SignalSettlement>
/\\ stored = {s1}
/\\ status = "running"

117 states generated, 76 distinct states found, 40 states left on queue.
`;

const SIMULATED = `---------------- MODULE /tmp/x/behavior_0_0 -----------------
\\* <Init line 44, col 3 to line 47, col 42 of module SignalSettlement>
STATE_1 ==
/\\ stored = {}
/\\ status = "pending"


\\* <Send(s3) line 52, col 3 to line 56, col 78 of module SignalSettlement>
STATE_2 ==
/\\ stored = {s3}
/\\ status = "pending"

=================================================
`;

describe("TLC traces", () => {
	test("reads an error trace", () => {
		const steps = parseTlcTrace(ERROR_TRACE);
		expect(steps.map(stepLabel)).toEqual(["Init", "Claim", "Send(s1)"]);
		expect(toJson(steps[2]?.state.stored ?? parseTla("{}"))).toEqual(["s1"]);
	});

	test("reads a simulated behaviour", () => {
		const steps = parseTlcTrace(SIMULATED);
		expect(steps.map(stepLabel)).toEqual(["Init", "Send(s3)"]);
		expect(steps[1]?.params.map(toJson)).toEqual(["s3"]);
	});

	test("reads step labels", () => {
		const steps = stepsOf(["Init", "Claim", "Send(s1)"]);
		expect(steps.map(stepLabel)).toEqual(["Init", "Claim", "Send(s1)"]);
		expect(steps[2]?.params.map(toJson)).toEqual(["s1"]);
	});

	test("joins values printed over several lines and stops at a lasso", () => {
		const steps = parseTlcTrace(`State 1: <Initial predicate>
/\\ x = [ a |-> 1,
  b |-> 2 ]
/\\ y = 0

State 2: <Step line 1, col 1 to line 1, col 2 of module M>
/\\ x = [a |-> 1, b |-> 3]
/\\ y = 1

Back to state 1: <Step line 1, col 1 to line 1, col 2 of module M>
`);
		expect(steps).toHaveLength(2);
		expect(toJson(steps[0]?.state.x ?? parseTla("0"))).toEqual({ a: 1, b: 2 });
	});

	test("compares observed variables with the model's", () => {
		const [, claim] = parseTlcTrace(ERROR_TRACE);
		const state = claim?.state || {};
		expect(compareState(state, { status: "running", stored: [] })).toEqual([]);
		expect(compareState(state, { status: "pending" })).toEqual([
			{ variable: "status", expected: '"running"', observed: "pending" },
		]);
		expect(() => compareState(state, { other: 1 })).toThrow("no variable other");
	});
});

describe("TraceRecorder", () => {
	test("writes JSON lines in order", () => {
		const trace = new TraceRecorder<{ n: number }>();
		trace.push({ n: 0 });
		trace.push({ n: 1 }, "Send", ["s1"]);
		trace.push({ n: 1 }, "Claim");
		expect(trace.actions()).toEqual(["Init", "Send(s1)", "Claim"]);
		expect(trace.count("Claim")).toBe(1);
		expect(trace.toJsonl()).toBe(
			'{"state":{"n":0}}\n{"action":"Send","params":["s1"],"state":{"n":1}}\n{"action":"Claim","state":{"n":1}}\n',
		);
	});
});

describe("control", () => {
	test("a valve lets calls through on the test's terms", async () => {
		const valve = new Valve();
		const order: number[] = [];
		const calls = [1, 2, 3].map((n) => valve.run(async () => order.push(n)));
		await Promise.resolve();
		expect(order).toEqual([]);
		valve.allow(1);
		await valve.whenPassed(1);
		expect(order).toEqual([1]);
		valve.open();
		await Promise.all(calls);
		expect(order).toEqual([1, 2, 3]);
		await valve.whenIdle();
	});

	test("intercept pauses around a method and restores it", async () => {
		const target = {
			value: 1,
			async read(add: number): Promise<number> {
				return this.value + add;
			},
		};
		const seen: string[] = [];
		const handle = intercept(target, "read", {
			before: ([add]) => {
				seen.push(`before ${add}`);
			},
			after: (_args, result) => {
				seen.push(`after ${result}`);
			},
			filter: ([add]) => add > 0,
		});
		expect(await target.read(1)).toBe(2);
		expect(await target.read(0)).toBe(1);
		expect(seen).toEqual(["before 1", "after 2"]);
		expect(handle.calls()).toBe(1);
		handle.restore();
		expect(await target.read(1)).toBe(2);
		expect(handle.calls()).toBe(1);
	});
});

// Runs everystate on formal/signals (no database)
describe("steps from a model", () => {
	const signals = { model: "signals", spec: "SignalSettlement.tla" };
	const status = (state: Record<string, TlaValue> | undefined) =>
		state?.status ? toJson(state.status) : undefined;

	test("counterexample() reads a mutation's counterexample with its parameters", () => {
		const result = counterexample({ ...signals, config: "SnapshotCount.cfg" });
		expect(result.status).toBe(12);
		expect(result.name).toBe("NoLostSignal");
		expect(result.steps.map(stepLabel)).toEqual([
			"Init",
			"Claim",
			"BeginSettle",
			"Send(s1)",
			"Settle",
		]);
		expect(status(result.steps.at(-1)?.state)).toBe("completed");
	});

	test("behaviorOf() takes the same steps on another configuration", () => {
		const { steps } = counterexample({ ...signals, config: "SnapshotCount.cfg" });
		const behavior = behaviorOf({ ...signals, actions: steps });
		expect(behavior.map(stepLabel)).toEqual(steps.map(stepLabel));
		expect(status(behavior.at(-1)?.state)).toBe("pending");
		expect(() => behaviorOf({ ...signals, actions: [{ action: "Settle", params: [] }] })).toThrow(
			"cannot take these steps",
		);
	});

	test("simulate() repeats its behaviours for a seed", () => {
		const options = { ...signals, num: 3, depth: 6, seed: 42 };
		const behaviors = simulate(options);
		expect(behaviors).toHaveLength(3);
		for (const steps of behaviors) {
			expect(steps[0]?.action).toBe(null);
			expect(steps.length).toBeGreaterThan(1);
			expect(steps.length).toBeLessThanOrEqual(7);
		}
		expect(simulate(options).map((s) => s.map(stepLabel))).toEqual(
			behaviors.map((s) => s.map(stepLabel)),
		);
	});

	test("conform() returns the report and the JSON result", () => {
		const trace = new TraceRecorder();
		trace.push({ status: "pending" });
		trace.push({ status: "completed" }, "Claim");
		const result = conform({ ...signals, trace });
		expect(result.status).toBe(20);
		expect(result.json?.status).toBe("mismatch");
		expect(result.report()).toContain("cannot be matched");
	});
});
