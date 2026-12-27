// Replay: take step orders from a model (a counterexample, -simulate behaviours, or the model's
// behaviour for a list of actions), force each step on the real code and compare the real state
// with the model's after every step (formal/README.md, "Conformance and replay").
import { mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { conform, everystate, TraceRecorder, type Observation } from "./trace";
import {
	formatTla,
	matches,
	parseActionLabel,
	parseTla,
	toJson,
	type JsonValue,
	type TlaValue,
} from "./values";

/** One state of a behaviour and the action that led to it (null for the initial state) */
export type Step = {
	action: string | null;
	params: TlaValue[];
	state: Record<string, TlaValue>;
};

/** `Send(s1)`, `Claim`, or `Init` for the initial state */
export function stepLabel(step: Step): string {
	if (!step.action) return "Init";
	if (step.params.length === 0) return step.action;
	return `${step.action}(${step.params.map(formatTla).join(",")})`;
}

const STATE_HEADER = /^(?:State \d+: |\\\* )<(.*)>\s*$/;
const BACK_TO = /^Back to state \d+/;
const SIMULATE_STATE = /^STATE_\d+ ==\s*$/;

function labelOf(header: string): string {
	// `Send(s1) line 52, col 3 to ... of module M` or `Initial predicate`
	const at = header.search(/ line \d+, col \d+/);
	return at < 0 ? header : header.slice(0, at);
}

/**
 * Parses the states of a TLC-style trace: the error trace everystate prints for a violation, or
 * a behaviour written by `-simulate file=PREFIX`. The first state is the initial state. A
 * liveness lasso's `Back to state` ends the steps.
 */
export function parseTlcTrace(text: string): Step[] {
	const steps: Step[] = [];
	let current: { label: string; lines: string[] } | null = null;

	const finish = () => {
		if (!current) return;
		const state: Record<string, TlaValue> = {};
		const assignments: string[] = [];
		for (const line of current.lines) {
			if (/^(\/\\ )?[A-Za-z_][A-Za-z0-9_]* = /.test(line)) assignments.push(line);
			else if (assignments.length > 0)
				assignments.push(`${assignments.pop() || ""} ${line.trim()}`);
		}
		for (const assignment of assignments) {
			const text = assignment.replace(/^\/\\ /, "");
			const eq = text.indexOf(" = ");
			state[text.slice(0, eq)] = parseTla(text.slice(eq + 3));
		}
		const first = steps.length === 0;
		const { action, params } = first
			? { action: null, params: [] }
			: parseActionLabel(labelOf(current.label));
		steps.push({ action, params, state });
		current = null;
	};

	let pendingLabel: string | null = null;
	for (const raw of text.split("\n")) {
		const line = raw.trimEnd();
		if (BACK_TO.test(line)) break;
		const header = STATE_HEADER.exec(line);
		if (header) {
			finish();
			const label = header[1] || "";
			// -simulate files put the label in a comment above `STATE_n ==`
			if (line.startsWith("\\*")) pendingLabel = label;
			else current = { label, lines: [] };
			continue;
		}
		if (SIMULATE_STATE.test(line)) {
			finish();
			current = { label: pendingLabel || "", lines: [] };
			pendingLabel = null;
			continue;
		}
		if (!current) continue;
		if (line === "" || line.startsWith("=")) {
			finish();
			continue;
		}
		current.lines.push(line);
	}
	finish();
	return steps;
}

export type ModelOptions = {
	/** directory in formal/, e.g. "signals" */
	model: string;
	/** the .tla file */
	spec: string;
	/** a .cfg other than the spec's own */
	config?: string;
};

function configArgs(config?: string): string[] {
	return config ? ["-config", config] : [];
}

/**
 * The counterexample of a configuration that fails (a mutation): its exit status, the name of
 * the violated property, and its steps. `-json` gives the status and name; its trace leaves out
 * action parameters, so the steps are read from the error trace of a run without it.
 */
export function counterexample(options: ModelOptions): {
	status: number;
	name: string;
	steps: Step[];
} {
	const args = [...configArgs(options.config), options.spec];
	const json = everystate(options.model, ["-json", ...args]);
	const line = json.stdout.trim().split("\n").at(-1) || "{}";
	const result: { status?: string; name?: string } = JSON.parse(line);
	if (json.status === 0) {
		throw new Error(`${options.spec} ${options.config || ""} passes: there is no counterexample`);
	}
	const text = everystate(options.model, args);
	const steps = parseTlcTrace(text.stdout);
	if (steps.length === 0) {
		throw new Error(`no error trace in everystate's output:\n${text.stdout}${text.stderr}`);
	}
	return { status: json.status, name: result.name || result.status || "", steps };
}

/** Behaviours of `-simulate num=N`, each a list of steps; the same seed gives the same ones */
export function simulate(
	options: ModelOptions & { num: number; depth?: number; seed: number },
): Step[][] {
	const dir = mkdtempSync(join(tmpdir(), "pgc-simulate-"));
	try {
		const run = everystate(options.model, [
			"-simulate",
			`num=${options.num},file=${join(dir, "behavior")}`,
			...(options.depth ? ["-depth", String(options.depth)] : []),
			"-seed",
			String(options.seed),
			...configArgs(options.config),
			options.spec,
		]);
		if (run.status !== 0) {
			throw new Error(`simulation failed (exit ${run.status}):\n${run.stdout}${run.stderr}`);
		}
		const index = (file: string) => (/(\d+)$/.exec(file)?.[1] || "0").padStart(8, "0");
		return readdirSync(dir)
			.sort((a, b) => (index(a) < index(b) ? -1 : 1))
			.map((file) => parseTlcTrace(readFileSync(join(dir, file), "utf8")));
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
}

/**
 * The model's behaviour for a sequence of actions: the states the configuration reaches when it
 * takes them in this order, e.g. a mutation's counterexample replayed on the design the code
 * has. Throws when the configuration cannot take them.
 */
export function behaviorOf(
	options: ModelOptions & { actions: Pick<Step, "action" | "params">[] },
): Step[] {
	const observations: Observation<Record<string, JsonValue>>[] = [];
	if (options.actions[0]?.action) observations.push({ state: {} });
	for (const step of options.actions) {
		observations.push(
			step.action
				? {
						action: step.action,
						...(step.params.length > 0 ? { params: step.params.map(toJson) } : {}),
						state: {},
					}
				: { state: {} },
		);
	}
	const result = conform({ ...options, trace: observations, behavior: true });
	const behavior = result.json?.behavior;
	if (result.status !== 0 || !behavior) {
		throw new Error(`${options.spec} cannot take these steps:\n${result.report()}`);
	}
	return behavior.map((entry, i) => ({
		action: entry.action,
		params: options.actions[i - (observations.length - options.actions.length)]?.params || [],
		state: Object.fromEntries(Object.entries(entry.state).map(([k, v]) => [k, parseTla(v)])),
	}));
}

export type ReplayStep = {
	index: number;
	action: string;
	/** the action's parameters as trace JSON */
	params: JsonValue[];
	/** the model's variables after the step, as trace JSON */
	expected: Record<string, JsonValue>;
	/** the step after this one, for drivers that must prepare it (e.g. take a lock first) */
	next: Step | undefined;
	steps: Step[];
};

/**
 * Forces one action on the real code. It may return the observed variables itself, when they
 * can only be read in commit order inside a transaction it holds; otherwise `observe` reads them.
 */
export type Driver<S> = (step: ReplayStep) => Promise<S | void>;

export type ReplayOptions<S extends Record<string, JsonValue>> = {
	drivers: Record<string, Driver<S>>;
	/** reads the observed variables from the real system, after each step committed */
	observe: () => Promise<S>;
	/** observations are appended here as well, e.g. to check the replay with conform() */
	trace?: TraceRecorder<S>;
};

export class ReplayMismatch extends Error {
	constructor(
		readonly step: Step,
		readonly index: number,
		readonly differs: { variable: string; expected: string; observed: JsonValue }[],
		readonly trace: TraceRecorder<Record<string, JsonValue>>,
	) {
		super(
			`step ${index} ${stepLabel(step)}: the real state differs from the model's\n` +
				differs
					.map((d) => `  ${d.variable}: model ${d.expected}, real ${JSON.stringify(d.observed)}`)
					.join("\n") +
				`\nsteps so far: ${trace.actions().join(" ")}`,
		);
	}
}

/** The variables of `observed` whose value does not match the model's state */
export function compareState(
	expected: Record<string, TlaValue>,
	observed: Record<string, JsonValue>,
): { variable: string; expected: string; observed: JsonValue }[] {
	return Object.entries(observed).flatMap(([variable, value]) => {
		const model = expected[variable];
		if (model === undefined) throw new Error(`the model has no variable ${variable}`);
		return matches(model, value) ? [] : [{ variable, expected: formatTla(model), observed: value }];
	});
}

/** Steps from labels such as `Init`, `Claim`, `Send(s1)`, with no model state: for drive() */
export function stepsOf(labels: string[]): Step[] {
	return labels.map((label) =>
		label === "Init"
			? { action: null, params: [], state: {} }
			: { ...parseActionLabel(label), state: {} },
	);
}

async function run<S extends Record<string, JsonValue>>(
	steps: Step[],
	options: ReplayOptions<S>,
	compare: boolean,
): Promise<TraceRecorder<S>> {
	const trace = options.trace || new TraceRecorder<S>();
	const seen = new TraceRecorder<Record<string, JsonValue>>();
	for (const [index, step] of steps.entries()) {
		let observed: S | void = undefined;
		if (step.action) {
			const driver = options.drivers[step.action];
			if (!driver) throw new Error(`no driver for action ${step.action}`);
			observed = await driver({
				index,
				action: step.action,
				params: step.params.map(toJson),
				expected: Object.fromEntries(Object.entries(step.state).map(([k, v]) => [k, toJson(v)])),
				next: steps[index + 1],
				steps,
			});
		}
		const state = observed || (await options.observe());
		const params = step.action && step.params.length > 0 ? step.params.map(toJson) : undefined;
		trace.push(state, step.action || undefined, params);
		seen.push(state, step.action || undefined, params);
		if (!compare) continue;
		const differs = compareState(step.state, state);
		if (differs.length > 0) throw new ReplayMismatch(step, index, differs, seen);
	}
	return trace;
}

/**
 * Replays the steps on the real code: for the initial state it only observes; for every other
 * step it calls the driver named after the action, then compares the observed variables with the
 * model's state after the step. Throws a ReplayMismatch at the first difference and returns the
 * observations otherwise.
 */
export function replay<S extends Record<string, JsonValue>>(
	steps: Step[],
	options: ReplayOptions<S>,
): Promise<TraceRecorder<S>> {
	return run(steps, options, true);
}

/**
 * Forces the steps with the same drivers and records what the code did, without comparing it
 * with a model state: for a conformance test of a hand-picked step order, checked with conform().
 */
export function drive<S extends Record<string, JsonValue>>(
	steps: Step[],
	options: ReplayOptions<S>,
): Promise<TraceRecorder<S>> {
	return run(steps, options, false);
}
