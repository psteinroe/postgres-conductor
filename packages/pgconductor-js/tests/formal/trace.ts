// Trace conformance: record a run of the real code in a model's terms and check with
// `everystate conform` that it is a behaviour of the model (formal/README.md, "Conformance and
// replay").
import { spawnSync } from "node:child_process";
import { accessSync, constants, existsSync, mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect } from "vitest";
import type { JsonValue } from "./values";

const FORMAL_ROOT = fileURLToPath(new URL("../../../../formal/", import.meta.url));
const INSTALLED = fileURLToPath(new URL("../../node_modules/.bin/everystate", import.meta.url));

const NATIVE = fileURLToPath(
	new URL(
		`../../node_modules/everystate/native/${process.platform}-${process.arch}/everystate`,
		import.meta.url,
	),
);

function isExecutable(path: string): boolean {
	try {
		accessSync(path, constants.X_OK);
		return true;
	} catch {
		return false;
	}
}

/**
 * The installed everystate and the arguments before its own. Its bin starts Node only to run the
 * platform's native binary, which takes longer than most checks, so that binary runs directly
 */
function command(): [string, string[]] {
	if (!process.env.EVERYSTATE_BINARY && isExecutable(NATIVE)) return [NATIVE, []];
	if (existsSync(INSTALLED)) return [INSTALLED, []];
	return ["npx", ["-y", `everystate@${process.env.EVERYSTATE_VERSION || "0.4.6"}`]];
}

/** The directory of a model in formal/, e.g. `formal/signals` for "signals" */
export function modelDir(model: string): string {
	return join(FORMAL_ROOT, model);
}

export type EverystateRun = { status: number; stdout: string; stderr: string };

/**
 * Runs everystate in the model's directory: the version installed in packages/pgconductor-js,
 * else npx with EVERYSTATE_VERSION (like formal/verify.sh)
 */
export function everystate(model: string, args: string[]): EverystateRun {
	const [file, prefix] = command();
	const result = spawnSync(file, [...prefix, ...args], {
		cwd: modelDir(model),
		encoding: "utf8",
		maxBuffer: 64 * 1024 * 1024,
	});
	if (result.error) throw result.error;
	return {
		status: result.status === null ? -1 : result.status,
		stdout: result.stdout,
		stderr: result.stderr,
	};
}

export type Params = JsonValue[] | { [name: string]: JsonValue };

/** One line of a trace: the action that happened and the observed variables after it */
export type Observation<S = Record<string, JsonValue>> = {
	action?: string;
	params?: Params;
	state: S;
};

/** Observations in the order their steps committed */
export class TraceRecorder<S = Record<string, JsonValue>> {
	readonly observations: Observation<S>[] = [];

	/** Appends an observation; without `action`, the first one is the initial state */
	push(state: S, action?: string, params?: Params): void {
		this.observations.push({
			...(action ? { action } : {}),
			...(params ? { params } : {}),
			state,
		});
	}

	/** `Init`, `Claim`, `Send(s1)`, ... in order, for asserting the steps a test forced */
	actions(): string[] {
		return this.observations.map((o) => {
			if (!o.action) return "Init";
			if (!o.params) return o.action;
			const params = Array.isArray(o.params) ? o.params : Object.values(o.params);
			return `${o.action}(${params.map((p) => (typeof p === "string" ? p : JSON.stringify(p))).join(",")})`;
		});
	}

	/** How many observations name `action` */
	count(action: string): number {
		return this.observations.filter((o) => o.action === action).length;
	}

	/** The last observation's state */
	last(): S | undefined {
		return this.observations.at(-1)?.state;
	}

	toJsonl(): string {
		return this.observations.map((o) => JSON.stringify(o)).join("\n") + "\n";
	}

	write(path: string): string {
		writeFileSync(path, this.toJsonl());
		return path;
	}
}

let traceDir: string | undefined;

/** PGC_TRACE_DIR keeps the traces a test checks; otherwise they go to a temporary directory */
export function traceDirectory(): string {
	if (!traceDir) {
		traceDir = process.env.PGC_TRACE_DIR || mkdtempSync(join(tmpdir(), "pgc-trace-"));
		mkdirSync(traceDir, { recursive: true });
	}
	return traceDir;
}

/** The parts of `everystate conform -json` the helpers read; the rest is passed through */
export type ConformJson = {
	status: string;
	message?: string;
	line?: number;
	matched?: number;
	behavior?: { line: number; action: string | null; state: Record<string, string> }[];
	[key: string]: unknown;
};

export type ConformOptions<S> = {
	/** directory in formal/, e.g. "signals" */
	model: string;
	/** the .tla file, e.g. "SignalSettlement.tla" */
	spec: string;
	/** a .cfg other than the spec's own */
	config?: string;
	/** observations, a recorder or the path of a JSONL file */
	trace: TraceRecorder<S> | Observation<S>[] | string;
	/** file name in traceDirectory() when the trace is not a path */
	name?: string;
	/** -hidden N: unlogged steps allowed before each observation */
	hidden?: number;
	/** -stutter: observations without an action may repeat the state */
	stutter?: boolean;
	/** -behavior: the JSON includes one full behaviour of the spec matching the trace */
	behavior?: boolean;
};

export type ConformResult = {
	/** 0 conforms, 20 does not, 12 the run breaks an invariant (see everystate conform -help) */
	status: number;
	/** the human report; reading it runs the check again, so only a failure should */
	readonly output: string;
	/** the -json result, null when everystate printed none */
	json: ConformJson | null;
	tracePath: string;
};

let traceCount = 0;

function writeTrace<S>(trace: TraceRecorder<S> | Observation<S>[], name?: string): string {
	const recorder = trace instanceof TraceRecorder ? trace : new TraceRecorder<S>();
	if (!(trace instanceof TraceRecorder)) recorder.observations.push(...trace);
	const file = `${name || `trace-${process.pid}-${++traceCount}`}.jsonl`;
	return recorder.write(join(traceDirectory(), file));
}

function lastJson(stdout: string): ConformJson | null {
	const line = stdout.trim().split("\n").at(-1);
	if (!line) return null;
	try {
		const parsed: ConformJson = JSON.parse(line);
		return parsed;
	} catch {
		return null;
	}
}

/** Runs `everystate conform` on a trace */
export function conform<S>(options: ConformOptions<S>): ConformResult {
	const tracePath =
		typeof options.trace === "string" ? options.trace : writeTrace(options.trace, options.name);
	const args = [
		"conform",
		"-trace",
		tracePath,
		...(options.config ? ["-config", options.config] : []),
		...(options.hidden ? ["-hidden", String(options.hidden)] : []),
		...(options.stutter ? ["-stutter"] : []),
		...(options.behavior ? ["-behavior"] : []),
	];
	const json = everystate(options.model, [...args, "-json", options.spec]);
	return {
		status: json.status,
		// a check can take 30s, and everystate prints either the JSON or the report
		get output() {
			const text = everystate(options.model, [...args, options.spec]);
			return `${text.stdout}${text.stderr}`;
		},
		json: lastJson(json.stdout),
		tracePath,
	};
}

function expectStatus(result: ConformResult, status: number): void {
	const report = result.status === status ? "" : `${result.tracePath}\n${result.output}`;
	expect(result.status, report).toBe(status);
}

/** Asserts that a trace conforms, printing everystate's report and the trace path otherwise */
export function expectConforms(result: ConformResult): void {
	expectStatus(result, 0);
}

/** Asserts that a trace is no behaviour of the model (exit 20), e.g. of a mutation */
export function expectDoesNotConform(result: ConformResult): void {
	expectStatus(result, 20);
}
