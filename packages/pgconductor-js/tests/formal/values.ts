// TLA+ values as everystate prints them ("{s1, s2}", "\"pending\"", "[a |-> 1]", "<<1, 2>>",
// "(k :> 1 @@ j :> 2)") and their conversion to and from the JSON of trace observations. Every
// helper in tests/formal reads and compares model values through this file.

export type JsonValue =
	| null
	| boolean
	| number
	| string
	| JsonValue[]
	| { [key: string]: JsonValue };

export type TlaValue =
	| { kind: "bool"; value: boolean }
	| { kind: "int"; value: number }
	| { kind: "string"; value: string }
	| { kind: "model"; name: string }
	| { kind: "set"; elements: TlaValue[] }
	| { kind: "seq"; elements: TlaValue[] }
	| { kind: "record"; fields: [string, TlaValue][] }
	| { kind: "function"; entries: [TlaValue, TlaValue][] };

class Parser {
	private pos = 0;

	constructor(private readonly text: string) {}

	private fail(message: string): never {
		throw new Error(`${message} at ${this.pos} in TLA+ value: ${this.text}`);
	}

	private skip(): void {
		while (this.pos < this.text.length && /\s/.test(this.text.charAt(this.pos))) this.pos++;
	}

	private peek(token: string): boolean {
		this.skip();
		return this.text.startsWith(token, this.pos);
	}

	private eat(token: string): boolean {
		if (!this.peek(token)) return false;
		this.pos += token.length;
		return true;
	}

	private expect(token: string): void {
		if (!this.eat(token)) this.fail(`expected ${token}`);
	}

	done(): boolean {
		this.skip();
		return this.pos >= this.text.length;
	}

	/** Values separated by commas up to `close` (consumed) */
	list(close: string): TlaValue[] {
		const values: TlaValue[] = [];
		if (this.eat(close)) return values;
		do values.push(this.value());
		while (this.eat(","));
		this.expect(close);
		return values;
	}

	private identifier(): string {
		this.skip();
		const match = /^[A-Za-z_][A-Za-z0-9_]*/.exec(this.text.slice(this.pos));
		if (!match) this.fail("expected an identifier");
		this.pos += match[0].length;
		return match[0];
	}

	private string(): string {
		this.expect('"');
		let out = "";
		while (this.pos < this.text.length) {
			const c = this.text.charAt(this.pos++);
			if (c === '"') return out;
			if (c !== "\\") {
				out += c;
				continue;
			}
			const escaped = this.text.charAt(this.pos++);
			out += escaped === "n" ? "\n" : escaped === "t" ? "\t" : escaped === "r" ? "\r" : escaped;
		}
		return this.fail("unterminated string");
	}

	value(): TlaValue {
		this.skip();
		if (this.peek('"')) return { kind: "string", value: this.string() };
		if (this.eat("<<")) return { kind: "seq", elements: this.list(">>") };
		if (this.eat("{")) return { kind: "set", elements: this.list("}") };
		if (this.eat("[")) {
			const fields: [string, TlaValue][] = [];
			if (!this.eat("]")) {
				do {
					const name = this.identifier();
					this.expect("|->");
					fields.push([name, this.value()]);
				} while (this.eat(","));
				this.expect("]");
			}
			return { kind: "record", fields };
		}
		if (this.eat("(")) {
			const entries: [TlaValue, TlaValue][] = [];
			do {
				const key = this.value();
				this.expect(":>");
				entries.push([key, this.value()]);
			} while (this.eat("@@"));
			this.expect(")");
			return { kind: "function", entries };
		}
		const number = /^-?\d+/.exec(this.text.slice(this.pos));
		if (number) {
			this.pos += number[0].length;
			return { kind: "int", value: Number(number[0]) };
		}
		const name = this.identifier();
		if (name === "TRUE" || name === "FALSE") return { kind: "bool", value: name === "TRUE" };
		return { kind: "model", name };
	}
}

/** Parses one value as everystate prints it */
export function parseTla(text: string): TlaValue {
	const parser = new Parser(text);
	const value = parser.value();
	if (!parser.done()) throw new Error(`trailing input in TLA+ value: ${text}`);
	return value;
}

/** Parses an action label such as `Send(s1)` or `Claim` */
export function parseActionLabel(label: string): { action: string; params: TlaValue[] } {
	const open = label.indexOf("(");
	if (open < 0) return { action: label.trim(), params: [] };
	const parser = new Parser(label.slice(open + 1));
	const params = parser.list(")");
	if (!parser.done()) throw new Error(`trailing input in action label: ${label}`);
	return { action: label.slice(0, open).trim(), params };
}

function keyOf(value: TlaValue): string {
	if (value.kind === "string") return value.value;
	if (value.kind === "model") return value.name;
	if (value.kind === "int") return String(value.value);
	return JSON.stringify(toJson(value));
}

/**
 * The JSON a trace observation would hold for the value: a set is an array sorted by its
 * elements' JSON, a model value its name, a function an object keyed by its keys
 */
export function toJson(value: TlaValue): JsonValue {
	switch (value.kind) {
		case "bool":
		case "int":
		case "string":
			return value.value;
		case "model":
			return value.name;
		case "seq":
			return value.elements.map(toJson);
		case "set":
			return value.elements
				.map(toJson)
				.map((json) => ({ json, key: JSON.stringify(json) }))
				.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0))
				.map((e) => e.json);
		case "record":
			return Object.fromEntries(value.fields.map(([name, v]) => [name, toJson(v)]));
		case "function":
			return Object.fromEntries(value.entries.map(([k, v]) => [keyOf(k), toJson(v)]));
	}
}

function isObject(json: JsonValue): json is { [key: string]: JsonValue } {
	return typeof json === "object" && json !== null && !Array.isArray(json);
}

function matchesEntries(
	entries: [string, TlaValue][],
	json: { [key: string]: JsonValue },
): boolean {
	const partial = "..." in json;
	const keys = Object.keys(json).filter((k) => k !== "...");
	if (!partial && keys.length !== entries.length) return false;
	const byKey = new Map(entries);
	return keys.every((k) => {
		const v = byKey.get(k);
		const expected = json[k];
		return v !== undefined && expected !== undefined && matches(v, expected);
	});
}

/** Whether `json` matches the model value the way `everystate conform` matches observations */
export function matches(value: TlaValue, json: JsonValue): boolean {
	switch (value.kind) {
		case "bool":
		case "int":
			return json === value.value;
		case "string":
			return json === value.value;
		case "model":
			return json === value.name;
		case "seq":
			if (isObject(json)) {
				return matchesEntries(
					value.elements.map((v, i) => [String(i + 1), v]),
					json,
				);
			}
			return (
				Array.isArray(json) &&
				json.length === value.elements.length &&
				value.elements.every((v, i) => {
					const element = json[i];
					return element !== undefined && matches(v, element);
				})
			);
		case "set": {
			if (!Array.isArray(json) || json.length !== value.elements.length) return false;
			const unused = [...value.elements];
			return json.every((element) => {
				const i = unused.findIndex((v) => matches(v, element));
				if (i < 0) return false;
				unused.splice(i, 1);
				return true;
			});
		}
		case "record":
			return isObject(json) && matchesEntries(value.fields, json);
		case "function":
			return (
				isObject(json) &&
				matchesEntries(
					value.entries.map(([k, v]) => [keyOf(k), v]),
					json,
				)
			);
	}
}

/** Prints a value back in TLA+ syntax, for reports */
export function formatTla(value: TlaValue): string {
	switch (value.kind) {
		case "bool":
			return value.value ? "TRUE" : "FALSE";
		case "int":
			return String(value.value);
		case "string":
			return JSON.stringify(value.value);
		case "model":
			return value.name;
		case "set":
			return `{${value.elements.map(formatTla).join(", ")}}`;
		case "seq":
			return `<<${value.elements.map(formatTla).join(", ")}>>`;
		case "record":
			return `[${value.fields.map(([k, v]) => `${k} |-> ${formatTla(v)}`).join(", ")}]`;
		case "function":
			return `(${value.entries.map(([k, v]) => `${formatTla(k)} :> ${formatTla(v)}`).join(" @@ ")})`;
	}
}
