import type { JsonValue } from "../database-client.js";

/**
 * A statement, or a part of one: a text with parameters, as `sql` builds it. `Rows` is what it
 * returns. Running it is `Connections.run()`'s job, so a statement can run again.
 */
export class Statement<Rows = unknown[]> {
	/** Only a type: no statement has it */
	declare readonly rows: Rows;

	constructor(
		private readonly strings: readonly string[],
		private readonly values: readonly unknown[],
	) {}

	toQuery(): { text: string; values: unknown[] } {
		const parameters: unknown[] = [];
		const text = this.write(parameters);
		return { text, values: parameters };
	}

	private write(parameters: unknown[]): string {
		let text = this.strings[0] || "";
		for (const [i, value] of this.values.entries()) {
			if (value instanceof Statement) {
				text += value.write(parameters);
			} else {
				// pg would send it as null
				if (value === undefined) throw new TypeError(`undefined in a statement: ${text.trim()} …`);
				text += `$${parameters.push(value)}`;
			}
			text += this.strings[i + 1];
		}
		return text;
	}
}

function tag<Rows = unknown[]>(
	strings: TemplateStringsArray,
	...values: unknown[]
): Statement<Rows> {
	return new Statement<Rows>(strings, values);
}

/**
 * Builds a `Statement` from a template: a statement in it becomes a part of the text, any other
 * value a parameter. An array is sent as a Postgres array; JSON goes through `sql.json()`.
 */
export const sql = Object.assign(tag, {
	/** `text` as it is, without parameters */
	unsafe: (text: string): Statement => new Statement([text], []),
	/** The value as JSON text, for a parameter cast to json or jsonb */
	json: (value: JsonValue | object): string => JSON.stringify(value),
});
