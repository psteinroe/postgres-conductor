/** A row as Postgres returns it, for statements that do not declare theirs */
export type Row = { [column: string]: unknown };

type Parameter = string | number | boolean | null | readonly (string | number | null)[];

/** What a statement takes as a value; objects go through `json()` */
export type SqlValue = Parameter | Date | Statement<unknown>;

export type CompiledStatement = { text: string; values: Parameter[] };

/** SQL text with parameters, built by `sql`. A statement used as a value of another becomes part of its text. */
export class Statement<TRows = Row[]> {
	/** Only a type: the rows the statement returns */
	declare readonly rows: TRows;

	constructor(
		private readonly strings: readonly string[],
		private readonly values: readonly SqlValue[],
	) {}

	compile(): CompiledStatement {
		const compiled: CompiledStatement = { text: "", values: [] };
		this.appendTo(compiled);
		return compiled;
	}

	private appendTo(target: CompiledStatement): void {
		this.strings.forEach((text, i) => {
			target.text += text;
			if (i >= this.values.length) return;
			const value = this.values[i];
			// node-postgres would send null
			if (value === undefined) throw new Error("undefined is not a value for a SQL statement");
			if (value instanceof Statement) {
				value.appendTo(target);
				return;
			}
			// node-postgres sends a Date in the time zone of the process
			target.values.push(value instanceof Date ? value.toISOString() : value);
			target.text += `$${target.values.length}`;
		});
	}
}

/** Builds a statement. Values become parameters whose types Postgres infers, so cast them */
export function sql<TRows = Row[]>(
	strings: TemplateStringsArray,
	...values: SqlValue[]
): Statement<TRows> {
	return new Statement<TRows>(strings, values);
}

/** SQL text as it is, never for untrusted input */
export function raw<TRows = Row[]>(text: string): Statement<TRows> {
	return new Statement<TRows>([text], []);
}

/** A json parameter: node-postgres would send an array as a Postgres array */
export function json(value: unknown): string {
	return JSON.stringify(value);
}
