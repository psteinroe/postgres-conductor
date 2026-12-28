import { types } from "pg";

const { builtins } = types;
const TEXT_ARRAY = 1009;

// Its types call it a function, which it is not
const arrays = types.arrayParser as unknown as {
	create(source: string, transform: (entry: string) => string): { parse(): string[] };
};

const parsers = new Map<number, (value: string) => unknown>([
	[builtins.BOOL, (value) => value === "t"],
	[builtins.INT2, Number],
	[builtins.INT4, Number],
	[builtins.FLOAT4, Number],
	[builtins.FLOAT8, Number],
	[builtins.JSON, (value) => JSON.parse(value)],
	[builtins.JSONB, (value) => JSON.parse(value)],
	[builtins.TIMESTAMPTZ, (value) => new Date(value)],
	[TEXT_ARRAY, (value) => arrays.create(value, String).parse()],
]);

const asText = (value: string): string => value;

/**
 * How our statements' results are read, whatever the app sets for its own with
 * `types.setTypeParser()`: a type not listed stays text.
 */
export const statementTypes: { getTypeParser: typeof types.getTypeParser } = {
	getTypeParser: (oid: number) => parsers.get(oid) || asText,
};
