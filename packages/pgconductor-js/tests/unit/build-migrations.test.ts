import { execFileSync, spawnSync } from "node:child_process";
import { cpSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, beforeEach, expect, test } from "vitest";

const root = resolve(import.meta.dirname, "../../../..");
let dir: string;

beforeEach(() => {
	dir = mkdtempSync(join(tmpdir(), "pgc-migrations-"));
	mkdirSync(join(dir, "scripts"));
	mkdirSync(join(dir, "migrations"));
	mkdirSync(join(dir, "packages/pgconductor-js/src/generated"), { recursive: true });
	cpSync(join(root, "scripts/build-migrations.sh"), join(dir, "scripts/build-migrations.sh"));
	writeFileSync(join(dir, "packages/pgconductor-js/package.json"), '{\n"version": "0.0.0"\n}\n');
	writeFileSync(join(dir, "migrations/0000000001_setup.sql"), "select 1;\n");
});

afterEach(() => rmSync(dir, { recursive: true, force: true }));

test("building fails when two migrations share a number, since only one would run", () => {
	const script = join(dir, "scripts/build-migrations.sh");
	execFileSync("bash", [script]);

	writeFileSync(join(dir, "migrations/0000000002_one.sql"), "select 1;\n");
	writeFileSync(join(dir, "migrations/0000000002_two.sql"), "select 2;\n");
	const { status, stderr } = spawnSync("bash", [script], { encoding: "utf8" });
	expect(status).toBe(1);
	expect(stderr).toContain("0000000002");
});
