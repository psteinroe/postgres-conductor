import { execFileSync, spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { afterEach, beforeEach, expect, test } from "vitest";

const drift = resolve(import.meta.dirname, "../../../../formal/drift.mjs");
let dir: string;

const git = (...args: string[]) =>
	execFileSync("git", ["-c", "user.name=t", "-c", "user.email=t@example.com", ...args], {
		cwd: dir,
		stdio: "pipe",
	});

function commit(files: Record<string, string>) {
	for (const [path, text] of Object.entries(files)) {
		mkdirSync(dirname(join(dir, path)), { recursive: true });
		writeFileSync(join(dir, path), text);
	}
	git("add", ".");
	git("commit", "--no-verify", "--no-gpg-sign", "-m", "change");
}

const check = () => spawnSync("node", [drift, "main"], { cwd: dir, encoding: "utf8" });
const sqlFunction = (body: string) =>
	`create or replace function pgconductor.f() returns int as $function$\n${body}\n$function$;\n`;

beforeEach(() => {
	dir = mkdtempSync(join(tmpdir(), "pgc-drift-"));
	git("init", "-b", "main");
	commit({
		"formal/m/covers": "migrations/0000000001_setup.sql f\nsrc/a.ts run\n",
		"migrations/0000000001_setup.sql": sqlFunction("select 1"),
		"src/a.ts": "function run() {\n\tone();\n}\nfunction other() {\n\ttwo();\n}\n",
	});
	git("checkout", "-b", "change");
});

afterEach(() => rmSync(dir, { recursive: true, force: true }));

test("a new migration that redefines a covered function is drift until covers names it", () => {
	// Settings leave the definition as it is
	commit({
		"migrations/0000000002_a.sql": "alter function pgconductor.f() set enable_seqscan to off;",
	});
	expect(check()).toMatchObject({ status: 0 });

	const later = "migrations/0000000003_f.sql";
	commit({ [later]: sqlFunction("select 2") });
	expect(check()).toMatchObject({ status: 1, stdout: expect.stringContaining(later) });

	commit({ "formal/m/covers": `${later} f\nsrc/a.ts run\n` });
	expect(check().status).toBe(0);
});

test("lines that moved on the base since the branch started are not drift", () => {
	commit({ "src/a.ts": "function run() {\n\tone();\n}\nfunction other() {\n\tthree();\n}\n" });
	git("checkout", "main");
	const added = "// added\n".repeat(4);
	commit({
		"src/a.ts": `${added}function run() {\n\tone();\n}\nfunction other() {\n\ttwo();\n}\n`,
	});
	git("checkout", "change");
	expect(check()).toMatchObject({ status: 0 });
});
