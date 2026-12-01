// Flags changes to code a model describes when the model is not changed with it.
//
//   node formal/drift.mjs [base]     # base defaults to origin/main; compares base...HEAD
//
// Each formal/<model>/covers lists what the model stands for, one entry per line:
//   <path>              the whole file
//   <path> <symbol>     one SQL function (`function pgconductor.<symbol>(` to `$function$;`)
//                       or one TypeScript function or method (to the `}` at its indentation)
// The check fails when a change touches a covered block and neither the model's directory
// changed nor a commit since base carries the trailer `Model-Unaffected: <model>`. It also fails
// when an entry no longer resolves, so a rename cannot silently drop coverage.
import { execFileSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

const root = execFileSync("git", ["rev-parse", "--show-toplevel"], { encoding: "utf8" }).trim();
const base = process.argv[2] || "origin/main";
const git = (...args) =>
	execFileSync("git", args, { cwd: root, encoding: "utf8", maxBuffer: 64 * 1024 * 1024 });

function show(rev, path) {
	try {
		return git("show", `${rev}:${path}`);
	} catch {
		return null;
	}
}

function escape(s) {
	return s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

// 1-based inclusive line range of a symbol, or null when it is not found.
function block(text, path, symbol) {
	const lines = text.split("\n");
	if (!symbol) return [1, lines.length];
	if (path.endsWith(".sql")) {
		const start = lines.findIndex((l) =>
			new RegExp(`function\\s+pgconductor\\.${escape(symbol)}\\s*\\(`).test(l),
		);
		if (start < 0) return null;
		const end = lines.findIndex((l, i) => i > start && l.includes("$function$;"));
		return [start + 1, (end < 0 ? lines.length - 1 : end) + 1];
	}
	const head = new RegExp(
		`^(\\s*)(export\\s+)?(default\\s+)?((private|public|protected|static|readonly|async|get|set)\\s+)*(function\\s*\\*?\\s*|const\\s+|let\\s+)?${escape(symbol)}\\s*[(<=:]`,
	);
	const start = lines.findIndex((l) => head.test(l));
	if (start < 0) return null;
	const indent = head.exec(lines[start])[1];
	const end = lines.findIndex(
		(l, i) => i > start && l.startsWith(indent) && /^[}\])]/.test(l.slice(indent.length)),
	);
	return [start + 1, (end < 0 ? lines.length - 1 : end) + 1];
}

// Changed lines of a file between base and HEAD, as ranges on each side.
function changes(path) {
	const out = git("diff", "-U0", `${base}...HEAD`, "--", path);
	const ranges = { old: [], new: [] };
	for (const m of out.matchAll(/^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@/gm)) {
		const [a, b, c, d] = [m[1], m[2] || "1", m[3], m[4] || "1"].map(Number);
		ranges.old.push(b === 0 ? [a, a + 1] : [a, a + b - 1]);
		ranges.new.push(d === 0 ? [c, c + 1] : [c, c + d - 1]);
	}
	return ranges;
}

const overlaps = (r, b) => b && r.some(([s, e]) => s <= b[1] && e >= b[0]);

const changed = new Set(git("diff", "--name-only", `${base}...HEAD`).split("\n").filter(Boolean));
const messages = git("log", "--format=%B", `${base}..HEAD`);
const formal = join(root, "formal");
const problems = [];
let entries = 0;

for (const model of readdirSync(formal).sort()) {
	const covers = join(formal, model, "covers");
	if (!existsSync(covers)) continue;
	const modelChanged = [...changed].some((f) => f.startsWith(`formal/${model}/`));
	const waived = new RegExp(`^Model-Unaffected:\\s*${escape(model)}\\s*$`, "m").test(messages);
	for (const raw of readFileSync(covers, "utf8").split("\n")) {
		const line = raw.trim();
		if (!line || line.startsWith("#")) continue;
		entries++;
		const [path, symbol] = line.split(/\s+/);
		const now = show("HEAD", path);
		const range = now === null ? null : block(now, path, symbol);
		if (!range) {
			problems.push(
				`${model}: covers entry "${line}" no longer resolves; update formal/${model}/covers`,
			);
			continue;
		}
		if (!changed.has(path) || modelChanged || waived) continue;
		const before = show(base, path);
		const diff = changes(path);
		const old = before === null ? null : block(before, path, symbol);
		if (overlaps(diff.new, range) || overlaps(diff.old, old)) {
			problems.push(
				`${model}: ${symbol ? `${symbol} in ${path}` : path} changed but formal/${model}/ did not. ` +
					`Update the model (and its "last checked" commit), or add the commit trailer "Model-Unaffected: ${model}".`,
			);
		}
	}
}

for (const p of problems) console.log(`DRIFT  ${p}`);
console.log(`${entries} covers entries checked against ${base}, ${problems.length} problems`);
process.exit(problems.length ? 1 : 0);
