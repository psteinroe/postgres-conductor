import { execFileSync, spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const SCRIPT = fileURLToPath(new URL("../../../../tools/devenv/postgres.sh", import.meta.url));

/**
 * The URL of the Postgres that every checkout on this machine shares (tools/devenv/postgres.sh),
 * started if necessary. Null without devenv, in CI or with `PGCONDUCTOR_SHARED_POSTGRES=0`: the tests
 * then start a container. `PGCONDUCTOR_POSTGRES` picks the version (15, 16 or 17).
 */
export function sharedPostgres(): string | null {
	if (process.env.DATABASE_URL || process.env.CI) return null;
	if (process.env.PGCONDUCTOR_SHARED_POSTGRES === "0") return null;
	if (spawnSync("devenv", ["version"], { stdio: "ignore" }).error) return null;
	const version = process.env.PGCONDUCTOR_POSTGRES || "15";
	return execFileSync(SCRIPT, [version], {
		encoding: "utf8",
		stdio: ["ignore", "pipe", "inherit"],
	}).trim();
}
