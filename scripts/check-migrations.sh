#!/usr/bin/env bash
# Migrations are append-only: a database that ran a migration never runs it again, so a change to
# an existing file reaches fresh databases only. Fails when a change since the base edits, renames
# or deletes a migration the base has, unless a commit since the base carries the trailer
# `Migrations-Rewritten: <why>` (for a deliberate rewrite, e.g. restoring a released file).
#
# With --release the base is the previous release tag and no trailer excuses a change: a release
# never ships an edited migration of an earlier release. Migrations added since that release may
# still change before they are released.
#
#   bash scripts/check-migrations.sh [base]                # base defaults to origin/main
#   bash scripts/check-migrations.sh --release <tag>
set -euo pipefail

release=false
if [ "${1:-}" = "--release" ]; then
	release=true
	shift
fi
base="${1:-origin/main}"
cd "$(git rev-parse --show-toplevel)"

changed=$(git diff --name-status --diff-filter=MDRT "$base...HEAD" -- 'migrations/*.sql')
if [ -z "$changed" ]; then
	echo "Migrations are append-only: no existing migration changed since $base."
	exit 0
fi

if [ "$release" = false ] && git log --format=%B "$base..HEAD" | grep -q '^Migrations-Rewritten: '; then
	echo "Existing migrations changed, and a commit says why (Migrations-Rewritten):"
	echo "$changed"
	exit 0
fi

echo "Error: migrations are append-only, but these existing ones changed since $base:"
echo "$changed"
echo "A database that ran a migration never runs it again. Add a new migrations/<next number>_<name>.sql instead."
exit 1
