#!/usr/bin/env bash
# Runs every check listed in formal/*/checks with everystate (a TLA+ model checker).
# Each line of a checks file is "<expected exit status> <everystate arguments>", run in that
# model's directory. A mutation is listed with the exit status that shows it is caught (12 for
# an invariant, 13 for liveness, 11 for deadlock, 20 for a trace that does not conform).
#   bash formal/verify.sh            # every model
#   bash formal/verify.sh signals    # one model
#   bash formal/verify.sh --shard 2/5   # one of 5 parts that together run every check (CI)
set -euo pipefail

# keep in step with the everystate entry of the pnpm catalog (pnpm-workspace.yaml)
EVERYSTATE_VERSION="${EVERYSTATE_VERSION:-0.4.6}"
root="$(cd "$(dirname "$0")" && pwd)"
# The version pinned in packages/pgconductor-js (pnpm install), else npx with EVERYSTATE_VERSION
installed="$root/../packages/pgconductor-js/node_modules/.bin/everystate"
if [ -x "$installed" ]; then
	everystate=("$installed")
else
	everystate=(npx -y "everystate@$EVERYSTATE_VERSION")
fi
failed=0
ran=0

node "$root/drift.mjs" --self-test

shard=1
shards=1
if [ "${1:-}" = "--shard" ]; then
	[[ "${2:-}" =~ ^([1-9][0-9]*)/([1-9][0-9]*)$ ]] && [ "${BASH_REMATCH[1]}" -le "${BASH_REMATCH[2]}" ] ||
		{ echo "--shard takes <part>/<parts>, e.g. 2/5" >&2; exit 1; }
	shard="${BASH_REMATCH[1]}"
	shards="${BASH_REMATCH[2]}"
	shift 2
fi

if [ "$#" -gt 0 ]; then
	dirs=("$@")
else
	dirs=()
	for checks in "$root"/*/checks; do
		dirs+=("$(basename "$(dirname "$checks")")")
	done
fi

for dir in "${dirs[@]}"; do
	[ -f "$root/$dir/checks" ] || { echo "no checks file: $root/$dir/checks" >&2; exit 1; }
done

# "<model> <expected> <arguments>" of every check, in order
list_checks() {
	for dir in "${dirs[@]}"; do
		sed -E "/^[[:space:]]*(#|$)/d; s|^|$dir |" "$root/$dir/checks"
	done
}

# The checks of this shard. Slowest first, each check goes to the shard with the least seconds so far.
# A check that formal/slow-checks does not list counts as 1 second: a wrong or missing number only
# unbalances the shards, since every check is in exactly one of them
plan="$(
	list_checks |
		awk 'NR == FNR { if ($0 !~ /^(#|$)/) { s = $1; sub(/^[0-9]+ +/, ""); seconds[$0] = s } next }
			{ print (($0 in seconds) ? seconds[$0] : 1), FNR, $0 }' "$root/slow-checks" - |
		sort -k1,1nr -k2,2n |
		awk -v shard="$shard" -v shards="$shards" '{
			to = 1
			for (i = 2; i <= shards; i++) if (load[i] + 0 < load[to] + 0) to = i
			load[to] += $1
			if (to == shard) print
		}' |
		sort -k2,2n | cut -d" " -f3-
)"

if [ -n "$plan" ]; then
	while read -r dir expected args; do
		ran=$((ran + 1))
		log="$(mktemp)"
		# shellcheck disable=SC2086
		set +e
		(cd "$root/$dir" && "${everystate[@]}" $args) >"$log" 2>&1
		status=$?
		set -e
		if [ "$status" = "$expected" ]; then
			echo "ok    $dir: everystate $args (exit $status)"
		else
			echo "FAIL  $dir: everystate $args (exit $status, expected $expected)"
			sed 's/^/      /' "$log"
			failed=$((failed + 1))
		fi
		rm -f "$log"
	done <<<"$plan"
fi

echo "$ran checks, $failed failed"
[ "$failed" = 0 ]
