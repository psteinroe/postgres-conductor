#!/usr/bin/env bash
# Runs every check listed in formal/*/checks with everystate (a TLA+ model checker).
# Each line of a checks file is "<expected exit status> <everystate arguments>", run in that
# model's directory. A mutation is listed with the exit status that shows it is caught (12 for
# an invariant, 13 for liveness, 11 for deadlock, 20 for a trace that does not conform).
#   bash formal/verify.sh            # every model
#   bash formal/verify.sh signals    # one model
#   bash formal/verify.sh --shard 1/2 claims        # every second check of a model (CI)
#   bash formal/verify.sh --except claims,signals   # every model but these (CI)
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
seen=0
shard=1
shards=1
except=","
while [ "$#" -gt 0 ]; do
	case "$1" in
		--shard) shard="${2%/*}" shards="${2#*/}"; shift 2 ;;
		--except) except=",$2,"; shift 2 ;;
		*) break ;;
	esac
done

node "$root/drift.mjs" --self-test

if [ "$#" -gt 0 ]; then
	dirs=("$@")
else
	dirs=()
	for checks in "$root"/*/checks; do
		dir="$(basename "$(dirname "$checks")")"
		case "$except" in *",$dir,"*) continue ;; esac
		dirs+=("$dir")
	done
fi

for dir in "${dirs[@]}"; do
	checks="$root/$dir/checks"
	[ -f "$checks" ] || { echo "no checks file: $checks" >&2; exit 1; }
	while read -r expected args; do
		case "$expected" in "" | "#"*) continue ;; esac
		seen=$((seen + 1))
		[ $((seen % shards)) = $((shard % shards)) ] || continue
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
	done <"$checks"
done

echo "$ran checks, $failed failed"
[ "$failed" = 0 ]
