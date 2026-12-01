#!/usr/bin/env bash
# Runs every check listed in formal/*/checks with everystate (a TLA+ model checker).
# Each line of a checks file is "<expected exit status> <everystate arguments>", run in that
# model's directory. A mutation is listed with the exit status that shows it is caught (12 for
# an invariant, 13 for liveness, 11 for deadlock, 20 for a trace that does not conform).
#   bash formal/verify.sh            # every model
#   bash formal/verify.sh signals    # one model
set -euo pipefail

EVERYSTATE_VERSION="${EVERYSTATE_VERSION:-0.4.6}"
root="$(cd "$(dirname "$0")" && pwd)"
failed=0
ran=0

if [ "$#" -gt 0 ]; then
	dirs=("$@")
else
	dirs=()
	for checks in "$root"/*/checks; do
		dirs+=("$(basename "$(dirname "$checks")")")
	done
fi

for dir in "${dirs[@]}"; do
	checks="$root/$dir/checks"
	[ -f "$checks" ] || { echo "no checks file: $checks" >&2; exit 1; }
	while read -r expected args; do
		case "$expected" in "" | "#"*) continue ;; esac
		ran=$((ran + 1))
		log="$(mktemp)"
		# shellcheck disable=SC2086
		set +e
		(cd "$root/$dir" && npx -y "everystate@$EVERYSTATE_VERSION" $args) >"$log" 2>&1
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
