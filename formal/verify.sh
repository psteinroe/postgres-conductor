#!/usr/bin/env bash
# Runs every check listed in formal/*/checks with everystate (a TLA+ model checker).
# Each line of a checks file is "<expected exit status> <everystate arguments>", run in that
# model's directory. A mutation is listed with the exit status that shows it is caught (12 for
# an invariant, 13 for liveness, 11 for deadlock, 20 for a trace that does not conform).
#   bash formal/verify.sh                      # every model
#   bash formal/verify.sh signals              # one model
#   bash formal/verify.sh --changed [base]     # the models changed since base (origin/main)
#
# VERIFY_JOBS checks run at once, one per core by default. Checks with `-workers auto` share the
# cores instead of each taking all of them; everystate's result is the same with any number of
# workers. VERIFY_JOBS=1 runs one check at a time. Results are printed as checks finish.
set -euo pipefail

# keep in step with the everystate entry of the pnpm catalog (pnpm-workspace.yaml)
EVERYSTATE_VERSION="${EVERYSTATE_VERSION:-0.4.6}"
root="$(cd "$(dirname "$0")" && pwd)"
# The version pinned in packages/pgconductor-js (pnpm install), else npx with EVERYSTATE_VERSION
installed="$root/../packages/pgconductor-js/node_modules/.bin/everystate"
everystate() {
	if [ -x "$installed" ]; then
		"$installed" "$@"
	else
		npx -y "everystate@$EVERYSTATE_VERSION" "$@"
	fi
}

cores="$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 2)"
jobs="${VERIFY_JOBS:-$cores}"
case "$jobs" in
*[!0-9]* | 0*)
	echo "VERIFY_JOBS must be a positive number, not $jobs" >&2
	exit 1
	;;
esac

node "$root/drift.mjs" --self-test

# Prints the models changed since the merge base with $1, or "all" when a file every check depends
# on changed. Uncommitted and untracked files count. Fails when it cannot tell.
changed_models() {
	local base tracked untracked file model
	cd "$root/.." || return 1
	base="$(git merge-base "$1" HEAD)" || return 1
	# --no-renames: a file moved out of a model changes that model too
	tracked="$(git -c core.quotePath=false diff --name-only --no-renames "$base" --)" || return 1
	untracked="$(git -c core.quotePath=false ls-files --others --exclude-standard)" || return 1
	printf '%s\n' "$tracked" "$untracked" | while IFS= read -r file; do
		case "$file" in
		formal/README.md) ;;
		formal/*/*)
			model="${file#formal/}"
			model="${model%%/*}"
			# a deleted model has nothing left to check
			if [ -d "formal/$model" ]; then echo "$model"; fi
			;;
		# these scripts, what pins everystate, how CI runs this, and a name git had to quote
		formal/* | pnpm-workspace.yaml | pnpm-lock.yaml | packages/pgconductor-js/package.json) echo all ;;
		.github/workflows/pull_request.yml | \"*) echo all ;;
		esac
	done | sort -u
}

every_model=true
dirs=()
if [ "${1:-}" = "--changed" ]; then
	base="${2:-origin/main}"
	if ! models="$(changed_models "$base")"; then
		echo "cannot tell what changed since $base: checking every model"
	elif grep -qx all <<<"$models"; then
		echo "a file every model depends on changed since $base: checking every model"
	else
		every_model=false
		for dir in $models; do dirs+=("$dir"); done
		echo "models changed since $base:" ${models:-none}
	fi
elif [ "$#" -gt 0 ]; then
	every_model=false
	dirs=("$@")
fi
if [ "$every_model" = true ]; then
	for checks in "$root"/*/checks; do
		dirs+=("$(basename "$(dirname "$checks")")")
	done
fi

work="$(mktemp -d)"
trap 'rm -rf "${work:?}"' EXIT

# <n>.check holds one check: its model, expected status and arguments, one per line
ran=0
auto=()
single=()
for dir in ${dirs[@]+"${dirs[@]}"}; do
	checks="$root/$dir/checks"
	[ -f "$checks" ] || { echo "no checks file: $checks" >&2; exit 1; }
	while read -r expected args; do
		case "$expected" in "" | "#"*) continue ;; esac
		ran=$((ran + 1))
		printf '%s\n' "$dir" "$expected" "$args" >"$work/$ran.check"
		case "$args" in
		*"-workers auto"*) auto+=("$ran") ;;
		*) single+=("$ran") ;;
		esac
	done <"$checks"
done

if [ "$ran" = 0 ]; then
	echo "0 checks, 0 failed"
	exit 0
fi

# npx installs everystate once here, not in several checks at the same time
[ -x "$installed" ] || everystate --help >/dev/null

# The cores of each `-workers auto` check: all of them when it is the only one at a time
sharing=${#auto[@]}
[ "$sharing" -le "$jobs" ] || sharing=$jobs
[ "$sharing" -ge 1 ] || sharing=1
workers=$((cores / sharing))
[ "$workers" -ge 1 ] || workers=1

# Runs check <n>: writes what to print to <n>.out, then ok or failed to <n>.result, and prints <n>
run_check() {
	local n="$1" dir expected args status=0
	{ read -r dir; read -r expected; read -r args; } <"$work/$n.check"
	# shellcheck disable=SC2086
	(cd "$root/$dir" && everystate ${args/-workers auto/-workers $workers}) \
		>"$work/$n.log" 2>&1 </dev/null || status=$?
	if [ "$status" = "$expected" ]; then
		echo "ok    $dir: everystate $args (exit $status)" >"$work/$n.out"
		echo ok >"$work/$n.result"
	else
		echo "FAIL  $dir: everystate $args (exit $status, expected $expected)" >"$work/$n.out"
		sed 's/^/      /' "$work/$n.log" >>"$work/$n.out"
		echo failed >"$work/$n.result"
	fi
	echo "$n"
}
export -f everystate run_check
export EVERYSTATE_VERSION installed root work workers

# The `-workers auto` checks are the long ones, so they start first. Only this loop prints, one
# finished check at a time, so outputs do not mix.
# shellcheck disable=SC2016
printf '%s\n' ${auto[@]+"${auto[@]}"} ${single[@]+"${single[@]}"} |
	xargs -n 1 -P "$jobs" "$BASH" -c 'run_check "$1"' _ |
	while read -r n; do cat "$work/$n.out"; done || true

# Counted from the list of checks, so one that was killed before it reported fails too
failed=0
for ((n = 1; n <= ran; n++)); do
	case "$(cat "$work/$n.result" 2>/dev/null)" in
	ok) ;;
	failed) failed=$((failed + 1)) ;;
	*)
		echo "FAIL  $(tr '\n' ' ' <"$work/$n.check")(did not finish)"
		failed=$((failed + 1))
		;;
	esac
done

echo "$ran checks, $failed failed"
[ "$failed" = 0 ]
