#!/usr/bin/env bash
# Prints the URL of the Postgres that the integration tests of every checkout on this machine share,
# and starts it with devenv when it does not run. It stops after 15 minutes without a client.
#
#   postgres.sh [15|16|17]
#
# Each instance lives in $XDG_STATE_HOME/pgconductor/postgres/<version>-<hash of its definition>, so
# checkouts with another definition get a server of their own.
set -euo pipefail

version="${1:-15}"
source="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
base="${XDG_STATE_HOME:-$HOME/.local/state}/pgconductor/postgres"

sha256() {
	if command -v sha256sum >/dev/null; then sha256sum; else shasum -a 256; fi
}
dir="$base/$version-$(cat "$source/postgres.nix" "$source/devenv.lock" | sha256 | cut -c1-12)"

# The port of a running instance: the fourth line of postmaster.pid, whose first is the server's pid
port_of() {
	local pid port file="$1/.devenv/state/postgres/postmaster.pid"
	[ -f "$file" ] || return 1
	pid="$(sed -n 1p "$file")"
	port="$(sed -n 4p "$file")"
	[ -n "$port" ] && kill -0 "$pid" 2>/dev/null && (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null || return 1
	echo "$port"
}

# A symlink is created in one step together with its owner's pid; one whose owner is gone is stale
lock() {
	local owner
	until ln -s "pid:$$" "$1" 2>/dev/null; do
		owner="$(readlink "$1" 2>/dev/null || true)"
		if [ -n "$owner" ] && ! kill -0 "${owner#pid:}" 2>/dev/null; then
			rm -f "$1"
		else
			sleep 0.2
		fi
	done
}

# Agent harnesses stop everything a command left behind, by session or by systemd scope, and the
# server outlives the test run that started it
detached() {
	local run=()
	if command -v setsid >/dev/null; then run=(setsid --wait); fi
	if command -v systemd-run >/dev/null &&
		XDG_RUNTIME_DIR="/run/user/$(id -u)" systemd-run --user --scope --quiet --collect true 2>/dev/null; then
		run=(env "XDG_RUNTIME_DIR=/run/user/$(id -u)" systemd-run --user --scope --quiet --collect -- ${run[@]+"${run[@]}"})
	fi
	# devenv finds its process manager through XDG_RUNTIME_DIR, so every caller uses the same
	${run[@]+"${run[@]}"} env -u XDG_RUNTIME_DIR "$@"
}

# Instances of other definitions that nobody used for a week
prune() {
	local used old
	for used in "$base"/*/last-used; do
		old="${used%/last-used}"
		[ "$old" != "$dir" ] && [ -n "$(find "$used" -mtime +7 2>/dev/null)" ] || continue
		port_of "$old" >/dev/null || rm -rf "$old"
	done
}

mkdir -p "$dir"
lock "$dir.lock"
trap 'rm -f "$dir.lock"' EXIT
touch "$dir/last-used"
if ! port="$(port_of "$dir")"; then
	cp "$source/postgres.nix" "$source/devenv.lock" "$dir/"
	echo "{ imports = [ ./postgres.nix ]; pgconductor.postgresVersion = \"$version\"; }" >"$dir/devenv.nix"
	cd "$dir"
	if ! { detached devenv up --detach && env -u XDG_RUNTIME_DIR devenv processes wait --timeout 120; } </dev/null >start.log 2>&1 ||
		! port="$(port_of "$dir")"; then
		tail -n 40 start.log >&2
		echo "The shared Postgres did not start (log: $dir/start.log)" >&2
		exit 1
	fi
	prune
fi
echo "postgres://postgres:postgres@127.0.0.1:$port/postgres"
