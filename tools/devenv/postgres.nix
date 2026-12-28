# The Postgres that the integration tests of every checkout on this machine share. postgres.sh starts
# it, one instance per Postgres version and per version of this file and devenv.lock.
{
  pkgs,
  lib,
  config,
  ...
}:

let
  cfg = config.pgconductor;
in
{
  options.pgconductor = {
    postgresVersion = lib.mkOption { type = lib.types.str; };
    idleStopSeconds = lib.mkOption {
      type = lib.types.int;
      default = 900;
    };
  };

  config = {
    services.postgres = {
      enable = true;
      package = pkgs."postgresql_${cfg.postgresVersion}";
      listen_addresses = "127.0.0.1";
      # devenv takes the next free port when this one is in use
      port = 54415;
      initdbArgs = [
        "--locale=C.UTF-8"
        "--encoding=UTF8"
        "--username=postgres"
      ];
      createDatabase = false;
      settings = {
        wal_level = "logical";
        max_connections = 500;
        # Test data only
        fsync = false;
        synchronous_commit = false;
        full_page_writes = false;
      };
    };

    # devenv's readiness probe connects with these
    env.PGUSER = "postgres";
    env.PGDATABASE = "postgres";

    # A client, or a touch of last-used (postgres.sh, right before the tests connect), counts as use
    processes.idle-stop = {
      after = [ "devenv:processes:postgres@ready" ];
      exec = ''
        root="${config.devenv.root}"
        in_use() {
          clients="$(psql -h 127.0.0.1 -p ${toString config.processes.postgres.ports.main.value} -Atc \
            "select count(*) from pg_stat_activity where backend_type = 'client backend' and pid <> pg_backend_pid()" || echo 1)"
          [ "$clients" -gt 0 ] || [ -n "$(find "$root/last-used" -mmin -1 2>/dev/null)" ]
        }
        idle=0
        while sleep 30; do
          if in_use; then idle=0; else idle=$((idle + 30)); fi
          [ "$idle" -ge ${toString cfg.idleStopSeconds} ] || continue
          # The process manager holds postgres.sh's lock until it is gone, so a run that starts now
          # waits for the stop and then starts a new server
          ln -s "pid:$PPID" "$root.lock" 2>/dev/null || continue
          if in_use; then
            rm "$root.lock"
            idle=0
            continue
          fi
          echo "No client for $idle seconds, stopping"
          kill -TERM "$PPID"
          exit 0
        done
      '';
    };
  };
}
