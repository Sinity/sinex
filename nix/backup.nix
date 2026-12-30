# The service prepares one backup, then archives its two parts with restic:
# `main` into one repository and `keys` into another. sinexd takes the hold,
# the snapshot and producer state; `sinexctl backup prepare` copies the dumps
# and segments in this unit, so the copy runs at this unit's priority and
# stops with it. Everything runs as the daemon user, which owns the staged
# parts and both repositories, so no privileged process reads daemon paths.
{ cfg, pkgs }:
let
  inherit (pkgs.lib) escapeShellArg;
  root = cfg.backup.artifactDir;
  realms = cfg.discovery.inputRoots.realm or [ ];
  scratch = "${cfg.stateDir}/backup-restore-check";
  client = "${cfg.package}/bin/sinexctl --endpoint ${escapeShellArg "unix:${cfg.api.socket}"} --token-file ${escapeShellArg "${cfg.stateDir}/tokens/operator.token"} --json";
  restic = cfg.backup.resticPackage;

  serviceConfig = {
    Type = "oneshot";
    User = cfg.user;
    Group = cfg.group;
    UMask = "0077";
    # The repository password reaches the unit as a credential, never as an
    # argument or a file the daemon user could read outside this unit.
    LoadCredential = [ "restic-password:${cfg.backup.passwordFile}" ];
  };

  # `restic PART ARGS...` runs restic against that part's repository. The
  # repositories are local, so restic reads their metadata directly rather
  # than through a cache that could answer for them.
  resticFunction = ''
    restic() {
      local part=$1 repository
      shift
      case $part in
        main) repository=${escapeShellArg cfg.backup.repository} ;;
        keys) repository=${escapeShellArg cfg.backup.keysRepository} ;;
      esac
      RESTIC_PASSWORD_FILE="$CREDENTIALS_DIRECTORY/restic-password" \
        command restic --repo="$repository" --no-cache --quiet "$@"
    }
  '';

  # Opens both repositories and refuses an alias: one repository named twice,
  # through a link or a bind mount, would put key bytes in the main one. A
  # run that died, or whose lock removal a power loss undid, leaves a lock
  # that blocks `check`'s exclusive lock; `unlock` removes only locks whose
  # process on this host is gone or that are over 30 minutes old.
  open = ''
    ${resticFunction}
    restic main unlock
    restic keys unlock
    mainId=$(restic main cat config --json | jq -er '.id | strings | select(length > 0)')
    keysId=$(restic keys cat config --json | jq -er '.id | strings | select(length > 0)')
    test "$mainId" != "$keysId"
  '';
in {
  service = {
    description = "Sinex backup: one held boundary archived as a restic snapshot pair";
    after = [ "sinexd.service" ];
    requires = [ "sinexd.service" ];
    unitConfig.RequiresMountsFor = [ cfg.backup.repository cfg.backup.keysRepository ];
    startAt = cfg.backup.startAt;
    # pg_dump runs here, beside the copy.
    path = [ pkgs.coreutils pkgs.jq pkgs.util-linux restic cfg.database.package ];
    inherit serviceConfig;
    script = ''
      set -euo pipefail
      # Both repositories must answer before a hold is taken.
      ${open}
      run=${escapeShellArg root}/$(uuidgen)
      ln -sfn -- "$(basename -- "$run")" ${escapeShellArg "${root}/latest-attempt.tmp"}
      mv -Tf -- ${escapeShellArg "${root}/latest-attempt.tmp"} ${escapeShellArg "${root}/latest-attempt"}
      prepared=$(${client} backup prepare --to "$run")
      test -s "$run/manifest.json"
      printf '%s\n' "$prepared" > "$run/prepare.json"
      hold=$(jq -er '.artifact.boundary.id' "$run/prepare.json")
      [[ "$hold" =~ ^[0-9a-f-]{36}$ ]]
      test "$hold" = "$(jq -er '.boundary.id' "$run/manifest.json")"
      # A producer that could not be copied leaves the artifact and hold in
      # place; the backup is not complete even if both snapshots succeed.
      jq -e '.artifact.producers_complete == true' "$run/prepare.json" >/dev/null

      archive() {
        local part=$1 id
        # Run from the run directory, so the snapshot holds the part as
        # `PART/...`, the paths the manifest names. restic exits non-zero
        # when it could not read a file, and then writes no complete snapshot.
        (cd "$run" && restic "$part" backup --json --tag="hold:$hold" "$part") \
          | jq -c 'select(.message_type == "summary")' > "$run/$part.snapshot.json"
        id=$(jq -er '.snapshot_id | strings | select(length > 0)' "$run/$part.snapshot.json")
        # Read back from the repository: exactly one snapshot of this part
        # carries the hold, and it is the one just created.
        restic "$part" snapshots --json --tag="hold:$hold" \
          | jq -e --arg id "$id" 'length == 1 and .[0].id == $id' >/dev/null
        # Every pack the snapshot uses is read back and checked against its
        # hashes, along with the repository's structure.
        restic "$part" check --read-data "$id" >&2
      }
      archive main
      archive keys

      jq -n --arg hold "$hold" \
        --slurpfile main "$run/main.snapshot.json" \
        --slurpfile keys "$run/keys.snapshot.json" \
        --slurpfile prepared "$run/prepare.json" \
        '{hold:$hold,
          main:{id:$main[0].snapshot_id,repository:${builtins.toJSON cfg.backup.repository}},
          keys:{id:$keys[0].snapshot_id,repository:${builtins.toJSON cfg.backup.keysRepository}},
          producers_complete:$prepared[0].artifact.producers_complete,
          required_producers:$prepared[0].artifact.required_producers,
          producer_snapshots:$prepared[0].artifact.producer_snapshots}' \
        > "$run/complete.json.tmp"
      sync -f "$run/complete.json.tmp"
      mv -- "$run/complete.json.tmp" "$run/complete.json"
      # A failed snapshot or verification leaves both artifact and hold in
      # place. Admission stayed online; only this verified pair is released.
      ${client} backup release "$hold" > "$run/release.json"
      ln -s -- "$(basename -- "$run")/complete.json" ${escapeShellArg "${root}/latest-complete.tmp"}
      mv -Tf -- ${escapeShellArg "${root}/latest-complete.tmp"} ${escapeShellArg "${root}/latest-complete.json"}
      # These copies belong solely to the completed run; the records stay.
      rm -rf -- "$run/main" "$run/keys"
    '';
  };

  # Creates both repositories once. Nothing starts it: creating a repository
  # is a deliberate act, so a missing mount or a wrong path fails the backup
  # instead of starting an empty series somewhere else.
  init = {
    description = "Create the Sinex backup's two restic repositories";
    unitConfig.RequiresMountsFor = [ cfg.backup.repository cfg.backup.keysRepository ];
    path = [ restic ];
    inherit serviceConfig;
    script = ''
      set -euo pipefail
      ${resticFunction}
      create() {
        if test -e "$2/config"; then
          echo "$1: repository already exists at $2" >&2
          return
        fi
        restic "$1" init
      }
      create main ${escapeShellArg cfg.backup.repository}
      create keys ${escapeShellArg cfg.backup.keysRepository}
    '';
  };

  # Restores the newest snapshot pair (main and keys of one hold) into
  # scratch, and checks every file the backup's manifest names by length and
  # BLAKE3. Nothing starts it on a schedule; a person or agent runs it.
  restoreCheck = {
    description = "Restore the newest Sinex backup pair to scratch and verify it against its manifest";
    unitConfig.RequiresMountsFor = [ cfg.backup.repository cfg.backup.keysRepository ];
    path = [ pkgs.coreutils pkgs.gnugrep pkgs.diffutils pkgs.jq pkgs.b3sum restic cfg.database.package ];
    serviceConfig = serviceConfig // {
      PrivateTmp = true;
      RuntimeDirectory = "sinex-restore-check";
      RuntimeDirectoryMode = "0700";
    };
    script = ''
      set -euo pipefail
      check=${escapeShellArg scratch}/$(date -u +%Y%m%dT%H%M%SZ)
      # Never point a restore client at the running deployment, even on
      # failure to initialize or start the private cluster.
      export PGDATA="$check.work/data" PGHOST="$RUNTIME_DIRECTORY" PGUSER=postgres
      cleanup() {
        if test -f "$PGDATA/postmaster.pid"; then
          pg_ctl -w -m fast stop || return 1
        fi
        rm -rf -- "$check" "$check.work"
      }
      trap cleanup EXIT
      mkdir -p -- "$check" "$check.work"
      ${open}
      # The newest pair: the main snapshot of the newest hold that also has
      # exactly one keys snapshot. A run whose keys snapshot failed is not a
      # pair. Holds are UUIDv7, so the newest sorts last.
      restic main snapshots --json > "$check.work/main.json"
      restic keys snapshots --json > "$check.work/keys.json"
      pair=$(jq -ec --slurpfile keys "$check.work/keys.json" '
        def hold: [(.tags // [])[] | select(startswith("hold:")) | ltrimstr("hold:")] | if length == 1 then .[0] else null end;
        [ .[] | hold as $hold
          | [ $keys[0][] | select(hold == $hold) ] as $matching
          | select($hold != null and ($matching | length) == 1)
          | {hold: $hold, main: .id, keys: $matching[0].id} ]
        | max_by(.hold) // error("no main snapshot has a matching keys snapshot")' "$check.work/main.json")
      hold=$(jq -er .hold <<<"$pair")
      mainId=$(jq -er .main <<<"$pair")
      keysId=$(jq -er .keys <<<"$pair")
      # Each snapshot holds its part as `PART/...`, so both restore side by
      # side as the manifest names them.
      restic main restore "$mainId" --target="$check" --sparse >&2
      restic keys restore "$keysId" --target="$check" --sparse >&2
      cmp -- "$check/main/manifest.json" "$check/keys/manifest.json"
      test "$(jq -er .boundary.id "$check/main/manifest.json")" = "$hold"
      jq -r '.files[] | "\(.blake3)  \(.path)"' "$check/main/manifest.json" > "$check.work/expected.b3"
      if grep -v -E '^[0-9a-f]{64}  (main|keys)/' "$check.work/expected.b3"; then
        echo "manifest names a file outside the main and keys parts" >&2
        exit 1
      fi
      (cd "$check" && b3sum --check --quiet "$check.work/expected.b3")
      jq -r '.files[] | "\(.bytes) \(.path)"' "$check/main/manifest.json" | while read -r bytes path; do
        test "$(stat -c %s -- "$check/$path")" = "$bytes"
      done
      # The checksums above prove file recovery. Exercise the dump through
      # the actual database restore path before publishing a successful check.
      initdb --no-sync --encoding=UTF8 --locale=C --username=postgres --auth-host=reject --auth-local=trust
      cat >> "$PGDATA/postgresql.conf" <<EOF
      listen_addresses = ${"''"}
      unix_socket_directories = '$PGHOST'
      # This new cluster is discarded after verification. Vacuuming each
      # freshly loaded chunk competes with the rest of the restore for WAL.
      autovacuum = off
      # Bulk index creation logs full pages in the checksummed cluster.
      # Use the product's compression and allow room between checkpoints.
      wal_compression = lz4
      max_wal_size = 8GB
      # The single restore builds indexes serially over multi-GiB chunks.
      maintenance_work_mem = 512MB
      shared_preload_libraries = 'timescaledb'
      timescaledb.telemetry_level = 'off'
      timescaledb.enable_chunk_skipping = on
      EOF
      pg_ctl -w start
      owner=${escapeShellArg cfg.user}
      createuser -- "$owner"
      createdb -O "$owner" sinex
      database="postgresql:///sinex?host=$PGHOST&user=postgres"
      ${cfg.package}/bin/sinexd admin prepare-database --database "$database" --owner "$owner"
      # No unambiguous source root means no exclusions.
      inventory="$check.work/capture-files.jsonl"
      args=()
      ${if builtins.length realms == 1 then ''
        args=(--capture-inventory "$inventory" --capture-host ${escapeShellArg cfg.host} --realm-root ${escapeShellArg (builtins.head realms)})
      '' else ''
        : > "$inventory"
      ''}
      ${cfg.package}/bin/sinexd admin restore-database --database "$database" --from "$check" "''${args[@]}"
      position=$(psql -X -v ON_ERROR_STOP=1 -d sinex -Atc "SELECT value FROM core.counters WHERE name='commit_seq'")
      test "$position" = "$(jq -er .boundary.commit_position "$check/main/manifest.json")"
      producers=$(jq -er '.producer_snapshots | length' "$check/main/manifest.json")
      pg_ctl -w -m fast stop
      files=$(jq '.files | length' "$check/main/manifest.json")
      bytes=$(jq '[.files[].bytes] | add' "$check/main/manifest.json")
      digest=$(sha256sum < "$inventory" | cut -d' ' -f1)
      jq -n --arg inventory "$digest" --arg hold "$hold" --arg main "$mainId" --arg keys "$keysId" \
        --arg checked "$(date -u +%FT%TZ)" --argjson files "$files" --argjson bytes "$bytes" \
        --argjson position "$position" --argjson producers "$producers" \
        '{checked_at:$checked,hold:$hold,main:$main,keys:$keys,files:$files,bytes:$bytes,commit_position:$position,producer_count:$producers,inventory_sha256:$inventory,result:"ok"}' \
        > "$check.work/result.json"
      # The receipt is published last. A reader between renames sees
      # identical inventory bytes or a digest mismatch and keeps all files.
      install -m 0600 "$inventory" ${escapeShellArg "${root}/.capture-files.new"}
      mv -T ${escapeShellArg "${root}/.capture-files.new"} ${escapeShellArg "${root}/capture-files.jsonl"}
      install -m 0600 "$check.work/result.json" ${escapeShellArg "${root}/.restore-check.new"}
      mv -T ${escapeShellArg "${root}/.restore-check.new"} ${escapeShellArg "${root}/latest-restore-check.json"}
      cat "$check.work/result.json"
    '';
  };
}
