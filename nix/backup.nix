# The service prepares one backup, then archives its two parts with Kopia:
# `main` into one repository and `keys` into another. sinexd takes the hold,
# the snapshot and producer state; `sinexctl backup prepare` copies the dumps
# and segments in this unit, so the copy runs at this unit's priority and
# stops with it. Everything runs as the daemon user, which owns the staged
# parts and both repositories, so no privileged process reads daemon paths.
{ cfg, pkgs }:
let
  inherit (pkgs.lib) escapeShellArg;
  root = cfg.backup.artifactDir;
  cache = "${cfg.stateDir}/backup-cache";
  scratch = "${cfg.stateDir}/backup-restore-check";
  client = "${cfg.package}/bin/sinexctl --endpoint ${escapeShellArg "unix:${cfg.api.socket}"} --token-file ${escapeShellArg "${cfg.stateDir}/tokens/operator.token"} --json";
  repositories = { main = cfg.backup.repository; keys = cfg.backup.keysRepository; };
  # A snapshot's source names the part, not the run directory it was read
  # from, so every run of a part is one series and its listing finds them all.
  source = part: "${root}/${part}";

  serviceConfig = unit: {
    Type = "oneshot";
    User = cfg.user;
    Group = cfg.group;
    UMask = "0077";
    # The repository password reaches the unit as a credential, never as an
    # argument or a file the daemon user could read outside this unit.
    LoadCredential = [ "kopia-password:${cfg.backup.passwordFile}" ];
    # Each run connects to both repositories afresh; the connection files
    # live only as long as the run.
    RuntimeDirectory = unit;
    RuntimeDirectoryMode = "0700";
  };

  # `kopia PART ARGS...` runs Kopia against that part's connection file in
  # this run's runtime directory. Only Kopia sees the password, and it is
  # never stored beside the connection.
  kopiaFunction = ''
    password=$(< "$CREDENTIALS_DIRECTORY/kopia-password")
    kopia() {
      local part=$1
      shift
      KOPIA_PASSWORD=$password KOPIA_CHECK_FOR_UPDATES=false KOPIA_PERSIST_CREDENTIALS_ON_CONNECT=false \
        command kopia --config-file="$RUNTIME_DIRECTORY/$part.config" --disable-file-logging --no-progress "$@"
    }
  '';

  # Connects both repositories, with Kopia's cache under $kopiaCache, and
  # refuses an alias.
  connect = ''
    ${kopiaFunction}
    connect() {
      kopia "$1" repository connect filesystem --path="$2" --cache-directory="$kopiaCache/$1" >&2
    }
    connect main ${escapeShellArg repositories.main}
    connect keys ${escapeShellArg repositories.keys}
    # An alias would put key bytes in the main repository.
    mainId=$(kopia main repository status --json | jq -er '.uniqueIDHex | strings | select(length > 0)')
    keysId=$(kopia keys repository status --json | jq -er '.uniqueIDHex | strings | select(length > 0)')
    test "$mainId" != "$keysId"
  '';
in {
  service = {
    description = "Sinex backup: one held boundary archived as a Kopia snapshot pair";
    after = [ "sinexd.service" ];
    requires = [ "sinexd.service" ];
    unitConfig.RequiresMountsFor = [ repositories.main repositories.keys ];
    startAt = cfg.backup.startAt;
    # pg_dump runs here, beside the copy.
    path = [ pkgs.coreutils pkgs.jq pkgs.util-linux pkgs.kopia cfg.database.package ];
    serviceConfig = serviceConfig "sinex-backup";
    script = ''
      set -euo pipefail
      # Both repositories must answer before a hold is taken.
      kopiaCache=${escapeShellArg cache}
      ${connect}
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
        kopia "$part" snapshot create "$run/$part" \
          --override-source=${escapeShellArg root}/"$part" \
          --pin=keep --tags="hold:$hold" --description="Sinex backup at hold $hold" \
          --json > "$run/$part.snapshot.json"
        jq -e '(.incompleteReason // "") == "" and .rootEntry.summ.numFailed == 0' "$run/$part.snapshot.json" >/dev/null
        id=$(jq -er '.id | strings | select(length > 0)' "$run/$part.snapshot.json")
        # Read back from the repository: exactly one snapshot of this part
        # carries the hold, and it is the one just created.
        kopia "$part" snapshot list ${escapeShellArg root}/"$part" --json \
          | jq -e --arg hold "$hold" --arg id "$id" \
              '[.[] | select(.tags["tag:hold"] == $hold)] | length == 1 and .[0].id == $id' >/dev/null
        # Every file's contents are read back and checked against their hashes.
        kopia "$part" snapshot verify --verify-files-percent=100 "$id" >&2
      }
      archive main
      archive keys

      jq -n --arg hold "$hold" \
        --slurpfile main "$run/main.snapshot.json" \
        --slurpfile keys "$run/keys.snapshot.json" \
        --slurpfile prepared "$run/prepare.json" \
        '{hold:$hold,
          main:{id:$main[0].id,source:$main[0].source,repository:${builtins.toJSON repositories.main}},
          keys:{id:$keys[0].id,source:$keys[0].source,repository:${builtins.toJSON repositories.keys}},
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
    description = "Create the Sinex backup's two Kopia repositories";
    unitConfig.RequiresMountsFor = [ repositories.main repositories.keys ];
    path = [ pkgs.coreutils pkgs.kopia ];
    serviceConfig = serviceConfig "sinex-backup-init";
    script = ''
      set -euo pipefail
      ${kopiaFunction}
      create() {
        if test -e "$2/kopia.repository.f"; then
          echo "$1: repository already exists at $2" >&2
          return
        fi
        kopia "$1" repository create filesystem --path="$2" --cache-directory=${escapeShellArg cache}/"$1" \
          --description="Sinex backup ($1)"
      }
      create main ${escapeShellArg repositories.main}
      create keys ${escapeShellArg repositories.keys}
    '';
  };

  # Restores the newest snapshot pair (main and keys of one hold) into scratch, and checks every file the backup's manifest names by length
  # and BLAKE3. Nothing starts it on a schedule; a person or agent runs it.
  restoreCheck = {
    description = "Restore the newest Sinex backup pair to scratch and verify it against its manifest";
    unitConfig.RequiresMountsFor = [ repositories.main repositories.keys ];
    path = [ pkgs.coreutils pkgs.gnugrep pkgs.diffutils pkgs.jq pkgs.b3sum pkgs.kopia ];
    serviceConfig = serviceConfig "sinex-backup-restore-check";
    script = ''
      set -euo pipefail
      check=${escapeShellArg scratch}/$(date -u +%Y%m%dT%H%M%SZ)
      trap 'rm -rf -- "$check"' EXIT
      mkdir -p -- "$check"
      # A cache of its own: contents cached by the backup runs would be read
      # instead of the repositories this check is meant to read.
      kopiaCache=$check/cache
      ${connect}
      # The newest pair: the newest main snapshot whose hold also has exactly
      # one keys snapshot. A run whose keys snapshot failed is not a pair.
      kopia main snapshot list ${escapeShellArg (source "main")} --json > "$check/main.json"
      kopia keys snapshot list ${escapeShellArg (source "keys")} --json > "$check/keys.json"
      pair=$(jq -ec --slurpfile keys "$check/keys.json" '
        [ .[] | .tags["tag:hold"] as $hold
          | [ $keys[0][] | select(.tags["tag:hold"] == $hold) ] as $matching
          | select($hold != null and ($matching | length) == 1)
          | {hold: $hold, main: .id, keys: $matching[0].id, startTime} ]
        | max_by(.startTime) // error("no main snapshot has a matching keys snapshot")' "$check/main.json")
      hold=$(jq -er .hold <<<"$pair")
      mainId=$(jq -er .main <<<"$pair")
      keysId=$(jq -er .keys <<<"$pair")
      kopia main snapshot restore "$mainId" "$check/main" --write-sparse-files >&2
      kopia keys snapshot restore "$keysId" "$check/keys" --write-sparse-files >&2
      cmp -- "$check/main/manifest.json" "$check/keys/manifest.json"
      test "$(jq -er .boundary.id "$check/main/manifest.json")" = "$hold"
      # The manifest names each file as main/... or keys/..., relative to
      # the prepared run; each part was snapshotted from its own directory.
      jq -r '.files[] | "\(.blake3)  \(.path)"' "$check/main/manifest.json" > "$check/expected.b3"
      if grep -v -E '^[0-9a-f]{64}  (main|keys)/' "$check/expected.b3"; then
        echo "manifest names a file outside the main and keys parts" >&2
        exit 1
      fi
      (cd "$check" && b3sum --check --quiet expected.b3)
      jq -r '.files[] | "\(.bytes) \(.path)"' "$check/main/manifest.json" | while read -r bytes path; do
        test "$(stat -c %s -- "$check/$path")" = "$bytes"
      done
      files=$(jq '.files | length' "$check/main/manifest.json")
      bytes=$(jq '[.files[].bytes] | add' "$check/main/manifest.json")
      jq -n --arg hold "$hold" --arg main "$mainId" --arg keys "$keysId" \
        --arg checked "$(date -u +%FT%TZ)" --argjson files "$files" --argjson bytes "$bytes" \
        '{checked_at:$checked,hold:$hold,main:$main,keys:$keys,files:$files,bytes:$bytes,result:"ok"}' \
        | tee ${escapeShellArg "${root}/latest-restore-check.json"}
    '';
  };
}
