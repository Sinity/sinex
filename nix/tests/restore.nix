# The online restore drill, including a write after the hold and a partial archive pair.
self: {
  name = "sinex-restore";
  nodes.machine = { config, pkgs, lib, ... }:
    let
      probe = name: package: pkgs.writeShellScriptBin name ''
        echo ${name} >> /var/lib/sinex/backend-probes.log
        exec ${package}/bin/${name} "$@"
      '';
    in {
    imports = [ self.nixosModules.default ];
    virtualisation = { memorySize = 3072; cores = 2; diskSize = 4096; };
    time.timeZone = "Etc/UTC";
    environment.etc."sinex-test/nats-daemon".text = "daemon-secret";
    environment.etc."sinex-test/restic-pass".text = "restic-pass";
    environment.systemPackages = [ self.packages.${pkgs.stdenv.hostPlatform.system}.restic pkgs.jq pkgs.poppler-utils pkgs.tesseract ];
    users.users.client = { isNormalUser = true; extraGroups = [ "sinex-agents" ]; };
    systemd.services.sinexd.path = lib.mkBefore [
      (probe "pdftotext" pkgs.poppler-utils)
      (probe "tesseract" pkgs.tesseract)
    ];
    systemd.tmpfiles.rules = [
      # Like a host whose repository root is private: the daemon user may
      # pass through it but not list it.
      "d /backup 0711 root root -"
      "d /backup/sinex 0700 sinex sinex -"
      "d /backup/sinex-keys 0700 sinex sinex -"
      "f /var/lib/sinex/zsh_history 0644 sinex sinex - : 1700000000:0;ls -la\\n: 1700000060:2;cargo test\\n: 1700000200:0;git status\\n"
    ];
    services.sinex = {
      enable = true;
      database.sharedBuffers = "128MB";
      discovery.inputRoots.realm = [ "/synthetic" ];
      nats.daemonPasswordFile = "/etc/sinex-test/nats-daemon";
      # Only explicit synthetic stages enter this fixture. Acquiring unrelated
      # VM telemetry is not part of the independent restore oracle.
      exclude = lib.listToAttrs (map (source: {
        name = source.name;
        value.reason = "The restore fixture acquires only its explicit synthetic stages.";
      }) (lib.importJSON ../catalog.json).sources);
      backup = {
        repository = "/backup/sinex";
        keysRepository = "/backup/sinex-keys";
        passwordFile = "/etc/sinex-test/restic-pass";
        startAt = [ ];
      };
    };
    # Faults injected around the real restic: a failed keys snapshot, and a
    # main snapshot held open so the test can write while it runs.
    systemd.services.sinex-backup.serviceConfig.RuntimeDirectory = "sinex-backup";
    systemd.services.sinex-backup.path = lib.mkBefore [
      (pkgs.writeShellScriptBin "restic" ''
        if [[ " $* " == *" --repo=/backup/sinex-keys "*" backup "* ]] && test -e /run/fail-key-create; then
          echo "injected keys snapshot failure" >&2
          exit 1
        fi
        if [[ " $* " == *" --repo=/backup/sinex "*" backup "* ]] && test -e /run/hold-backup-copy; then
          touch "$RUNTIME_DIRECTORY/artifact-ready"
          while ! test -e /run/release-backup-copy; do sleep 0.05; done
        fi
        exec ${config.services.sinex.backup.resticPackage}/bin/restic "$@"
      '')
    ];
  };
  testScript = builtins.readFile ./status-diagnostics.py + ''
    import json
    ctl = "sinexctl --endpoint unix:/run/sinex/sinexd.sock --token-file /var/lib/sinex/tokens/operator.token --json"

    def wait_for_daemon():
        machine.wait_for_unit("sinexd.service")
        try:
            machine.wait_until_succeeds(f"{ctl} status", timeout=120)
        except Exception:
            show_status_failure(machine, f"{ctl} status", f"{ctl} --deadline 60000 status")
            raise

    def events():
        return machine.succeed(
            "sudo -u postgres psql -d sinex -tAc \"select count(*), md5(string_agg(id::text || payload::text, ',' order by id)) from core.events\""
        ).strip()

    def files(root):
        return machine.succeed(f"cd {root} && find . -type f | sort | xargs -r sha256sum").strip()

    wait_for_daemon()
    with subtest("agent-only login with no operator session configured"):
        machine.succeed("su - client -c 'sinexctl status'")
        for level in ["read", "operator"]:
            machine.fail(f"runuser -u client -- test -r /var/lib/sinex/tokens/{level}.token")

    with subtest("status uses the initialized derivation readers"):
        before_probes = machine.succeed("cat /var/lib/sinex/backend-probes.log")
        assert "pdftotext" in before_probes and "tesseract" in before_probes
        for _ in range(3):
            started = time.monotonic()
            try:
                machine.succeed(f"{ctl} status")
            except Exception:
                show_status_failure(machine, f"{ctl} status", f"{ctl} --deadline 60000 status")
                raise
            print(f"default status seconds={time.monotonic() - started:.6f}")
        after_probes = machine.succeed("cat /var/lib/sinex/backend-probes.log")
        assert after_probes == before_probes, "status initialized document or OCR readers again"
        for command in ["pdftotext -v", "tesseract --version", f"{ctl} --deadline 60000 status", f"{ctl} --deadline 60000 status discover"]:
            started = time.monotonic()
            machine.succeed(command)
            print(f"status component measurement: {command}: seconds={time.monotonic() - started:.6f}")
    machine.succeed(f"{ctl} stage /var/lib/sinex/zsh_history --parser zsh --follow")
    machine.succeed("systemctl start sinex-backup-init.service")
    machine.succeed("test -e /backup/sinex/config; test -e /backup/sinex-keys/config")
    before = events()
    assert not before.startswith("0|"), before
    attempt = "readlink -f /var/lib/sinex/backups/latest-attempt"

    with subtest("a failed keys snapshot keeps the backup and its hold without completing the pair"):
        machine.succeed("touch /run/fail-key-create")
        machine.fail("systemctl start sinex-backup.service")
        failed_run = machine.succeed(attempt).strip()
        failed_hold = machine.succeed(f"jq -r .boundary.id {failed_run}/manifest.json").strip()
        machine.succeed(f"test -s {failed_run}/main.snapshot.json; test ! -e {failed_run}/complete.json")
        open_hold = machine.succeed(f"sudo -u postgres psql -d sinex -tAc \"SELECT released_at IS NULL FROM core.backup_holds WHERE operation_id='{failed_hold}'\"").strip()
        assert open_hold == "t", open_hold
        machine.succeed("rm /run/fail-key-create")

    with subtest("admission advances while the backup is being archived"):
        machine.succeed("touch /run/hold-backup-copy")
        machine.succeed("systemctl start --no-block sinex-backup.service")
        machine.wait_until_succeeds("test -e /run/sinex-backup/artifact-ready")
        run = machine.succeed(attempt).strip()
        manifest = json.loads(machine.succeed(f"cat {run}/manifest.json"))
        assert manifest["producers_complete"] is True
        assert manifest["required_producers"] == ["@daemon"]
        # Independently read exactly the original protected prefix. A growing
        # live segment's later bytes are not part of this backup.
        prefix = next(f["bytes"] for f in manifest["files"] if f["path"] == "main/segments/current.hb")
        machine.succeed("mkdir -p /run/expected-store/segments")
        machine.succeed(f"head -c {prefix} /var/lib/sinex/store/segments/current.hb > /run/expected-store/segments/current.hb")
        before_files = files("/run/expected-store")
        assert events() == before, "the fixture admitted unrequested input before the controlled write after the hold"
        machine.succeed("printf ': 1700000300:0;after backup hold\\n' > /var/lib/sinex/after-hold")
        machine.succeed(f"{ctl} stage /var/lib/sinex/after-hold --parser zsh --follow")
        assert events() != before, "admission after the hold must remain available"
        machine.succeed("touch /run/release-backup-copy")
        # A oneshot is "activating" while it runs, which is-active also reports as not active.
        machine.wait_until_succeeds("systemctl show -p ActiveState --value sinex-backup.service | grep -qx -e inactive -e failed")
        machine.succeed("test \"$(systemctl show -p Result --value sinex-backup.service)\" = success")
        machine.succeed("rm /run/hold-backup-copy /run/release-backup-copy")
        pair = json.loads(machine.succeed("cat /var/lib/sinex/backups/latest-complete.json"))
        assert pair["hold"] == manifest["boundary"]["id"]
        assert pair["producers_complete"] == manifest["producers_complete"]
        assert pair["required_producers"] == manifest["required_producers"]
        assert pair["producer_snapshots"] == manifest["producer_snapshots"]
        assert pair["main"]["id"] and pair["keys"]["id"]
        released = machine.succeed(f"sudo -u postgres psql -d sinex -tAc \"SELECT released_at IS NOT NULL FROM core.backup_holds WHERE operation_id='{pair['hold']}'\"").strip()
        assert released == "t", released
        machine.succeed(f"test ! -d {run}/main; test ! -d {run}/keys")

    with subtest("the restore check restores the newest pair and verifies its manifest"):
        machine.succeed("systemctl start sinex-backup-restore-check.service")
        check = json.loads(machine.succeed("cat /var/lib/sinex/backups/latest-restore-check.json"))
        assert check["result"] == "ok" and check["hold"] == pair["hold"], check
        assert check["main"] == pair["main"]["id"] and check["keys"] == pair["keys"]["id"], check
        assert check["files"] == len(manifest["files"]), check
        inventory = "/var/lib/sinex/backups/capture-files.jsonl"
        assert check["inventory_sha256"] == machine.succeed(f"sha256sum {inventory}").split()[0]
        machine.succeed(f"test ! -s {inventory} && test $(stat -c %a {inventory}) = 600")
        assert check["commit_position"] == manifest["boundary"]["commit_position"], check
        assert check["producer_count"] == len(manifest["producer_snapshots"]), check
        machine.succeed("test -z \"$(ls -A /var/lib/sinex/backup-restore-check)\"")

    with subtest("lose the database, source files and content store"):
        machine.succeed("systemctl stop sinexd.service")
        machine.succeed("sudo -u postgres dropdb sinex")
        machine.succeed("rm -rf /var/lib/sinex/store/* /var/lib/sinex/backups/*")
        machine.succeed("rm /var/lib/sinex/zsh_history /var/lib/sinex/after-hold")

    with subtest("restore this main and keys snapshot pair alone"):
        restic = "RESTIC_PASSWORD_FILE=/etc/sinex-test/restic-pass restic --no-cache"
        machine.succeed(f"{restic} --repo=/backup/sinex restore {pair['main']['id']} --target=/restore")
        machine.succeed(f"{restic} --repo=/backup/sinex-keys restore {pair['keys']['id']} --target=/restore")
        main_manifest = json.loads(machine.succeed("cat /restore/main/manifest.json"))
        key_manifest = json.loads(machine.succeed("cat /restore/keys/manifest.json"))
        assert main_manifest == key_manifest == manifest
        machine.succeed("cp -a /restore/main/segments /var/lib/sinex/store/")
        machine.succeed("sudo -u postgres createdb -O sinex sinex")
        machine.succeed("systemctl restart sinex-db-setup.service")
        machine.succeed("chown postgres /restore /restore/main /restore/keys /restore/main/manifest.json /restore/keys/manifest.json /restore/main/sinex.dump /restore/keys/data-keys.dump")
        machine.succeed("chown -R postgres /restore/main/segments")
        machine.succeed("sudo -u postgres sinexd admin restore-database --database 'postgresql:///sinex?host=/run/postgresql' --from /restore")
        # Read before the daemon starts: the restored core stands exactly at
        # the commit position the backup recorded for its boundary.
        restored_position = int(machine.succeed("sudo -u postgres psql -d sinex -tAc \"SELECT value FROM core.counters WHERE name='commit_seq'\"").strip())
        assert restored_position == manifest["boundary"]["commit_position"], (restored_position, manifest["boundary"])
        # Compare the entire tree before the writer creates its local lock
        # and owner record, then verify its recovery kept the exact prefix.
        after_files = files("/var/lib/sinex/store")
        assert after_files == before_files, f"restored segment bytes differ: {before_files!r} vs {after_files!r}"
        machine.succeed("systemctl start sinexd.service")
        wait_for_daemon()

    after = events()
    assert after == before, f"restored events differ: {before} vs {after}"
    machine.succeed("cmp /run/expected-store/segments/current.hb /var/lib/sinex/store/segments/current.hb")

    with subtest("stopping the backup stops its snapshot and keeps the run and hold"):
        machine.succeed("rm -f /run/release-backup-copy; touch /run/hold-backup-copy")
        machine.succeed("systemctl start --no-block sinex-backup.service")
        machine.wait_until_succeeds("test -e /run/sinex-backup/artifact-ready")
        interrupted_run = machine.succeed(attempt).strip()
        machine.succeed("systemctl stop sinex-backup.service")
        machine.wait_until_succeeds("! pgrep -u sinex -f -- --repo=/backup/sinex")
        machine.succeed(f"test -s {interrupted_run}/manifest.json; test ! -e {interrupted_run}/complete.json")
  '';
}
