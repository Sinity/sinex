# The deployed stack on one host: PostgreSQL, NATS, sinexd, the journald
# capture and the session service, with a file change reaching the database
# through the session's NATS ingress, a source read from a private home
# directory, and an export staged through the running daemon.
self: {
  name = "sinex-stack";
  nodes.machine = { lib, pkgs, ... }: {
    imports = [ self.nixosModules.default ];
    virtualisation = { memorySize = 3072; cores = 2; diskSize = 4096; };
    time.timeZone = "Etc/UTC";
    environment.etc."sinex-test/nats-daemon".text = "daemon secret: with @ and /";
    environment.etc."sinex-test/nats-session".text = "session-secret";
    environment.systemPackages = [ pkgs.curl (import ./nats-probe.nix pkgs) ];
    users.users.alice = { isNormalUser = true; linger = true; };
    users.users.client = { isNormalUser = true; extraGroups = [ "sinex-agents" ]; };
    # Exercise the module's standalone account on the token host. The
    # topology VM runs the service itself against its own NATS grant.
    services.sinex.captureNode = {
      enable = true;
      nats = "127.0.0.1:4222";
      passwordFile = "/etc/sinex-test/nats-session";
      store = "/var/lib/sinex/store";
    };
    systemd.services.sinex-capture.wantedBy = lib.mkForce [ ];
    # A mode makes NixOS copy the file instead of linking it to /etc/static:
    # staging refuses a path that reaches its root through a symbolic link.
    environment.etc."sinex-test/library_export.csv".mode = "0644";
    environment.etc."sinex-test/library_export.csv".text = ''
      Book Id,Title,Author,ISBN,ISBN13,My Rating,Average Rating,Date Read,Date Added,Bookshelves,Exclusive Shelf
      185,T,A,,,4,4.1,2020/01/02,2019/12/01,"x, y",read
    '';
    systemd.tmpfiles.rules = [
      "d /home/alice/notes 0755 alice users -"
      # A shell history only its owner can read.
      # Copied from a store file, not an /etc symlink, so the copy is a
      # regular file. tmpfiles ignores a second line for the same path.
      "C /home/alice/.zsh_history 0600 alice users - ${pkgs.writeText "zsh_history" ''
        : 1700000000:0;echo hello
        : 1700000005:0;ls
      ''}"
    ];
    services.sinex = {
      enable = true;
      database.sharedBuffers = "128MB";
      nats.daemonPasswordFile = "/etc/sinex-test/nats-daemon";
      # The login-shell agent may stage this synthetic export, not its siblings.
      stagingRoots = [ "/etc/sinex-test/library_export.csv" ];
      nats.producers.session-machine = {
        passwordFile = "/etc/sinex-test/nats-session";
        writeFamily = "sinex";
        attestedHost = "machine";
        writeSourcePrefixes = [ "machine.file-watch" ];
        writeKindPrefixes = [ "file.changed" "capture.gap" ];
        writeClasses = [ "guarded" ];
      };
      # This headless fixture exercises only file-watch session capture.
      # Its login bus still makes these unrelated session sources available.
      exclude."desktop.notifications".reason = "The stack fixture tests file changes, not desktop notifications.";
      exclude."media.mpris".reason = "The stack fixture tests file changes, not media players.";
      exclude."session.integrations".reason = "The stack fixture tests file changes, not editor and terminal integrations.";
      readAnyFile = true;
      discovery.environment.ZSH_HISTFILE = "/home/alice/.zsh_history";
      session = {
        user = "alice";
        passwordFile = "/etc/sinex-test/nats-session";
        watch = [ "/home/alice/notes" ];
        wantedBy = [ "default.target" ];
      };
    };
  };
  testScript = builtins.readFile ./status-diagnostics.py + ''
    def count(where):
        return int(machine.succeed(
            f"sudo -u postgres psql -d sinex -tAc \"select count(*) from core.events where {where}\""
        ).strip())

    machine.wait_for_unit("sinex-nats.service")
    machine.wait_for_unit("sinex-db-setup.service")
    machine.wait_for_unit("sinexd.service")
    machine.wait_for_unit("sinex-capture-journald.service")
    machine.wait_for_unit("sinex-session.service", user="alice")
    owner_mode = machine.succeed("stat -c %U:%a /home/alice/.local/state/sinex-session").strip()
    assert owner_mode == "alice:700", owner_mode
    for parent in ["/home/alice/.local", "/home/alice/.local/state"]:
        owner = machine.succeed(f"stat -c %U {parent}").strip()
        assert owner == "alice", f"{parent} is owned by {owner}"

    with subtest("only the incoming frame directory is producer-writable"):
        store = "/var/lib/sinex/store"
        tokens = "/var/lib/sinex/tokens"
        for account in ["alice", "sinex-capture"]:
            as_user = f"runuser -u {account} --"
            machine.succeed(f"{as_user} mkdir {store}/incoming/producers/{account}")
            machine.succeed(f"{as_user} rmdir {store}/incoming/producers/{account}")
            for parent in [store, f"{store}/incoming"]:
                machine.fail(f"{as_user} touch {parent}/forbidden")
        machine.succeed("stat -c %G:%a /home/alice/.local/state/sinex-session/tmp | grep -qx sinex-producers:2700")
        for level in ["read", "agent", "operator"]:
            machine.fail(f"runuser -u sinex-capture -- test -r {tokens}/{level}.token")
        machine.wait_until_succeeds(f"test -f {store}/segments/current.hb", timeout=120)
        machine.fail(f"runuser -u sinex-capture -- test -r {store}/segments/current.hb")
        machine.fail("runuser -u sinex-capture -- test -w /run/sinex/sinexd.sock")
        machine.fail(f"runuser -u client -- test -w {store}/incoming/producers")

    with subtest("NATS passwords are only hashes in the server config and never in arguments"):
        machine.succeed("grep -q 'password: \"\\$2a\\$' /run/sinex-nats/nats.conf")
        for secret in ["/etc/sinex-test/nats-daemon", "/etc/sinex-test/nats-session"]:
            machine.fail(f"grep -qFf {secret} /run/sinex-nats/nats.conf")
            machine.fail(f"cat /proc/[0-9]*/cmdline | tr '\\0' ' ' | grep -qFf {secret}")

    with subtest("PostgreSQL is set up as the module says"):
        machine.succeed("sudo -u postgres psql -tAc 'show wal_compression' | grep -qx lz4")
        machine.succeed("sudo -u postgres psql -tAc 'show full_page_writes' | grep -qx on")
        for setting, expected in {
            "shared_buffers": "128MB", "effective_cache_size": "12GB",
            "work_mem": "64MB", "maintenance_work_mem": "512MB",
            "max_wal_size": "16GB", "checkpoint_timeout": "30min",
            "checkpoint_completion_target": "0.9", "jit": "off",
            "synchronous_commit": "on", "fsync": "on",
            "log_temp_files": "16MB", "max_connections": "64", "shared_preload_libraries": "timescaledb",
        }.items():
            shown = machine.succeed(f"sudo -u postgres psql -tAc 'show {setting}'").strip()
            assert shown == expected, f"{setting}: {shown!r} != {expected!r}"
        # PostgreSQL 18 made log_connections a list; off may show as empty.
        shown = machine.succeed("sudo -u postgres psql -tAc 'show log_connections'").strip()
        assert shown in ("", "off", "false", "no"), f"log_connections is {shown!r}"
        machine.succeed("sudo -u postgres psql -d sinex -tAc \"select 1 from pg_extension where extname='timescaledb'\" | grep -qx 1")

    with subtest("NATS refuses a producer outside its own subjects"):
        probe = "nats-probe 127.0.0.1:4222 session-machine /etc/sinex-test/nats-session"
        assert machine.succeed(f"{probe} _INBOX.session-machine.probe") == ""
        refused = machine.succeed(f"{probe} sinex.ingress.capture-other").strip()
        assert refused == "-ERR 'Permissions Violation for Publish to \"sinex.ingress.capture-other\"'", refused

    with subtest("journald capture delivers journal entries"):
        machine.succeed("echo sinex-journal-arrival | systemd-cat -t sinex-stack-test")
        machine.wait_until_succeeds(
            "test $(sudo -u postgres psql -d sinex -tAc \"select count(*) from core.events where event_type = 'journal.entry' and payload->>'message' = 'sinex-journal-arrival'\") -gt 0",
            timeout=180,
        )

    with subtest("a file change reaches the database through the ingress"):
        machine.succeed("su alice -c 'echo hello > /home/alice/notes/a.txt'")
        machine.wait_until_succeeds(
            "test $(sudo -u postgres psql -d sinex -tAc \"select count(*) from core.events where event_type = 'file.changed'\") -gt 0",
            timeout=180,
        )

    with subtest("the API answers with a token, and refuses without one"):
        import json
        call = (
            "curl -s -o /tmp/answer.json -w '%{http_code}' -H 'content-type: application/json'"
            " -d '{\"operation\":\"status\",\"arguments\":{},\"deadline\":null}'"
        )
        url = "http://127.0.0.1:7171/v1/status"
        code = machine.succeed(f"{call} -H \"Authorization: Bearer $(cat /var/lib/sinex/tokens/read.token)\" {url}")
        answer = json.loads(machine.succeed("cat /tmp/answer.json"))
        assert code == "200" and answer["outcome"] == "ok", (code, answer)
        code = machine.succeed(f"{call} {url}")
        answer = json.loads(machine.succeed("cat /tmp/answer.json"))
        assert code == "401", (code, answer)
        assert answer["outcome"] == "error" and answer["error"]["kind"] == "refused", answer
        assert answer["error"]["message"] == "no token: send `Authorization: Bearer <token>`", answer

    with subtest("an older schema stops sinexd without restarting it"):
        machine.succeed("systemctl stop sinexd.service")
        lower = "UPDATE sinex_schema.applied SET version = version - 1 WHERE version = (SELECT max(version) FROM sinex_schema.applied)"
        machine.succeed(f"sudo -u postgres psql -d sinex -v ON_ERROR_STOP=1 -c \"{lower}\"")
        machine.execute("systemctl start sinexd.service")
        machine.wait_until_succeeds("systemctl show -P ActiveState sinexd.service | grep -qx failed", timeout=120)
        assert machine.succeed("systemctl show -P ExecMainStatus sinexd.service").strip() == "78"
        # Longer than the 30 s restart delay: no restart was scheduled.
        machine.sleep(40)
        assert machine.succeed("systemctl show -P NRestarts sinexd.service").strip() == "0"
        assert machine.succeed("systemctl show -P ActiveState sinexd.service").strip() == "failed"
        raise_version = "UPDATE sinex_schema.applied SET version = version + 1 WHERE version = (SELECT max(version) FROM sinex_schema.applied)"
        machine.succeed(f"sudo -u postgres psql -d sinex -v ON_ERROR_STOP=1 -c \"{raise_version}\"")
        machine.succeed("systemctl reset-failed sinexd.service")
        machine.succeed("systemctl start sinexd.service")
        machine.wait_until_succeeds("systemctl is-active sinexd.service", timeout=120)

    with subtest("sinexd reads a file only the operator can read"):
        machine.succeed("test $(stat -c %a /home/alice) = 700")
        # The history existed before Sinex first saw it, so its two commands
        # wait for acceptance; sinexd must read the file to find where they end.
        waiting = (
            "select count(*) from raw.waiting_histories w join raw.bindings b using (binding)"
            " where b.input = '/home/alice/.zsh_history' and w.existing_bytes > 0 and w.follow_from is not null"
        )
        machine.wait_until_succeeds(
            f"test $(sudo -u postgres psql -d sinex -tAc \"{waiting}\") -eq 1",
            timeout=120,
        )
        # A command the operator runs afterwards is new activity and is read.
        owner_mode = machine.succeed("stat -c '%F %U %a' /home/alice/.zsh_history").strip()
        assert owner_mode == "regular file alice 600", owner_mode
        machine.succeed("echo ': 1700000010:0;pwd' >> /home/alice/.zsh_history")
        machine.wait_until_succeeds(
            "test $(sudo -u postgres psql -d sinex -tAc \"select count(*) from core.events where event_type = 'command.imported'\") -gt 0",
            timeout=120,
        )
        # The two waiting commands must stay unread, not merely arrive later.
        machine.sleep(5)
        assert count("event_type = 'command.imported'") == 1

    with subtest("the operator's login shell reaches the daemon"):
        try:
            capture_original_status(machine, "su - alice -c 'sinexctl status'")
        except Exception:
            show_status_failure(machine, "su - alice -c 'sinexctl status'", "su - alice -c 'sinexctl --deadline 60000 status'")
            raise

    with subtest("agent login and operator login exercise distinct grants"):
        machine.succeed("su - client -c 'sinexctl status'")
        machine.fail(f"runuser -u client -- test -r {tokens}/operator.token")
        refusal = machine.fail("su - client -c 'sinexctl backup list' 2>&1")
        assert "this token grants agent access; the request needs operator" in refusal, refusal
        machine.succeed(f"su - alice -c 'sinexctl --token-file {tokens}/operator.token backup list'")

    with subtest("the staging grant does not include neighboring fixture files"):
        refusal = machine.fail("su - alice -c 'sinexctl stage --parser goodreads --follow /etc/sinex-test/nats-session' 2>&1")
        assert "outside the places an agent may stage from" in refusal, refusal

    with subtest("an export staged through the running daemon is read without stopping it"):
        machine.succeed("su - alice -c 'sinexctl stage --parser goodreads --follow /etc/sinex-test/library_export.csv'")
        assert count("event_type = 'book.status'") == 2
        machine.succeed("systemctl is-active sinexd.service")

    with subtest("sinexd comes back after a crash"):
        machine.succeed("systemctl kill -s KILL sinexd.service")
        machine.wait_until_succeeds("systemctl is-active sinexd.service", timeout=120)

  '';
}
