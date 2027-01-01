# Evaluate the generated public options without probing the evaluation host.
self: pkgs:
let
  lib = pkgs.lib;
  evaluate = extra: (self.inputs.nixpkgs.lib.nixosSystem {
    system = pkgs.stdenv.hostPlatform.system;
    modules = [ self.nixosModules.default ({ ... }: {
      nixpkgs.pkgs = pkgs;
      boot.loader.grub.enable = false;
      fileSystems."/" = { device = "/dev/vda"; fsType = "ext4"; };
      system.stateVersion = "26.05";
      users.users.alice.isNormalUser = true;
      services.sinex = {
        enable = true;
        package = pkgs.hello;
        nats.daemonPasswordFile = "/run/fixture-daemon";
        session = { user = "alice"; passwordFile = "/run/fixture-session"; };
      };
    }) extra ];
  }).config;
  config = evaluate {
    services.sinex = {
      kindPrefixes = { polylogue = "polylogue"; acme = "acme-producer"; };
      session.stateDir = "/realm/state/sinex-session/alice";
      session.watch = [ "/watch/session" ];
      discovery.inputs.asciinema = [ "/exports/casts" ];
      stagingRoots = [ "/staging/allowed" ];
      exclude."desktop.clipboard".reason = "Synthetic operator exclusion";
      discovery = {
        inputRoots.projects = [ "/subjects/project" ];
        inputs.spotify = [ "/exports/current" ];
        environment.ZSH_HISTFILE = "/host-declared/history";
      };
    };
  };
  withoutCasts = evaluate {
    services.sinex.exclude."terminal.asciinema".reason = "No terminal recordings";
  };
  hasTerminal = c: builtins.any (package: package.name == "sinex-terminal") c.users.users.alice.packages;
  plan = builtins.fromJSON config.environment.etc."sinex/sources.json".text;
  sessionPlan = builtins.fromJSON config.environment.etc."sinex/session-sources.json".text;
  systemPlan = builtins.fromJSON config.environment.etc."sinex/system-sources.json".text;
  finiteJournal = evaluate {
    services.sinex.sources."machine.journald".options = {
      directory = "/archives/journal";
      since = "2026-01-01 00:00:00 UTC";
      until = "2026-01-02 00:00:00 UTC";
      follow = false;
    };
  };
  finiteJournalPlan = builtins.fromJSON finiteJournal.environment.etc."sinex/system-sources.json".text;

  capture = evaluate {
    services.sinex.captureNode = {
      enable = true;
      package = pkgs.hello;
      nats = "fixture:4222";
      passwordFile = "/run/fixture-capture";
      store = "/capture/store";
      watch = [ "/watch/capture" ];
    };
  };
  capturePlan = builtins.fromJSON capture.environment.etc."sinex/capture-sources.json".text;
  fails = extra: !(builtins.tryEval (evaluate extra).system.build.toplevel.drvPath).success;
  zoneScripts = extra: [ (evaluate extra).systemd.services.sinexd.script ];
  producerGrants = extra: builtins.fromJSON (evaluate extra).environment.etc."sinex/producer-grants.json".text;
  configuredSessionGrant = (producerGrants {
    services.sinex = {
      host = "fixture";
      session.producer = "session-fixture";
      nats.producers.session-fixture = {
        passwordFile = "/run/fixture-session";
        writeFamily = "sinex";
        attestedHost = "fixture";
        writeSourcePrefixes = [ "machine.file-watch" ];
        writeKindPrefixes = [ "file.changed" ];
        writeClasses = [ "guarded" ];
      };
    };
  }).session-fixture;
  defaultSessionGrant = (producerGrants {
    services.sinex.session.producer = "session-fixture";
  }).session-fixture;
  backup = evaluate {
    services.sinex.backup = {
      repository = "/repos/main";
      keysRepository = "/repos/keys";
      passwordFile = "/run/fixture-restic-pass";
      startAt = [ ];
    };
  };
  backupService = backup.systemd.services.sinex-backup;
  tests = [
    # The daemon user runs the copy and both snapshots; the password is a credential.
    (backupService.serviceConfig.User == "sinex")
    (backupService.serviceConfig.LoadCredential == [ "restic-password:/run/fixture-restic-pass" ])
    (backupService.startAt == [ ])
    (backupService.unitConfig.RequiresMountsFor == [ "/repos/main" "/repos/keys" ])
    (backup.systemd.services.sinex-backup-init.wantedBy == [ ] && backup.systemd.services.sinex-backup-init.startAt == [ ])
    (backup.systemd.services.sinex-backup-restore-check.serviceConfig.User == "sinex")
    (!(config.systemd.services ? sinex-backup))
    (fails { services.sinex.backup.repository = "/repos/only-main"; })
    (fails { services.sinex.backup = { repository = "/repos/same"; keysRepository = "/repos/same"; passwordFile = "/run/p"; }; })
    (fails { services.sinex.backup = { repository = "/repos/main"; keysRepository = "/repos/keys"; }; })
    (builtins.tryEval (evaluate { }).system.build.toplevel.drvPath).success
    (defaultSessionGrant.write == null)
    (defaultSessionGrant.kind_prefixes == [ ] && defaultSessionGrant.classes == [ ])
    (configuredSessionGrant.write.family == "sinex")
    (configuredSessionGrant.write.host == "fixture")
    (configuredSessionGrant.write.source_prefixes == [ "machine.file-watch" ])
    (configuredSessionGrant.write.kind_prefixes == [ "file.changed" ])
    (configuredSessionGrant.write.classes == [ "guarded" ])
    (configuredSessionGrant.write.canonical_prefixes == [ ])
    (configuredSessionGrant.kind_prefixes == [ ] && configuredSessionGrant.classes == [ ])
    (lib.all (lib.hasInfix "--zone Europe/Warsaw") (zoneScripts {
      time.timeZone = "Europe/Warsaw";
    }))
    (lib.all (lib.hasInfix "--zone America/New_York") (zoneScripts {
      time.timeZone = "Europe/Warsaw";
      services.sinex.zone = "America/New_York";
    }))
    (lib.all (script: !(lib.hasInfix "--zone " script)) (zoneScripts { }))
    (plan.staging_roots == [ "/staging/allowed" ])
    (builtins.attrNames sessionPlan == [ "discovery" "exclude" "sources" ])
    (sessionPlan.sources == plan.sources && sessionPlan.exclude == plan.exclude)
    (systemPlan.sources == plan.sources && systemPlan.exclude == plan.exclude)
    (systemPlan.sources."machine.journald".options == { since = "-1d"; follow = true; })
    (finiteJournalPlan.sources."machine.journald".options == {
      directory = "/archives/journal";
      since = "2026-01-01 00:00:00 UTC";
      until = "2026-01-02 00:00:00 UTC";
      follow = false;
    })
    (lib.hasInfix "--sources /etc/sinex/system-sources.json" config.systemd.services.sinex-capture-journald.script)
    (builtins.elem config.environment.etc."sinex/system-sources.json".source
      config.systemd.services.sinex-capture-journald.restartTriggers)
    (sessionPlan.discovery.watch == [ "/watch/session" ])
    (sessionPlan.discovery.spool == "/realm/state/sinex-session/alice/spool")
    # Only the daemon imports recordings made by the local terminal wrapper.
    (sessionPlan.discovery.inputs == { spotify = [ "/exports/current" ]; asciinema = [ "/exports/casts" ]; })
    (systemPlan.discovery.inputs == config.services.sinex.discovery.inputs)
    (plan.discovery.inputs == {
      spotify = [ "/exports/current" ];
      asciinema = [ "/exports/casts" "/var/lib/sinex-terminal-alice" ];
    })
    (lib.hasInfix "--sources /etc/sinex/session-sources.json" config.systemd.user.services.sinex-session.script)
    (builtins.elem config.environment.etc."sinex/session-sources.json".source
      config.systemd.user.services.sinex-session.restartTriggers)
    (lib.hasInfix "--sources /etc/sinex/sources.json" config.systemd.services.sinexd.script)
    (builtins.elem config.environment.etc."sinex/sources.json".source
      config.systemd.services.sinexd.restartTriggers
    )
    (builtins.attrNames capturePlan == [ "discovery" "exclude" "sources" ])
    (capturePlan.discovery.watch == [ "/watch/capture" ])
    (capturePlan.discovery.spool == "/var/lib/sinex-capture/spool")
    (lib.hasInfix "--sources /etc/sinex/capture-sources.json" capture.systemd.services.sinex-capture.script)
    (builtins.elem capture.environment.etc."sinex/capture-sources.json".source
      capture.systemd.services.sinex-capture.restartTriggers)
    (plan.exclude."desktop.clipboard".reason == "Synthetic operator exclusion")
    (plan.exclude."terminal.atuin-history" == null)
    (hasTerminal config)
    (!(hasTerminal withoutCasts))
    (builtins.elem "d /var/lib/sinex-terminal-alice 0700 alice root -" config.systemd.tmpfiles.rules)
    (builtins.elem "a /var/lib/sinex-terminal-alice - - - - u::rwx,u:sinex:r-x,g::---,m::r-x,o::---,d:u::rwx,d:u:sinex:r-x,d:g::---,d:m::r-x,d:o::---" config.systemd.tmpfiles.rules)
    (lib.hasInfix "--recording-root /var/lib/sinex-terminal-alice" config.systemd.user.services.sinex-session.script)
    (!(lib.hasInfix "--recording-root" withoutCasts.systemd.user.services.sinex-session.script))
    (!(builtins.any (lib.hasInfix "/var/lib/sinex-terminal-alice") withoutCasts.systemd.tmpfiles.rules))
    (plan.discovery.home == "/home/alice")
    ((evaluate { }).services.sinex.session.stateDir == "/home/alice/.local/state/sinex-session")
    (!(builtins.hasAttr "/home/alice/.local/state/sinex-session" ((evaluate { }).systemd.tmpfiles.settings.sinex-session or { })))
    (lib.hasInfix "mkdir -p -- /home/alice/.local/state/sinex-session" (evaluate { }).systemd.user.services.sinex-session.preStart)
    (plan.discovery.environment.ZSH_HISTFILE == "/host-declared/history")
    (config.systemd.user.services.sinex-session.serviceConfig.UMask == "0077")
    (config.systemd.user.services.sinex-session.environment.SINEX_CAPTURE_STATE == "/realm/state/sinex-session/alice")
    (lib.hasInfix "--state /realm/state/sinex-session/alice" config.systemd.user.services.sinex-session.script)
    (config.systemd.tmpfiles.settings.sinex-session."/realm/state/sinex-session/alice".d.mode == "0700")
    (fails { services.sinex.exclude."desktop.clipboard".reason = " \t\n"; })
    (fails { services.sinex.exclude."no.such.source".reason = "fixture"; })
    (fails { services.sinex.sources."terminal.atuin-history".enable = true; })
    (fails { services.sinex.sources."terminal.zsh-history".paths = [ "/host-declared/history" ]; })
    (fails { services.sinex.sources."terminal.zsh-history".format = "zsh"; })
    (fails { services.sinex.session.clipboard = true; })
    (fails { services.sinex.session.enable = true; })
    (fails { services.sinex.journald.enable = true; })
    (fails { services.sinex.producerGroup = "sinex-agents"; })
    (fails { services.sinex.captureNode = {
      enable = true;
      group = "sinex";
      store = "/capture";
      nats = "fixture:4222";
      passwordFile = "/run/fixture-capture";
    }; })
    (fails { services.sinex.captureNode.journald = true; })
    (!(evaluate { services.sinex.exclude."machine.journald".reason = "fixture"; }).systemd.services ? sinex-capture-journald)
    # Startup never upgrades; the upgrade is its own unit that nothing starts.
    (lib.hasInfix "sinexd admin schema " config.systemd.services.sinexd.preStart)
    (!(lib.hasInfix "admin upgrade" config.systemd.services.sinexd.preStart))
    (lib.hasInfix "sinexd admin upgrade " config.systemd.services.sinex-schema-upgrade.script)
    (lib.all (script: lib.hasInfix "--kind-prefix ${lib.escapeShellArg "polylogue=polylogue"}" script
      && lib.hasInfix "--kind-prefix ${lib.escapeShellArg "acme=acme-producer"}" script) [
      config.systemd.services.sinexd.preStart
      config.systemd.services.sinex-schema-upgrade.script
    ])
    (!(lib.hasInfix "--kind-prefix" (evaluate {}).systemd.services.sinexd.preStart))
    (fails { services.sinex.kindPrefixes."multi.part" = "example"; })
    (config.systemd.services.sinex-schema-upgrade.wantedBy == [ ])
  ];
in
assert lib.all (result: result) (lib.imap1 (index: result: lib.assertMsg result "Sinex module check ${toString index} failed") tests);
pkgs.runCommand "sinex-module-tests" { } ''
  mkdir "$out"
''
