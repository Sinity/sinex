# The Sinex NixOS module. It deploys sinexd with its
# PostgreSQL and NATS, the session service, the system captures (journal,
# udev), a capture-only node for satellite hosts, and the backups. Source and derivation
# options come from the registries through the generated `catalog.json`.
#
# Before upgrading producers, let the old binaries drain until no
# positions/*.unacknowledged.json remains, then stop them. Preserve their
# state and choose a fresh stateDir for producers whose plaintext checkpoint
# files predate the current encoded state format, then activate.
# Check every user's session stateDir (by default XDG_STATE_HOME/sinex-session)
# and every capture node's stateDir/positions. Old unacknowledged-frame files
# are refused with their path and must be drained by the old producer first.
self:
{ config, lib, pkgs, ... }:
let
  inherit (lib) mkOption mkEnableOption mkIf mkMerge types optional optionals optionalString
    concatStringsSep concatMapStringsSep mapAttrs mapAttrsToList escapeShellArg;

  cfg = config.services.sinex;
  zone = if cfg.zone != null then cfg.zone else config.time.timeZone;
  node = config.services.sinex.captureNode;
  catalog = lib.importJSON ./catalog.json;
  journalSource = lib.findFirst (source: source.name == "machine.journald")
    (throw "Sinex catalog has no machine.journald source") catalog.sources;
  journalDiscovery = lib.findFirst (entry: entry.format == "journald")
    (throw "Sinex catalog has no journald format") journalSource.discovery;
  journalCaptureDefaults = builtins.listToAttrs (builtins.head journalDiscovery.description.streams).options;
  postgresDefaults = lib.importJSON ./postgres.json;
  system = pkgs.stdenv.hostPlatform.system;
  defaultPackage = self.packages.${system}.default;

  postgres = cfg.database.package;
  backupUnits = import ./backup.nix { inherit cfg pkgs; };
  dbUrl = "postgresql:///sinex?host=/run/postgresql";
  kindPrefixArgs = lib.escapeShellArgs (lib.concatLists (mapAttrsToList
    (prefix: family: [ "--kind-prefix" "${prefix}=${family}" ]) cfg.kindPrefixes));
  natsListen = "${cfg.nats.address}:${toString cfg.nats.port}";
  sessionHome = if cfg.session.user == "" then null else config.users.users.${cfg.session.user}.home;
  shellIntegration = cfg.session.shellIntegration && cfg.exclude."session.integrations" == null;
  terminalRoot = "/var/lib/sinex-terminal-${cfg.session.user}";
  terminalRecording = cfg.session.user != "" && cfg.exclude."terminal.asciinema" == null
    && cfg.exclude."session.integrations" == null;
  # A terminal emulator launches this instead of its shell. Running an
  # arbitrary interactive shell in an existing window must not nest PTYs.
  terminal = pkgs.writeShellScriptBin "sinex-terminal" ''
    set -eu
    shell=''${SHELL:?Set SHELL to the interactive shell}
    if [[ $(${pkgs.coreutils}/bin/id -un) != ${escapeShellArg cfg.session.user} ]]; then
      echo 'sinex-terminal runs only for the configured session user' >&2
      exit 1
    fi
    if [[ ! -t 0 || ! -t 1 || -n "''${SINEX_TERMINAL_SESSION-}''${ASCIINEMA_SESSION-}''${SINNIX_CAPTURE_SESSION_ID-}" ]]; then
      exec "$shell" "$@"
    fi
    login=()
    case "$#:''${1-}" in
      0:) ;;
      1:--login|1:-l) login=(--login) ;;
      *) exec "$shell" "$@" ;;
    esac
    export SINEX_CAPTURE_STATE=${escapeShellArg cfg.session.stateDir}
    exec ${cfg.package}/bin/sinex-session record \
      --recorder ${pkgs.asciinema}/bin/asciinema \
      --root ${escapeShellArg terminalRoot} --daemon-readable --shell "$shell" "''${login[@]}"
  '';
  sessionStateInHome = sessionHome != null && (toString cfg.session.stateDir == sessionHome
    || lib.hasPrefix "${sessionHome}/" (toString cfg.session.stateDir));

  # Producers allowed onto the ingress: those declared, plus the session
  # service on this host.
  producers = cfg.nats.producers
    // lib.optionalAttrs (cfg.session.user != "") {
      ${cfg.session.producer} = (cfg.nats.producers.${cfg.session.producer} or { })
        // { passwordFile = cfg.session.passwordFile; };
    };

  # Capture producers receive discovery inputs, not access to the daemon's staging.
  sourceConfiguration = { spool, watch, inputs ? cfg.discovery.inputs }: {
    inherit (cfg) exclude;
    sources = cfg.sources // lib.optionalAttrs cfg.enable {
      "machine.journald" = cfg.sources."machine.journald" // {
        options = journalCaptureDefaults // { since = "-1d"; } // cfg.sources."machine.journald".options;
      };
    };
    discovery = cfg.discovery // { inherit spool watch inputs; };
  };

  # The NATS server and user, and the file the password is read from: a
  # password never appears in a process's arguments.
  natsArgs = { user, passwordFile, address }:
    "--nats ${escapeShellArg "nats://${user}@${address}"} --nats-password-file \"${passwordFile}\"";

  # A failing service is restarted with a delay growing from 5 s to 5 min
  # and no start limit, so it outlasts a PostgreSQL or NATS outage of any
  # length; the writer stops on a lost database connection and relies on it.
  restartPolicy = {
    Restart = "on-failure";
    RestartSec = "5s";
    RestartSteps = 8;
    RestartMaxDelaySec = "5min";
  };
  startLimit = {
    StartLimitIntervalSec = 0;
  };


  sourceOption = spec: {
    class = mkOption {
      type = types.enum [ "open" "guarded" "sealed" ];
      default = spec.class;
      description = "Privacy class of ${spec.name}'s events.";
    };
    zone = mkOption {
      type = types.nullOr types.str;
      default = null;
      description = "IANA zone ${spec.name}'s local times were written in; the system zone when null.";
    };
    options = mkOption {
      type = types.attrsOf (types.oneOf [ types.str types.int types.bool (types.listOf types.str) ]);
      default = { };
      description = "${spec.name}'s own options (a selection, a capture interval).";
    };
  };
in
{
  options.services.sinex = {
    enable = mkEnableOption "Sinex";
    package = mkOption {
      type = types.package;
      default = defaultPackage;
      description = "The package with sinexd, sinexctl, sinex-session and sinex-capture.";
    };
    user = mkOption { type = types.str; default = "sinex"; };
    group = mkOption { type = types.str; default = "sinex"; };
    kindPrefixes = mkOption {
      type = types.attrsOf (types.strMatching "[a-z0-9_-]+");
      default = {};
      description = "Outside kind namespace owners. Each key is the first component of a kind name and the value is its declaring producer family. Existing owners cannot be changed.";
    };
    producerGroup = mkOption {
      type = types.str;
      default = "sinex-producers";
      description = "The group that publishes frame bytes under incoming/producers.";
    };
    agentGroup = mkOption {
      type = types.str;
      default = "sinex-agents";
      description = "Accounts in this group can read the agent token.";
    };
    stateDir = mkOption {
      type = types.path;
      default = "/var/lib/sinex";
      description = "Persistent tokens, NATS storage, capture spools and database dumps.";
    };
    storeDir = mkOption {
      type = types.path;
      default = "${cfg.stateDir}/store";
      description = ''
        The content store: the original bytes events are read from. Producers on
        this host write their frame bytes through producerGroup; frame
        files or directories with other ownership or modes are refused.
      '';
    };
    segmentBytes = mkOption {
      type = types.nullOr types.ints.positive;
      default = null;
      description = ''
        Start a new segment before the next independent append after this
        many stored bytes. A pending group can exceed the target. Null keeps
        appending to the latest file. Enable only when the rollback writer
        also understands numbered segments.
      '';
    };
    noCow = mkOption {
      type = types.bool;
      default = true;
      description = ''
        Turn copy-on-write off for the database directory on btrfs, where
        rewrites in place would fragment it; PostgreSQL checksums its own pages.
        The content store keeps copy-on-write and compression: its files are
        written once.
      '';
    };
    host = mkOption {
      type = types.str;
      default = config.networking.hostName;
      description = "This host's name, recorded with every input.";
    };
    readAnyFile = mkOption {
      type = types.bool;
      default = false;
      description = ''
        Let sinexd read every file on the host (CAP_DAC_READ_SEARCH), so
        sources in the operator's home and private directories need no
        permission changes. It can read them, never write them. Without it,
        every source path must be readable by the sinex user.
      '';
    };
    zone = mkOption { type = types.nullOr types.str; default = null; description = "IANA zone for days and clock times; the system's when null."; };
    dayStart = mkOption { type = types.str; default = "04:00"; description = "When a logical day starts."; };

    api = {
      socket = mkOption { type = types.path; default = "/run/sinex/sinexd.sock"; };
      listen = mkOption {
        type = types.nullOr types.str;
        default = "127.0.0.1:7171";
        description = "Loopback address for the HTTP API, used with a token.";
      };
    };

    database = {
      package = mkOption {
        type = types.package;
        default = import ./postgresql.nix {
          postgresql = if config.services.postgresql.enableJIT then pkgs.postgresql_18.withJIT else pkgs.postgresql_18;
          extensions = p: [ p.pgvector ];
        };
      };
      dataDir = mkOption {
        type = types.path;
        default = "/var/lib/postgresql/sinex";
        description = "PostgreSQL's data directory; postgres must be able to reach it, so not under the 0750 state directory.";
      };
      maxConnections = mkOption {
        type = types.int;
        default = postgresDefaults.max_connections;
        description = "Room for the writer, the readers, the API pool and admin commands.";
      };
      sharedBuffers = mkOption {
        type = types.str;
        default = postgresDefaults.shared_buffers;
        description = "Shared PostgreSQL cache. Changing it requires a server restart.";
      };
      effectiveCacheSize = mkOption {
        type = types.str;
        default = postgresDefaults.effective_cache_size;
        description = "Planner estimate of available database and operating-system cache; this allocates no memory.";
      };
      workMem = mkOption {
        type = types.str;
        default = postgresDefaults.work_mem;
        description = "Memory per sort or hash operation and parallel worker, rather than a cluster memory limit.";
      };
      maintenanceWorkMem = mkOption {
        type = types.str;
        default = postgresDefaults.maintenance_work_mem;
        description = "Memory per maintenance operation, including index builds.";
      };
      maxWalSize = mkOption {
        type = types.str;
        default = postgresDefaults.max_wal_size;
        description = "Checkpoint target for WAL size; this is not a hard disk-use bound.";
      };
      checkpointTimeout = mkOption {
        type = types.str;
        default = postgresDefaults.checkpoint_timeout;
        description = "Maximum interval between automatic WAL checkpoints.";
      };
      checkpointCompletionTarget = mkOption {
        type = types.numbers.between 0.0 1.0;
        default = postgresDefaults.checkpoint_completion_target;
        description = "Fraction of the checkpoint interval used to spread writes.";
      };
      jit = mkOption {
        type = types.bool;
        default = postgresDefaults.jit;
        description = "Enable PostgreSQL just-in-time query compilation.";
      };
      statementStatistics = {
        enable = mkEnableOption ''
          per-statement counters: pg_stat_statements is preloaded (changing it
          restarts PostgreSQL) and its view is created in the sinex database'';
        queryTextSize = mkOption {
          type = types.str;
          default = "16kB";
          description = ''
            track_activity_query_size: how much of a statement's text
            pg_stat_activity and pg_stat_statements keep. Sinex's generated
            queries are longer than PostgreSQL's 1kB default.'';
        };
      };
    };

    signals = mkOption {
      type = types.nullOr types.attrs;
      default = null;
      description = "The host deliverer's policy (interrupt budget, quiet hours) and deployment-owned outlets for watch deliveries. The daemon validates interrupt_budget_per_hour, quiet_hours, notifications (bus_address) and outlets (values, actions, away_command, open_command, deadline_ms) as one configuration.";
    };

    nats = {
      address = mkOption {
        type = types.str;
        default = "127.0.0.1";
        description = "Where NATS listens. A satellite capture node needs an address it can reach (a tailnet address).";
      };
      port = mkOption { type = types.port; default = 4222; };
      subjectRoot = mkOption { type = types.str; default = "sinex"; description = "The token every NATS subject starts with."; };
      daemonPasswordFile = mkOption {
        type = types.path;
        description = "The daemon user's NATS password (an agenix secret readable by the sinex user).";
      };
      producers = mkOption {
        type = types.attrsOf (types.submodule {
          options.passwordFile = mkOption {
            type = types.path;
            description = "This producer's NATS password (an agenix secret).";
          };
          options.writeFamily = mkOption {
            type = types.nullOr types.str; default = null;
            description = "Family this authenticated credential writes as; null grants no write access.";
          };
          options.attestedHost = mkOption { type = types.nullOr types.str; default = null; description = "Host this credential vouches for; the host each input declares is recorded separately."; };
          options.writeSourcePrefixes = mkOption { type = types.listOf types.str; default = []; description = "Registered source name prefixes this credential may use."; };
          options.sourceDeclarations = mkOption { type = types.listOf types.attrs; default = []; description = "Versioned source declarations the operator installs for this credential, each with the full declarations of the kinds it emits; immutable once registered."; };
          options.canonicalKinds = mkOption { type = types.listOf types.attrs; default = []; description = "Kind declarations the operator installs that this credential may write without naming a source."; };
          options.writeKindPrefixes = mkOption { type = types.listOf types.str; default = []; description = "Kind prefixes this credential may write for its configured family."; };
          options.writeClasses = mkOption { type = types.listOf (types.enum [ "open" "guarded" "sealed" ]); default = []; description = "Classes this credential may offer for admission."; };
          options.forwardSignals = mkOption { type = types.bool; default = false; description = "Allow this credential, its family's summary publisher, to forward its evaluator reports to this host's deliverer, which routes them as watch deliveries."; };
          options.canonicalKindPrefixes = mkOption { type = types.listOf types.str; default = []; description = "Summary kind prefixes only this credential publishes within its family; at most one credential per family may have any."; };
          options.readKindPrefixes = mkOption {
            type = types.listOf types.str; default = [];
            description = "Kind families this authenticated producer may fetch (for example polylogue). Registration grants no read access.";
          };
          options.readClasses = mkOption {
            type = types.listOf (types.enum [ "open" "guarded" "sealed" ]); default = [];
            description = "Classes this producer may fetch within its allowed kind families; sealed reads still require operator unlock.";
          };
          options.publicContext = mkOption {
            type = types.bool; default = false;
            description = "Allow this authenticated producer to request Sinex's public policy and read-coverage context.";
          };
          options.indexedCatalog = mkOption {
            type = types.nullOr types.attrs; default = null;
            description = "Versioned snapshot catalog installed for this producer's snapshot reads, with full kind definitions; read grants
 still restrict its scope.";
          };
        });
        default = { };
        description = "Outside producers allowed onto the ingress, each limited to its own subjects.";
      };
      tls = {
        certFile = mkOption { type = types.nullOr types.path; default = null; };
        keyFile = mkOption { type = types.nullOr types.path; default = null; };
      };
    };

    sources = mapAttrs (_: sourceOption)
      (lib.listToAttrs (map (s: { name = s.name; value = s; }) catalog.sources));

    derivations = lib.listToAttrs (map
      (d: {
        name = d.name;
        value.enable = mkOption {
          type = types.bool;
          default = true;
          description = "The ${d.kind} derivation ${d.name} (${concatStringsSep ", " d.inputs} → ${concatStringsSep ", " d.outputs}); analytics are on by default.";
        };
      })
      catalog.derivations);

    activity.break_seconds = mkOption {
      type = types.ints.positive;
      default = 900;
      description = "Break threshold in seconds between operator activity windows in one session.";
    };

    rhythm.window_days = mkOption {
      type = types.ints.positive;
      default = 28;
      description = "Calendar days before the target day in the rhythm baseline.";
    };
    rhythm.minimum_days = mkOption {
      type = types.ints.positive;
      default = 14;
      description = "Observed prior days required before estimating a rhythm deviation.";
    };

    screen_text.languages = mkOption {
      type = types.nonEmptyListOf types.str;
      default = [ "eng" ];
      example = [ "eng" "pol" ];
      description = "Languages the local OCR engine reads screen stills in, by the engine's names. A change recomputes screen text.";
    };

    project_attribution.projects = mkOption {
      type = types.listOf (types.attrsOf types.anything);
      default = [ ];
      description = "Project repository/common-dir/root-commit keys and effective-dated path roots.";
    };

    tags = mkOption {
      type = types.listOf (types.attrsOf types.anything);
      default = [ ];
      example = lib.literalExpression ''
        [ { tag = "editor"; event_type = "window.span"; when = [ { field = "/app"; is = "kitty"; } { field = "/title"; contains = "nvim"; } ]; } ]
      '';
      description = ''
        Rules the tag applier attaches tags with: each names a tag, an event
        type and conditions on payload fields (`is`, `contains`, `starts_with`,
        `ends_with`, `extension`, `mime`, `exists`), as JSON pointers. A rule may
        require an exact source and may be disabled with `enabled = false`.
        An extension matches the final path component; MIME ignores parameters.
        Removing or disabling rules recomputes their former assignments.
      '';
    };

    exclude = lib.listToAttrs (map (source: {
      name = source.name;
      value = mkOption {
        type = types.nullOr (types.submodule {
          options.reason = mkOption {
            type = types.addCheck types.str (reason: builtins.match "[[:space:]]*" reason == null);
            description = "The operator's reason for excluding ${source.name}.";
          };
        });
        default = let
          reasons = lib.unique (lib.concatMap (d: lib.optional (d.description ? default_exclusion) d.description.default_exclusion) source.discovery);
        in if reasons == [ ] then null else { reason = lib.concatStringsSep " " reasons; };
        description = "Exclude every binding of ${source.name}; null includes it.";
      };
    }) catalog.sources);

    discovery = {
      layoutFile = mkOption { type = types.nullOr types.path; default = null; description = "The host filesystem-layout.json with named capture locations."; };
      home = mkOption { type = types.nullOr types.path; default = if cfg.session.user == "" then null else config.users.users.${cfg.session.user}.home; };
      dataHome = mkOption { type = types.nullOr types.path; default = if cfg.discovery.home == null then null else "${cfg.discovery.home}/.local/share"; };
      configHome = mkOption { type = types.nullOr types.path; default = if cfg.discovery.home == null then null else "${cfg.discovery.home}/.config"; };
      inputRoots = mkOption { type = types.attrsOf (types.listOf types.str); default = { }; description = "Named input roots: realm, projects, notes, raw-log, steering, library, documents and downloads."; };
      inputs = mkOption { type = types.attrsOf (types.listOf types.str); default = { }; description = "Provider-owned inputs by catalog format, transcript and OCR import roots, and named capture roots."; };
      environment = mkOption { type = types.attrsOf types.str; default = { }; description = "Resolved application paths, including ZSH_HISTFILE and BASH_HISTFILE."; };
    };

    session = {
      user = mkOption { type = types.str; default = ""; description = "The operator's account."; };
      producer = mkOption { type = types.str; default = "session-${cfg.host}"; };
      passwordFile = mkOption {
        type = types.path;
        description = "The session producer's NATS password, readable by the operator's account.";
      };
      stateDir = mkOption {
        type = types.path;
        default = if cfg.discovery.home == null then "${cfg.stateDir}/sinex-session/${cfg.session.user}" else "${cfg.discovery.home}/.local/state/sinex-session";
        description = "Persistent session capture spools and producer positions. Moving existing state requires preserving its binding and cursor identities.";
      };
      watch = mkOption {
        type = types.listOf types.str;
        default = [ ];
        description = "Home directories whose file changes to capture.";
      };
      wantedBy = mkOption {
        type = types.listOf types.str;
        default = [ "graphical-session.target" ];
      };
      shellIntegration = mkOption {
        type = types.bool;
        default = cfg.session.user != "";
        description = "Load execution token hooks into interactive zsh, bash (with bash-preexec) and fish when session.integrations is enabled. Queuing execution reports requires SINEX_EXECUTION_CAPTURE=1.";
      };
    };

    stagingRoots = mkOption {
      type = types.listOf types.path;
      default = [ ];
      description = ''
        Directories agents may stage files from, besides the declared source
        locations. Staging any other path needs the operator.
      '';
    };

    backup = {
      artifactDir = mkOption {
        type = types.path;
        default = "${cfg.stateDir}/backups";
        description = "Private backup runs, each with its manifest and the records of the restic snapshot pair holding it; a successful run's bulky staging is released after both snapshots are verified.";
      };
      startAt = mkOption { type = types.either types.str (types.listOf types.str); default = "daily"; };
      repository = mkOption {
        type = types.nullOr types.str;
        default = null;
        description = "Local restic repository for the database dump, segment prefixes and producer state; no backup service when null. The daemon user owns it.";
      };
      keysRepository = mkOption {
        type = types.nullOr types.str;
        default = null;
        description = "A separate local restic repository for the wrapped key table.";
      };
      passwordFile = mkOption {
        type = types.nullOr types.path;
        default = null;
        description = "File holding the password of both restic repositories, handed to the backup units as a systemd credential.";
      };
      resticPackage = mkOption {
        type = types.package;
        default = self.packages.${system}.restic;
        defaultText = lib.literalExpression "sinex.packages.\${system}.restic";
        description = "The restic the backup units run: upstream restic with its local backend syncing the directories it creates.";
      };
    };
  };

  options.services.sinex.captureNode = {
    enable = mkEnableOption "a capture-only Sinex node for a satellite host";
    package = mkOption { type = types.package; default = defaultPackage; };
    nats = mkOption {
      type = types.str;
      example = "sinex-host.tailnet:4222";
      description = "The main host's NATS address.";
    };
    subjectRoot = mkOption { type = types.str; default = "sinex"; description = "The token every NATS subject starts with."; };
    producer = mkOption { type = types.str; default = "capture-${config.networking.hostName}"; };
    passwordFile = mkOption { type = types.path; };
    user = mkOption {
      type = types.str;
      default = "sinex-capture";
      description = "The account the capture runs as. It must be able to read the watched directories.";
    };
    group = mkOption {
      type = types.str;
      default = cfg.producerGroup;
      description = ''
        The producer group: the capture writes its frames' bytes through
        it. When the store is a network mount, the group's ID must match the
        store host's.
      '';
    };
    store = mkOption {
      type = types.path;
      description = "sinexd's content store as mounted here, or with `upload` this node's own store.";
    };
    upload = mkOption {
      type = types.bool;
      default = false;
      description = "Keep `store` on this node and send each material's bytes over the NATS link.";
    };
    stateDir = mkOption { type = types.path; default = "/var/lib/sinex-capture"; };
    host = mkOption { type = types.str; default = config.networking.hostName; };
    watch = mkOption { type = types.listOf types.str; default = [ ]; };
  };

  config = mkMerge [
    (mkIf cfg.enable {
      users.users = {
        ${cfg.user} = {
          isSystemUser = true;
          group = cfg.group;
          extraGroups = [ cfg.producerGroup ];
          home = cfg.stateDir;
        };
      } // lib.optionalAttrs (cfg.session.user != "") {
        # The operator also uses the ordinary agent route in a login shell.
        ${cfg.session.user} = {
          extraGroups = [ cfg.producerGroup cfg.agentGroup ];
          packages = optional terminalRecording terminal;
        };
      };
      users.groups = lib.genAttrs [ cfg.group cfg.producerGroup cfg.agentGroup ] (_: { });
      environment.systemPackages = [ cfg.package ];
      # sinexctl in a login shell talks to this daemon with the agent token.
      # The Unix socket is the daemon user's own; other users reach the API
      # over loopback HTTP.
      environment.sessionVariables = {
        SINEX_ENDPOINT = if cfg.api.listen != null then "http://${cfg.api.listen}" else "unix:${cfg.api.socket}";
        SINEX_TOKEN_FILE = "${cfg.stateDir}/tokens/agent.token";
      } // lib.optionalAttrs (cfg.session.user != "") {
        SINEX_CAPTURE_STATE = cfg.session.stateDir;
      };

      # Bindings from the registry-generated options, for the daemon's sources.
      # Each system capture's spool is its source's input.
      environment.etc."sinex/producer-grants.json".text = builtins.toJSON (mapAttrs (_: producer: {
        kind_prefixes = producer.readKindPrefixes or [];
        classes = producer.readClasses or [];
        public_context = producer.publicContext or false;
        indexed_catalog = producer.indexedCatalog or null;
        write = if (producer.writeFamily or null) == null then null else {
          family = producer.writeFamily;
          host = producer.attestedHost or null;
          source_prefixes = producer.writeSourcePrefixes or [];
          source_declarations = producer.sourceDeclarations or [];
          canonical_kinds = producer.canonicalKinds or [];
          kind_prefixes = producer.writeKindPrefixes or [];
          classes = producer.writeClasses or [];
          canonical_prefixes = producer.canonicalKindPrefixes or [];
          forward_signals = producer.forwardSignals or false;
        };
      }) producers);
      environment.etc."sinex/sources.json".text = builtins.toJSON ((sourceConfiguration {
        spool = "${cfg.stateDir}/spool";
        watch = cfg.session.watch;
        # Local capture keeps original bytes on the host. The daemon owns
        # the same append cursor and parser as for an imported recording.
        inputs = cfg.discovery.inputs // lib.optionalAttrs terminalRecording {
          asciinema = lib.unique ((cfg.discovery.inputs.asciinema or [ ]) ++ [ terminalRoot ]);
        };
      }) // {
        signals = cfg.signals;
        storage_paths = {
          database = cfg.database.dataDir;
          broker = "${cfg.stateDir}/nats";
        };
        derivations = mapAttrs (_: d: d.enable) cfg.derivations;
        staging_roots = cfg.stagingRoots;
        inherit (cfg) tags activity project_attribution rhythm screen_text;
      });
      environment.etc."sinex/system-sources.json".text = builtins.toJSON (sourceConfiguration {
        spool = "${cfg.stateDir}/spool";
        watch = [ ];
      });
      environment.etc."sinex/session-sources.json".text = builtins.toJSON (sourceConfiguration {
        spool = "${cfg.session.stateDir}/spool";
        watch = cfg.session.watch;
      });

      assertions = [{
        assertion = lib.all (name: builtins.match "[a-z0-9_-]+" name != null) (builtins.attrNames cfg.kindPrefixes);
        message = "A Sinex kind prefix must be a single lowercase namespace component.";
      } {
        assertion = lib.allUnique [ cfg.group cfg.producerGroup cfg.agentGroup ]
          && (!node.enable || !(builtins.elem node.group [ cfg.group cfg.agentGroup ]));
        message = "Sinex daemon, producer and agent groups must be distinct.";
      } {
        assertion = (cfg.backup.repository == null) == (cfg.backup.keysRepository == null)
          && (cfg.backup.repository == null
            || (cfg.backup.repository != cfg.backup.keysRepository && cfg.backup.passwordFile != null));
        message = "Sinex backup requires separate main and wrapped-key repositories together, with a password file.";
      }];

      systemd.tmpfiles.rules = [
        "d ${cfg.stateDir} 0750 ${cfg.user} ${cfg.group} -"
        "a ${cfg.stateDir} - - - - g:${cfg.producerGroup}:--x,g:${cfg.agentGroup}:--x"
        # Producers fsync each parent but create files only under producers.
        "d ${cfg.storeDir} 2750 ${cfg.user} ${cfg.group} -"
        "a ${cfg.storeDir} - - - - g:${cfg.producerGroup}:r-x"
        "d ${cfg.storeDir}/incoming 2750 ${cfg.user} ${cfg.producerGroup} -"
        "d ${cfg.storeDir}/incoming/producers 2770 ${cfg.user} ${cfg.producerGroup} -"
        "d ${cfg.stateDir}/tokens 0750 ${cfg.user} ${cfg.agentGroup} -"
        "d ${cfg.stateDir}/nats 0750 ${cfg.user} ${cfg.group} -"
        "d ${cfg.stateDir}/spool 0750 ${cfg.user} ${cfg.group} -"
        # Scratch the daemon writes while reading an input (an Outlook PST
        # converted to mbox files); /tmp may be a small tmpfs.
        "d ${cfg.stateDir}/tmp 0750 ${cfg.user} ${cfg.group} -"
        "d ${cfg.backup.artifactDir} 0700 ${cfg.user} ${cfg.group} -"
        "d ${cfg.stateDir}/backup-restore-check 0700 ${cfg.user} ${cfg.group} -"
        "d ${cfg.database.dataDir} 0700 postgres postgres -"
      ] ++ optionals terminalRecording [
        # The store group includes other producers. Give only the daemon
        # read access here, inherited by each session directory and cast.
        "d ${terminalRoot} 0700 ${cfg.session.user} root -"
        "a ${terminalRoot} - - - - u::rwx,u:${cfg.user}:r-x,g::---,m::r-x,o::---,d:u::rwx,d:u:${cfg.user}:r-x,d:g::---,d:m::r-x,d:o::---"
      ] ++ optionals cfg.noCow [
        "h ${cfg.database.dataDir} - - - - +C"
      ];

      services.postgresql = {
        enable = true;
        package = postgres;
        dataDir = cfg.database.dataDir;
        enableTCPIP = false;
        enableJIT = lib.mkDefault cfg.database.jit;
        ensureDatabases = [ "sinex" ];
        ensureUsers = [{ name = cfg.user; ensureDBOwnership = true; }];
        settings = mapAttrs (_: value: lib.mkDefault value) (builtins.removeAttrs postgresDefaults [ "jit" ] // {
          shared_buffers = cfg.database.sharedBuffers;
          effective_cache_size = cfg.database.effectiveCacheSize;
          work_mem = cfg.database.workMem;
          maintenance_work_mem = cfg.database.maintenanceWorkMem;
          max_wal_size = cfg.database.maxWalSize;
          checkpoint_timeout = cfg.database.checkpointTimeout;
          checkpoint_completion_target = cfg.database.checkpointCompletionTarget;
          shared_preload_libraries = "timescaledb"
            + optionalString cfg.database.statementStatistics.enable ",pg_stat_statements";
          "timescaledb.telemetry_level" = "off";
          "timescaledb.enable_chunk_skipping" = "on";
          # Closes a compressed batch by its bytes as well as its rows
          # (nix/postgresql.nix), which bounds the compression job's memory.
          "timescaledb.enable_compressor_batch_limit" = "on";
          full_page_writes = true;
          wal_compression = "lz4";
          password_encryption = "scram-sha-256";
          max_connections = cfg.database.maxConnections;
          # Connection logs would feed back into the journald source.
          log_connections = false;
          log_disconnections = false;
        } // lib.optionalAttrs cfg.database.statementStatistics.enable {
          track_activity_query_size = cfg.database.statementStatistics.queryTextSize;
        });
        authentication = lib.mkBefore ''
          local sinex ${cfg.user} peer
          local all postgres peer
          host  sinex all 127.0.0.1/32 scram-sha-256
          host  sinex all ::1/128      scram-sha-256
        '';
      };

      # Extensions and roles need the superuser. sinexd's preStart as the
      # Sinex user checks the installed schema, or creates it on first boot.
      # An older schema requires the explicit sinex-schema-upgrade unit.
      systemd.services.sinex-db-setup = {
        description = "Sinex database extensions and roles";
        after = [ "postgresql.service" "postgresql-setup.service" ];
        requires = [ "postgresql.service" ];
        wantedBy = [ "multi-user.target" ];
        # Privileged function and role changes precede dependent daemon startup.
        restartIfChanged = true;
        serviceConfig = {
          Type = "oneshot";
          RemainAfterExit = true;
          User = "postgres";
        };
        script = ''
          exec ${cfg.package}/bin/sinexd admin prepare-database \
            --database ${escapeShellArg dbUrl} --owner ${escapeShellArg cfg.user}
        '';
        # The counters are cluster-wide; the view sits beside the data it
        # explains. It reads nothing from Sinex's schemas.
        postStart = optionalString cfg.database.statementStatistics.enable ''
          ${postgres}/bin/psql -X -w -d sinex -v ON_ERROR_STOP=1 \
            -c 'CREATE EXTENSION IF NOT EXISTS pg_stat_statements'
        '';
      };

      # The explicit schema upgrade, started by the operator with sinexd
      # stopped: `systemctl start sinex-schema-upgrade`. Nothing starts it on
      # its own. It is one transaction; a writer holding the database refuses
      # it, and a failure leaves the previous version.
      systemd.services.sinex-schema-upgrade = {
        description = "Sinex schema upgrade";
        after = [ "sinex-db-setup.service" ];
        requires = [ "sinex-db-setup.service" ];
        restartIfChanged = false;
        serviceConfig = {
          Type = "oneshot";
          User = cfg.user;
          Group = cfg.group;
          # An upgrade can read every stored event; a timeout would roll it back.
          TimeoutStartSec = "infinity";
        };
        script = ''
          exec ${cfg.package}/bin/sinexd admin upgrade --database ${escapeShellArg dbUrl} ${kindPrefixArgs}
        '';
      };

      systemd.services.sinex-nats = {
        restartTriggers = [ config.environment.etc."sinex/producer-grants.json".source ];
        description = "NATS JetStream for Sinex: the ingress and the confirmed stream";
        after = [ "network.target" ];
        wantedBy = [ "multi-user.target" ];
        unitConfig = startLimit;
        restartIfChanged = true;
        serviceConfig = restartPolicy // {
          User = cfg.user;
          Group = cfg.group;
          RuntimeDirectory = "sinex-nats";
          RuntimeDirectoryMode = "0700";
          LoadCredential = [ "daemon:${cfg.nats.daemonPasswordFile}" ]
            ++ mapAttrsToList (name: p: "producer-${name}:${p.passwordFile}") producers;
        };
        preStart = ''
          ${optionalString (cfg.nats.tls.certFile != null) ''
            # A missing or expired certificate stops here, by name.
            ${pkgs.openssl}/bin/openssl x509 -noout -checkend 0 -in ${escapeShellArg cfg.nats.tls.certFile} \
              || { echo "sinex-nats: TLS certificate ${cfg.nats.tls.certFile} is missing or expired" >&2; exit 1; }
            test -r ${escapeShellArg cfg.nats.tls.keyFile} \
              || { echo "sinex-nats: TLS key ${cfg.nats.tls.keyFile} is not readable" >&2; exit 1; }
          ''}
          conf="$RUNTIME_DIRECTORY/nats.conf"
          {
            echo 'listen: "${natsListen}"'
            echo 'jetstream { store_dir: "${cfg.stateDir}/nats" }'
            ${optionalString (cfg.nats.tls.certFile != null) ''
              echo 'tls { cert_file: "${cfg.nats.tls.certFile}", key_file: "${cfg.nats.tls.keyFile}" }'
            ''}
            ${cfg.package}/bin/sinexd admin nats-authorization \
              --producer-grants /etc/sinex/producer-grants.json \
              --subject-root ${escapeShellArg cfg.nats.subjectRoot} \
              --daemon-password-file "$CREDENTIALS_DIRECTORY/daemon" \
              ${concatMapStringsSep " " (name: "--producer ${escapeShellArg name}=\"$CREDENTIALS_DIRECTORY/producer-${name}\"") (lib.attrNames producers)}
          } > "$conf"
        '';
        script = ''exec ${pkgs.nats-server}/bin/nats-server -c "$RUNTIME_DIRECTORY/nats.conf"'';
      };

      systemd.services.sinexd = {
        restartTriggers = [
          config.environment.etc."sinex/producer-grants.json".source
          config.environment.etc."sinex/sources.json".source
        ];
        description = "Sinex daemon";
        after = [ "sinex-db-setup.service" "sinex-nats.service" "network.target" ];
        requires = [ "sinex-db-setup.service" "sinex-nats.service" ];
        wantedBy = [ "multi-user.target" ];
        unitConfig = startLimit;
        # Configured read grants and the NATS capability must change together.
        restartIfChanged = true;
        # Tesseract reads text from screen segments (screen.text).
        path = [ pkgs.tesseract pkgs.poppler-utils pkgs.coreutils postgres ];
        serviceConfig = restartPolicy // {
          # 78: the database schema is older than this build; 65: the blob
          # segment holds bytes this database cannot claim. Restarting cannot
          # help until the operator acts. systemd applies this only to the
          # main process, so preStart lets 78 through for `sinexd run`.
          RestartPreventExitStatus = [ 65 78 ];
          # sinexd reports ready once its API accepts requests, after the
          # writer recovered; until then `systemctl status` shows its phase.
          # Writer recovery after a crash can take long; a start that never
          # becomes ready is restarted under the policy above.
          Type = "notify";
          TimeoutStartSec = "30min";
          User = cfg.user;
          Group = cfg.group;
          RuntimeDirectory = "sinex";
          RuntimeDirectoryMode = "0770";
          LoadCredential = [ "nats:${cfg.nats.daemonPasswordFile}" ];
          UMask = "0007";
        } // lib.optionalAttrs cfg.readAnyFile {
          AmbientCapabilities = [ "CAP_DAC_READ_SEARCH" ];
          CapabilityBoundingSet = [ "CAP_DAC_READ_SEARCH" ];
        };
        environment.TMPDIR = "${cfg.stateDir}/tmp";
        preStart = ''
          # systemd counts nats-server as started (Type=exec) before it
          # listens: JetStream recovery after a boot takes tens of seconds,
          # and sinexd would exit "not configured" and restart with failure
          # notices. Wait for the port, bounded; a server that never listens
          # still fails the start by name in `sinexd run`.
          for _ in $(seq 1 120); do
            (exec 3<>/dev/tcp/${cfg.nats.address}/${toString cfg.nats.port}) 2>/dev/null && break
            sleep 1
          done
          # Reapply account grants to existing tokens without rotating them.
          for level in read agent operator; do
            f=${cfg.stateDir}/tokens/$level.token
            if [ ! -s "$f" ]; then
              (umask 0077; head -c 32 /dev/urandom | base64 | tr -d '=+/\n' > "$f")
            fi
            if [ "$level" = agent ]; then
              grant=",g:${cfg.agentGroup}:r--"
            else
              grant="${optionalString (cfg.session.user != "") ",u:${cfg.session.user}:r--"}"
            fi
            ${pkgs.acl}/bin/setfacl --set "u::rw-,g::---,o::---$grant" "$f"
          done
          # An older schema (78) is left for `sinexd run` to report, since
          # RestartPreventExitStatus does not apply to ExecStartPre.
          ${cfg.package}/bin/sinexd admin schema --database ${escapeShellArg dbUrl} ${kindPrefixArgs} \
            || { status=$?; [ "$status" -eq 78 ] || exit "$status"; }
        '';
        script = ''
          exec ${cfg.package}/bin/sinexd run \
            --database ${escapeShellArg dbUrl} \
            --store ${escapeShellArg cfg.storeDir} \
            ${optionalString (cfg.segmentBytes != null) "--segment-bytes ${toString cfg.segmentBytes}"} \
            ${natsArgs { user = "sinexd"; passwordFile = "$CREDENTIALS_DIRECTORY/nats"; address = natsListen; }} \
            --subject-root ${escapeShellArg cfg.nats.subjectRoot} \
            --producer-grants /etc/sinex/producer-grants.json \
            --host ${escapeShellArg cfg.host} \
            --socket ${escapeShellArg cfg.api.socket} \
            ${optionalString (cfg.api.listen != null) "--listen ${escapeShellArg cfg.api.listen}"} \
            --tokens ${cfg.stateDir}/tokens \
            ${optionalString (zone != null) "--zone ${escapeShellArg zone}"} \
            --day-start ${escapeShellArg cfg.dayStart} \
            --telemetry-spool ${cfg.stateDir}/spool/telemetry \
            --sources /etc/sinex/sources.json
        '';
      };

      systemd.services.sinex-capture-journald = mkIf (cfg.exclude."machine.journald" == null) {
        restartTriggers = [ config.environment.etc."sinex/system-sources.json".source ];
        description = "Sinex journald capture into its spool";
        after = [ "systemd-journald.service" ];
        wantedBy = [ "multi-user.target" ];
        unitConfig = startLimit;
        serviceConfig = restartPolicy // {
          User = cfg.user;
          Group = cfg.group;
          SupplementaryGroups = [ "systemd-journal" ];
        };
        path = [ config.systemd.package ];
        script = ''
          exec ${cfg.package}/bin/sinex-session capture journald \
            --spool ${cfg.stateDir}/spool/journald --sources /etc/sinex/system-sources.json
        '';
      };

      systemd.services.sinex-capture-resources = mkIf (cfg.exclude."machine.resources" == null) {
        description = "Sinex Linux resource capture";
        restartTriggers = [ config.environment.etc."sinex/system-sources.json".source ];
        wantedBy = [ "multi-user.target" ];
        unitConfig = startLimit;
        serviceConfig = restartPolicy // {
          User = cfg.user;
          Group = cfg.group;
          ExecStart = "${cfg.package}/bin/sinex-session capture linux-resources --spool ${cfg.stateDir}/spool/resources --sources /etc/sinex/system-sources.json";
        };
      };

      systemd.services.sinex-capture-udev = mkIf (cfg.exclude."machine.udev" == null) {
        description = "Sinex udev capture into its spool";
        after = [ "systemd-udevd.service" ];
        wantedBy = [ "multi-user.target" ];
        unitConfig = startLimit;
        serviceConfig = restartPolicy // {
          User = cfg.user;
          Group = cfg.group;
        };
        path = [ config.systemd.package ];
        script = ''
          exec ${cfg.package}/bin/sinex-session capture udev --spool ${cfg.stateDir}/spool/udev
        '';
      };

      # The session service runs in the operator's graphical session for the
      # live sources that need it (Hyprland, D-Bus, the clipboard, file
      # changes) and produces them over the ingress. Files the sources read
      # (shell histories, databases, notes) are read by sinexd.
      systemd.tmpfiles.settings.sinex-session = lib.mkIf (cfg.session.user != "" && !sessionStateInHome) {
        "${cfg.session.stateDir}".d = { mode = "0700"; user = cfg.session.user; group = config.users.users.${cfg.session.user}.group; };
      };
      # Reports are queued even while the listener is down, so an excluded
      # source must not install hooks that write to its queue.
      programs.zsh.interactiveShellInit = mkIf shellIntegration ''
        SINEX_SESSION_BIN=${cfg.package}/bin/sinex-session source ${self}/integrations/shell/sinex.zsh
      '';
      programs.bash.interactiveShellInit = mkIf shellIntegration ''
        SINEX_SESSION_BIN=${cfg.package}/bin/sinex-session source ${self}/integrations/shell/sinex.bash
      '';
      programs.fish.interactiveShellInit = mkIf shellIntegration ''
        set -g SINEX_SESSION_BIN ${cfg.package}/bin/sinex-session
        source ${self}/integrations/shell/sinex.fish
      '';
      systemd.user.services.sinex-session = mkIf (cfg.session.user != "") {
        # The session resolves its rendered source plan once at start.
        restartTriggers = [ config.environment.etc."sinex/session-sources.json".source ];
        description = "Sinex session sources";
        environment.SINEX_CAPTURE_STATE = cfg.session.stateDir;
        wantedBy = cfg.session.wantedBy;
        partOf = cfg.session.wantedBy;
        unitConfig = { ConditionUser = cfg.session.user; StartLimitIntervalSec = 0; };
        serviceConfig = { Restart = "always"; RestartSec = "2s"; UMask = "0077"; };
        # Home parents belong to the user; root tmpfiles cannot safely create
        # them through a user-owned home. Only the declared state is chmodded.
        preStart = ''
          ${pkgs.coreutils}/bin/mkdir -p -- ${escapeShellArg cfg.session.stateDir}
          ${pkgs.coreutils}/bin/chmod 0700 -- ${escapeShellArg cfg.session.stateDir}
          # Prepared files inherit the frame GID so producers can hard-link them.
          ${pkgs.coreutils}/bin/install -d -m 2700 -g ${escapeShellArg cfg.producerGroup} -- ${escapeShellArg "${cfg.session.stateDir}/tmp"}
        '';
        # busctl sends desktop warnings. The other children capture clipboard and media.
        path = with pkgs; [ systemd wl-clipboard grim pipewire ffmpeg-headless ];
        script = ''
          exec ${cfg.package}/bin/sinex-session run \
            ${natsArgs { user = cfg.session.producer; passwordFile = cfg.session.passwordFile; address = natsListen; }} \
            --subject-root ${escapeShellArg cfg.nats.subjectRoot} \
            --producer ${escapeShellArg cfg.session.producer} \
            --store ${escapeShellArg cfg.storeDir} \
            --state ${escapeShellArg cfg.session.stateDir} \
            --host ${escapeShellArg cfg.host} \
            ${optionalString terminalRecording "--recording-root ${escapeShellArg terminalRoot}"} \
            --sources /etc/sinex/session-sources.json
        '';
      };

      systemd.services.sinex-backup = mkIf (cfg.backup.repository != null) backupUnits.service;
      systemd.services.sinex-backup-init = mkIf (cfg.backup.repository != null) backupUnits.init;
      systemd.services.sinex-backup-restore-check = mkIf (cfg.backup.repository != null) backupUnits.restoreCheck;

    })

    (mkIf node.enable {
      environment.etc."sinex/capture-sources.json".text = builtins.toJSON (sourceConfiguration {
        spool = "${node.stateDir}/spool";
        watch = node.watch;
      });
      users.users.${node.user} = {
        isSystemUser = true;
        group = node.group;
      };
      users.groups.${node.group} = { };
      systemd.services.sinex-capture = {
        # The node resolves its rendered source plan once at start.
        restartTriggers = [ config.environment.etc."sinex/capture-sources.json".source ];
        description = "Sinex capture-only node";
        after = [ "network-online.target" "remote-fs.target" ];
        wants = [ "network-online.target" ];
        wantedBy = [ "multi-user.target" ];
        unitConfig.StartLimitIntervalSec = 0;
        serviceConfig = {
          Restart = "always";
          RestartSec = "2s";
          User = node.user;
          Group = node.group;
          UMask = "0007";
          StateDirectory = "sinex-capture";
          SupplementaryGroups = optional (cfg.exclude."machine.journald" == null) "systemd-journal";
        };
        path = [ config.systemd.package ];
        script = ''
          exec ${node.package}/bin/sinex-capture \
            ${natsArgs { user = node.producer; passwordFile = node.passwordFile; address = node.nats; }} \
            --subject-root ${escapeShellArg node.subjectRoot} \
            --producer ${escapeShellArg node.producer} \
            --store ${escapeShellArg node.store} \
            --state ${escapeShellArg node.stateDir} \
            --host ${escapeShellArg node.host} \
            ${optionalString node.upload "--upload"} \
            --sources /etc/sinex/capture-sources.json
        '';
      };
    })
  ];
}
