# Capture topology: one database host and a capture-only satellite.
# The satellite mounts sinexd's content store over NFS and produces over NATS
# with its own credentials.
self: {
  name = "sinex-topology";
  nodes = {
    server = { ... }: {
      imports = [ self.nixosModules.default ];
      virtualisation = { memorySize = 3072; cores = 2; diskSize = 4096; };
      time.timeZone = "Etc/UTC";
      networking.firewall.enable = false;
      environment.etc."sinex-test/nats-daemon".text = "daemon-secret";
      environment.etc."sinex-test/nats-satellite".text = "satellite-secret";
      services.sinex = {
        enable = true;
        noCow = false;
        database.sharedBuffers = "128MB";
        nats = {
          address = "0.0.0.0";
          daemonPasswordFile = "/etc/sinex-test/nats-daemon";
          producers.capture-satellite = {
            passwordFile = "/etc/sinex-test/nats-satellite";
            writeFamily = "sinex";
            attestedHost = "satellite";
            writeSourcePrefixes = [ "machine.file-watch" ];
            writeKindPrefixes = [ "file.changed" "capture.gap" ];
            writeClasses = [ "guarded" ];
          };
        };
      };
      # The satellite writes into the store through this group over NFS, so
      # both hosts give it the same ID.
      users.groups.sinex-producers.gid = 2900;
      services.nfs.server = {
        enable = true;
        exports = "/var/lib/sinex/store *(rw,no_subtree_check,sync)";
      };
    };
    satellite = { pkgs, ... }: {
      imports = [ self.nixosModules.default ];
      environment.systemPackages = [ (import ./nats-probe.nix pkgs) ];
      virtualisation.memorySize = 1024;
      networking.firewall.enable = false;
      environment.etc."sinex-test/nats".text = "satellite-secret";
      # Test VMs take their mounts from virtualisation.fileSystems.
      virtualisation.fileSystems."/mnt/sinex-store" = {
        device = "server:/var/lib/sinex/store";
        fsType = "nfs";
        options = [ "x-systemd.automount" "noauto" ];
      };
      systemd.tmpfiles.rules = [ "d /srv/watched 0755 root root -" ];
      users.groups.sinex-producers.gid = 2900;
      services.sinex.exclude."machine.journald".reason = "The satellite fixture tests only file changes.";
      services.sinex.exclude."machine.udev".reason = "The satellite fixture tests only file changes.";
      services.sinex.captureNode = {
        enable = true;
        nats = "server:4222";
        passwordFile = "/etc/sinex-test/nats";
        store = "/mnt/sinex-store";
        watch = [ "/srv/watched" ];
      };
    };
  };
  testScript = ''
    import time

    server.wait_for_unit("sinexd.service")
    server.wait_for_unit("nfs-server.service")
    satellite.wait_for_unit("multi-user.target")
    # Root is squashed on the export; the capture user reaches the store
    # through the shared group.
    satellite.wait_until_succeeds("runuser -u sinex-capture -- ls /mnt/sinex-store", timeout=120)
    satellite.wait_for_unit("sinex-capture.service")

    with subtest("a change on the satellite is admitted on the server with the satellite's host"):
        # The watch starts after the unit does, so a change made before it
        # is only the starting state: change the file until one arrives.
        select = "select distinct source, producer_identity, producer_host from core.events where event_type = 'file.changed' and payload->>'path' = '/srv/watched/x.txt'"
        query = f"sudo -u postgres psql -d sinex -tAF '|' -c \"{select}\""
        for _ in range(36):
            satellite.succeed("echo from-satellite >> /srv/watched/x.txt")
            observed = server.succeed(query).strip()
            if observed:
                break
            time.sleep(5)
        else:
            raise Exception("no change from the satellite was admitted")
        assert observed == "machine.file-watch|capture-satellite|satellite", observed

    with subtest("the capture does not run as root"):
        satellite.succeed("test $(systemctl show -p User --value sinex-capture.service) = sinex-capture")

    with subtest("the satellite's credentials allow only its own subjects"):
        probe = "nats-probe server:4222 capture-satellite /etc/sinex-test/nats"
        assert satellite.succeed(f"{probe} _INBOX.capture-satellite.probe") == ""
        refused = satellite.succeed(f"{probe} sinex.ingress.capture-server").strip()
        assert refused == "-ERR 'Permissions Violation for Publish to \"sinex.ingress.capture-server\"'", refused
  '';
}
