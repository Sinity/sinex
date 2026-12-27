{
  description = "Sinex: a record of one person's digital life";
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  inputs.crane.url = "github:ipetkov/crane/eb35abda9f232cc6610b1d1e3200d15c49b7ac54";
  inputs.rust-overlay = {
    url = "github:oxalica/rust-overlay/4748ec2f5ed4a881474ed4c98aa71a5308cdac8d";
    inputs.nixpkgs.follows = "nixpkgs";
  };
  inputs.common = {
    url = "github:Sinity/polylogue-sinex-common";
    flake = false;
  };
  outputs =
    {
      self,
      common,
      nixpkgs,
      crane,
      rust-overlay,
    }:
    let
      system = "x86_64-linux";
      pkgs = import nixpkgs {
        inherit system;
        overlays = [ rust-overlay.overlays.default ];
        config.allowUnfreePredicate = pkg: builtins.elem (pkgs.lib.getName pkg) [ "timescaledb" ];
      };
      toolchain = pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml;
      postgres = import ./nix/postgresql.nix {
        postgresql = pkgs.postgresql_18;
        extensions = p: [ p.pgvector ];
      };
      build = import ./nix/build.nix {
        inherit
          pkgs
          crane
          toolchain
          postgres
          ;
        source = self.outPath;
        revision = "${
          builtins.substring 0 40 (
            self.rev or self.dirtyRev or (throw "Sinex requires a Git source revision")
          )
        };dirty=${if self ? rev then "false" else "true"}";
      };
      package = build.package;
      shells = import (common + "/dev/mkRustDevShell.nix") {
        inherit pkgs toolchain;
        packages = [
          pkgs.nix
          pkgs.dbus
          pkgs.util-linux
          postgres
          pkgs.nats-server
          pkgs.python3
          pkgs.poppler-utils
          pkgs.cargo-hakari
        ];
        environment.SINEX_BUILD = "0000000000000000000000000000000000000000;dirty=true";
      };
    in
    {
      packages.${system} = {
        default = package;
        sinex-dependencies = build.dependencies;
        sinexd = package;
        sinexctl = package;
        postgresql = postgres;
        restic = pkgs.callPackage ./nix/restic.nix { };
      };
      nixosModules.default = import ./nix/module.nix self;
      # VM tests: the deployed stack, a satellite capture node, the restore
      # drill. Built on demand, not by `package`.
      checks.${system} = {
        inherit (shells) compiler-cache;
        postgresql-uuid-bounds = import ./nix/tests/postgresql-uuid-bounds.nix { inherit pkgs postgres; };
        postgresql-array-receive = import ./nix/tests/postgresql-array-receive.nix {
          inherit pkgs postgres;
        };
        postgresql-compression = import ./nix/tests/postgresql-compression.nix {
          inherit pkgs postgres;
        };
        module = import ./nix/tests/module.nix self pkgs;
        vm-stack = pkgs.testers.runNixOSTest (import ./nix/tests/stack.nix self);
        vm-topology = pkgs.testers.runNixOSTest (import ./nix/tests/topology.nix self);
        vm-restore = pkgs.testers.runNixOSTest (import ./nix/tests/restore.nix self);
      };
      devShells.${system} = { inherit (shells) default format; };
    };
}
