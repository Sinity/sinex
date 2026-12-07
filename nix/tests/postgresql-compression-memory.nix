# The compressor without the batch-bytes patch is a test control, never a
# deployment provider.
{ pkgs, postgres }:
let
  before = pkgs.postgresql_18.withPackages (p: [
    (p.timescaledb.overrideAttrs (old: {
      patches = (old.patches or [ ]) ++ [
        ../timescaledb-uuid-bounds.patch
        ../timescaledb-array-receive-memory.patch
      ];
    }))
  ]);
in
pkgs.runCommand "postgresql-compression-memory"
  {
    nativeBuildInputs = [
      postgres
      pkgs.python3
    ];
  }
  ''
    cd "$TMPDIR"
    python ${./postgresql-compression-memory.py} ${before}/bin ${postgres}/bin "$out"
  ''
