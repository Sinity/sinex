# TimescaleDB's UUIDv7 chunk bounds are converted to milliseconds for chunk
# pruning. Keep that conversion conservative and keep the exact UUID row
# predicate. recheck: remove the patch once the pinned TimescaleDB source
# implements conservative UUID bounds and does not treat their lossy
# conversion as exact.
# Array receive temporaries belong to one element; the compressor owns copied
# bytes. Remove that patch once the pinned receiver bounds this memory itself.
# Compression frees each detoasted value once its bytes are copied, and with
# timescaledb.enable_compressor_batch_limit closes a batch at 64 MiB of one
# column's values, so a run of large payloads cannot hold gigabytes in one
# batch. Remove that patch once the pinned compressor bounds batches by bytes.

{
  postgresql,
  extensions ? (_: [ ]),
}:
postgresql.withPackages (
  p:
  [
    (p.timescaledb.overrideAttrs (old: {
      patches = (old.patches or [ ]) ++ [
        ./timescaledb-uuid-bounds.patch
        ./timescaledb-array-receive-memory.patch
        ./timescaledb-compression-batch-bytes.patch
      ];
    }))
  ]
  ++ extensions p
)
