// SQLx reads the database during macro expansion. Cargo needs to rerun the
// build script, and compiler caches need a different rustc command line.
// The schema database name contains the declaration and PostgreSQL hash,
// unlike its temporary socket address. Never expose a URL in rustc flags.
pub(crate) fn track_schema() {
    println!("cargo:rerun-if-env-changed=SINEX_SCHEMA_IDENTITY");
    if let Ok(identity) = std::env::var("SINEX_SCHEMA_IDENTITY") {
        assert!(
            !identity.is_empty()
                && identity
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        );
        println!("cargo:rustc-cfg=sinex_schema=\"{identity}\"");
    } else {
        println!("cargo:rerun-if-env-changed=DATABASE_URL");
    }
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=../checked_queries.rs");
}
