use super::*;

#[devkit::test]
fn equal_counts_do_not_prove_a_restored_population() {
    let work = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::start(
        &work.path().join("pg"),
        true,
        &["shared_buffers=16MB".into()],
    )
    .unwrap();
    cluster
        .psql(
            "CREATE SCHEMA core;
        CREATE TABLE core.events(commit_seq bigint,id int,event_type text,payload jsonb);
        INSERT INTO core.events VALUES (1,5,'journal.entry','1'),(2,6,'journal.entry','2')",
        )
        .unwrap();
    let original = population(&cluster).unwrap();
    cluster
        .psql("UPDATE core.events SET commit_seq=3-commit_seq")
        .unwrap();
    assert_ne!(population(&cluster).unwrap(), original);
    cluster
        .psql("UPDATE core.events SET commit_seq=3-commit_seq,payload='3'")
        .unwrap();
    assert_ne!(population(&cluster).unwrap(), original);
    cluster.stop().unwrap();
}
