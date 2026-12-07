use std::sync::{Arc, Barrier};
use std::thread;

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use sema::{CopiesSnapshotTables, Schema, SchemaVersion, Sema, Table};
use sema_engine::{
    Assertion, Engine, EngineOpen, EngineRecord, Error, FamilyName, IdentifiedAssertion,
    IdentifiedTableDescriptor, RecordKey, SchemaHash, SnapshotIdentifier, TableDescriptor,
    TableName,
};
use tempfile::TempDir;

#[derive(Archive, RkyvSerialize, RkyvDeserialize, Debug, Clone, PartialEq, Eq)]
#[rkyv(derive(Debug))]
struct ExportRecord {
    key: String,
    value: String,
}

impl ExportRecord {
    fn new(key: &str, value: &str) -> Self {
        Self {
            key: key.to_owned(),
            value: value.to_owned(),
        }
    }
}

impl EngineRecord for ExportRecord {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.key.clone())
    }
}

fn domain_descriptor() -> TableDescriptor<ExportRecord> {
    TableDescriptor::new(
        TableName::new("export_domain"),
        FamilyName::new("export-domain"),
        SchemaHash::for_label("export-domain-v1"),
    )
}

fn identified_descriptor() -> IdentifiedTableDescriptor<ExportRecord> {
    IdentifiedTableDescriptor::new(
        TableName::new("export_identified"),
        FamilyName::new("export-identified"),
        SchemaHash::for_label("export-identified-v1"),
    )
}

#[test]
fn export_copies_mixed_physical_types_and_refuses_destination_collision() {
    let directory = TempDir::new().expect("temporary directory");
    let source_path = directory.path().join("source.sema");
    let destination_path = directory.path().join("copy.sema");

    let storage = Sema::open_with_schema(
        &source_path,
        &Schema {
            version: SchemaVersion::new(1),
        },
    )
    .expect("source opens");
    let bytes32 = Table::<&'static [u8; 32], ExportRecord>::new("export_bytes32");
    storage
        .write(|transaction| {
            bytes32.insert(transaction, &[7; 32], &ExportRecord::new("bytes", "raw"))?;
            Ok(())
        })
        .expect("bytes32 table writes");
    drop(storage);

    let mut source =
        Engine::open(EngineOpen::new(&source_path, SchemaVersion::new(1))).expect("engine opens");
    let domain = source
        .register_table(domain_descriptor())
        .expect("domain table registers");
    let identified = source
        .register_identified_table(identified_descriptor())
        .expect("identified table registers");
    source
        .assert(Assertion::new(domain, ExportRecord::new("domain", "one")))
        .expect("domain row writes");
    source
        .assert_identified(IdentifiedAssertion::new(
            identified,
            ExportRecord::new("identified", "two"),
        ))
        .expect("identified row writes");

    let snapshot = source.export(&destination_path).expect("export succeeds");
    assert_eq!(snapshot, SnapshotIdentifier::new(2));
    source
        .assert(Assertion::new(domain, ExportRecord::new("after", "three")))
        .expect("source remains writable");

    let mut copied = Engine::open(EngineOpen::new(&destination_path, SchemaVersion::new(1)))
        .expect("copy opens independently");
    let copied_domain = copied
        .register_table(domain_descriptor())
        .expect("copied domain table registers");
    let copied_rows = copied
        .match_records(sema_engine::QueryPlan::all(copied_domain))
        .expect("copied rows read");
    assert_eq!(copied_rows.records(), &[ExportRecord::new("domain", "one")]);

    assert!(matches!(
        source.export(&destination_path),
        Err(Error::ExportDestinationExists { .. })
    ));
}

#[test]
fn export_rejects_unknown_normal_table_without_publishing_destination() {
    let directory = TempDir::new().expect("temporary directory");
    let source_path = directory.path().join("source.sema");
    let destination_path = directory.path().join("copy.sema");
    let storage = Sema::open_with_schema(
        &source_path,
        &Schema {
            version: SchemaVersion::new(1),
        },
    )
    .expect("source opens");
    let unknown = Table::<u128, ExportRecord>::new("future_unknown_key_kind");
    storage
        .write(|transaction| {
            unknown.insert(transaction, 17, &ExportRecord::new("future", "row"))?;
            Ok(())
        })
        .expect("unknown table writes");
    drop(storage);

    let source =
        Engine::open(EngineOpen::new(&source_path, SchemaVersion::new(1))).expect("engine opens");
    let error = source
        .export(&destination_path)
        .expect_err("unknown kind refuses");
    assert!(matches!(
        error,
        Error::Sema(sema::Error::UnsupportedExportTable { .. })
    ));
    assert!(!destination_path.exists(), "failed export never publishes");
}

#[test]
fn export_source_writes_can_commit_while_snapshot_is_held() {
    let directory = TempDir::new().expect("temporary directory");
    let source_path = directory.path().join("source.sema");
    let destination_path = directory.path().join("copy.sema");
    let source = Arc::new(
        Sema::open_with_schema(
            &source_path,
            &Schema {
                version: SchemaVersion::new(1),
            },
        )
        .expect("source opens"),
    );
    let rows = Table::<String, ExportRecord>::new("concurrent_rows");
    source
        .write(|transaction| {
            rows.insert(
                transaction,
                "before".to_owned(),
                &ExportRecord::new("before", "row"),
            )?;
            Ok(())
        })
        .expect("seed writes");

    let barrier = Arc::new(Barrier::new(2));
    let writer_source = Arc::clone(&source);
    let writer_barrier = Arc::clone(&barrier);
    let writer = thread::spawn(move || {
        writer_barrier.wait();
        writer_source
            .write(|transaction| {
                Table::<String, ExportRecord>::new("concurrent_rows").insert(
                    transaction,
                    "during".to_owned(),
                    &ExportRecord::new("during", "row"),
                )?;
                Ok(())
            })
            .expect("concurrent writer commits");
    });

    let copied = Sema::open_with_schema(
        &destination_path,
        &Schema {
            version: SchemaVersion::new(1),
        },
    )
    .expect("target opens");
    source
        .read(|snapshot| {
            barrier.wait();
            writer
                .join()
                .expect("writer commits with source snapshot still open");
            copied.write(|target| snapshot.copy_tables_to(target))
        })
        .expect("copy succeeds");
    assert_eq!(
        copied.read(|read| rows.iter(read)).expect("target reads"),
        vec![("before".to_owned(), ExportRecord::new("before", "row"))]
    );
    let observed = source
        .read(|transaction| Table::<String, ExportRecord>::new("concurrent_rows").iter(transaction))
        .expect("source reads after concurrent write");
    assert_eq!(observed.len(), 2);
}
