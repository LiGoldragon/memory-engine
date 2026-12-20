use std::sync::{Arc, Barrier};
use std::thread;

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use sema::{CopiesSnapshotTables, Schema, SchemaVersion, Sema, Table};
use sema_engine::{
    Assertion, DatabaseMarker, Engine, EngineOpen, EngineRecord, Error, FamilyName,
    IdentifiedAssertion, IdentifiedTableDescriptor, MemoryDefinition, MemoryVersion,
    OpensFinalizedImage, QueryPlan, RecordKey, SchemaHash, SnapshotIdentifier, TableDescriptor,
    TableName, TableReference,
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

impl MemoryDefinition for ExportRecord {
    fn memory_version() -> MemoryVersion {
        MemoryVersion::new(1)
    }

    fn schema_hash() -> SchemaHash {
        SchemaHash::for_label("export-record-v1")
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

fn handoff_descriptor() -> TableDescriptor<ExportRecord> {
    TableDescriptor::new(
        TableName::new("handoffs"),
        FamilyName::new("handoffs"),
        ExportRecord::schema_hash(),
    )
}

#[test]
fn finalized_export_first_commits_the_handoff_with_its_catalog_and_log() {
    let directory = TempDir::new().unwrap();
    let source_path = directory.path().join("source.sema");
    let export_path = directory.path().join("final.sema");
    let schema = SchemaVersion::new(1);
    let mut source = Engine::open(EngineOpen::new(&source_path, schema)).unwrap();
    let table = source.register_table(domain_descriptor()).unwrap();
    let source_row = ExportRecord::new("old", "retained");
    source
        .assert(Assertion::new(table, source_row.clone()))
        .unwrap();
    let cut = source.current_database_marker().unwrap();
    let prefix = source.commit_log().unwrap();
    assert_eq!(source.export(&export_path).unwrap(), cut.snapshot());

    let handoff = handoff_descriptor();
    let handoff_table = TableReference::<ExportRecord>::new(*handoff.name());
    let mark = ExportRecord::new("take-b", "authority");
    let (taken, receipt) = Engine::open_finalized_and_record(
        EngineOpen::new(&export_path, schema).with_family(&domain_descriptor()),
        cut,
        handoff,
        mark.clone(),
    )
    .unwrap();
    assert_eq!(receipt.commit_sequence(), cut.commit_sequence().next());
    assert_eq!(receipt.snapshot(), cut.snapshot().next());
    assert_eq!(receipt.operation_count(), 1);
    assert_eq!(
        taken
            .match_records(QueryPlan::all(table))
            .unwrap()
            .records(),
        &[source_row]
    );
    let log = taken.commit_log().unwrap();
    assert_eq!(&log[..prefix.len()], prefix.as_slice());
    assert_eq!(log.len(), prefix.len() + 1);
    let take = log.last().unwrap();
    assert_eq!(take.snapshot(), receipt.snapshot());
    assert_eq!(
        take.operations().head().table_name(),
        handoff_table.name().as_str()
    );
    assert_eq!(
        taken
            .match_records(QueryPlan::all(handoff_table))
            .unwrap()
            .records(),
        std::slice::from_ref(&mark)
    );
    assert_eq!(source.current_database_marker().unwrap(), cut);
    assert!(
        Engine::open(EngineOpen::new(&export_path, schema)).is_err(),
        "Take retains the exclusive writer"
    );
    drop(taken);

    let reopened = Engine::open(EngineOpen::new(&export_path, schema)).unwrap();
    assert_eq!(reopened.commit_log().unwrap(), log);
    assert_eq!(
        reopened
            .match_records(QueryPlan::all(handoff_table))
            .unwrap()
            .records(),
        std::slice::from_ref(&mark)
    );
    let next_export = directory.path().join("next.sema");
    let newer_cut = reopened.current_database_marker().unwrap();
    reopened.export(&next_export).unwrap();
    let next = ExportRecord::new("take-c", "authority");
    let (third, third_receipt) = Engine::open_finalized_and_record(
        EngineOpen::new(&next_export, schema),
        newer_cut,
        handoff_descriptor(),
        next.clone(),
    )
    .unwrap();
    assert_eq!(third_receipt.snapshot(), newer_cut.snapshot().next());
    assert_eq!(
        third
            .match_records(QueryPlan::all(handoff_table))
            .unwrap()
            .records(),
        &[mark, next]
    );
}

#[test]
fn refused_finalized_open_does_not_create_or_register_anything() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("source.sema");
    let schema = SchemaVersion::new(1);
    let request = || EngineOpen::new(&path, schema);
    let mark = || ExportRecord::new("take", "never");
    assert!(
        Engine::open_finalized_and_record(
            request(),
            DatabaseMarker::genesis(),
            handoff_descriptor(),
            mark()
        )
        .is_err()
    );
    assert!(!path.exists());

    let mut source = Engine::open(request()).unwrap();
    let domain = source.register_table(domain_descriptor()).unwrap();
    source
        .assert(Assertion::new(
            domain,
            ExportRecord::new("row", "unchanged"),
        ))
        .unwrap();
    let cut = source.current_database_marker().unwrap();
    let log = source.commit_log().unwrap();
    let tables = source.list_tables();
    drop(source);

    assert!(matches!(
        Engine::open_finalized_and_record(
            request(), DatabaseMarker::genesis(), handoff_descriptor(), mark()
        ),
        Err(Error::FinalizedImageMarkerMismatch { found, .. }) if found == cut
    ));
    assert!(matches!(
        Engine::open_finalized_and_record(
            request().with_family(&handoff_descriptor()),
            cut,
            handoff_descriptor(),
            mark()
        ),
        Err(Error::TableNotRegistered { .. })
    ));
    let reopened = Engine::open(request()).unwrap();
    assert_eq!(reopened.list_tables(), tables);
    assert_eq!(reopened.commit_log().unwrap(), log);
}

#[test]
fn finalized_writer_does_not_commit_until_the_callers_atomic_plan() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("source.sema");
    let schema = SchemaVersion::new(1);
    let request = || {
        EngineOpen::new(&path, schema)
            .with_family(&domain_descriptor())
            .with_family(&handoff_descriptor())
    };
    let mut old = Engine::open(request()).unwrap();
    let routes = old.register_table(domain_descriptor()).unwrap();
    let takes = old.register_table(handoff_descriptor()).unwrap();
    old.assert(Assertion::new(routes, ExportRecord::new("peer", "old")))
        .unwrap();
    let cut = old.current_database_marker().unwrap();
    let before = old.commit_log().unwrap();
    drop(old);

    let writer = Engine::open_finalized(request(), cut).unwrap();
    assert_eq!(writer.current_database_marker().unwrap(), cut);
    assert_eq!(writer.commit_log().unwrap(), before);
    assert!(Engine::open_finalized(request(), cut).is_err());

    let route = ExportRecord::new("peer", "new");
    let take = ExportRecord::new("take", "new");
    let receipt = writer
        .commit_atomic(
            writer
                .begin_atomic_commit()
                .assert(takes, take.clone())
                .mutate(routes, route.clone()),
        )
        .unwrap();
    assert_eq!(receipt.commit_sequence(), cut.commit_sequence().next());
    assert_eq!(receipt.snapshot(), cut.snapshot().next());
    assert_eq!(receipt.operation_count(), 2);
    let after = writer.commit_log().unwrap();
    assert_eq!(after.len(), before.len() + 1);
    assert_eq!(&after[..before.len()], before.as_slice());
    drop(writer);

    let reopened = Engine::open_finalized(
        request(),
        DatabaseMarker::new(receipt.commit_sequence(), receipt.snapshot()),
    )
    .unwrap();
    assert_eq!(
        reopened
            .match_records(QueryPlan::all(routes))
            .unwrap()
            .records(),
        &[route]
    );
    assert_eq!(
        reopened
            .match_records(QueryPlan::all(takes))
            .unwrap()
            .records(),
        &[take]
    );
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
