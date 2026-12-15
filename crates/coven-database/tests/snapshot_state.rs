//! The state a snapshot records and a store restores.
use coven_database::test_support::contents;
use coven_database::test_support::records;
use coven_database::test_support::snapshots::{decode, frames, id, load_one};
use coven_database::test_support::TestStore;
use coven_database::test_support::{count, notes, sql};
use coven_format::loss::{LossCause, LossValues};
use coven_format::snapshot::{SnapshotEncoder, SnapshotRecord};
use coven_foundation::{clock::FixedClock, id_source::SequentialIds};
use coven_merge::Audience;
use std::{
    io::Cursor,
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};

async fn measured_load(
    source: &coven_database::StoreDatabase,
    target: &coven_database::StoreDatabase,
) -> usize {
    let before = target.inspect_writer(|_, call| call.merge_loads().values().sum::<usize>());
    coven_database::test_support::snapshots::assert_loaded_losses(source, target).await;
    target.inspect_writer(|_, call| call.merge_loads().values().sum::<usize>()) - before
}

#[tokio::test]
async fn active_loss_records_require_their_merge_history_and_removed_rows_can_return() {
    const SCHEMA: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title INTEGER NOT NULL,body INTEGER NOT NULL,CHECK(title<=body))";
    let ids = SequentialIds::new();
    let stores: Vec<_> = (0..6).map(|_| TestStore::with_ids(&ids)).collect();
    let mut databases = Vec::new();
    for (millis, store) in [1000, 2000, 3000, 4000, 2500, 4000].into_iter().zip(&stores) {
        databases.push(
            store
                .builder(
                    notes(),
                    vec![coven_database_transactions::Migration::addition(1, "bounds", SCHEMA)],
                )
                .clock(Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_millis(millis))))
                .open()
                .await
                .unwrap(),
        );
    }
    let [a, b, c, target, extra, larger_target] = databases.as_slice() else { unreachable!() };
    sql(a, "INSERT INTO notes VALUES('n',1,3)").await.unwrap();
    let initial = records(a)[0].clone();
    a.receive(initial.clone().into()).await.unwrap();
    for database in [b, c, extra] {
        database.receive(initial.clone().into()).await.unwrap();
    }
    sql(b, "UPDATE notes SET title=2,body=4").await.unwrap();
    sql(c, "UPDATE notes SET body=1").await.unwrap();
    let losing = records(b)[0].clone();
    for change in [losing.clone(), records(c)[0].clone()] {
        a.receive(change.into()).await.unwrap();
    }
    assert_eq!(count(a, "notes"), 0);
    assert_eq!(a.lost_values().await.unwrap().len(), 2);
    let snapshot = frames(a, Audience::Store).await;
    let (header, snapshot_records) = decode(&snapshot);
    let original = contents(target);
    for damage in 0..6 {
        let mut header = header.clone();
        let mut records = snapshot_records.clone();
        match damage {
            0 => {
                records.retain(|r| !matches!(r, SnapshotRecord::Merge(_)));
                header.counts[coven_format::snapshot::section::MERGE] -= 1;
            }
            1..=3 => {
                let loss = records
                    .iter_mut()
                    .find_map(|r| match r {
                        SnapshotRecord::Loss(loss)
                            if matches!(loss.values, LossValues::Cell { .. }) =>
                        {
                            Some(loss)
                        }
                        _ => None,
                    })
                    .unwrap();
                match damage {
                    1 => loss.generation = 3,
                    2 => loss.cause = LossCause::Write(losing.header.position),
                    3 => {
                        let LossValues::Cell { cell, .. } = &mut loss.values else {
                            unreachable!()
                        };
                        cell.write = initial.header.position;
                    }
                    _ => unreachable!(),
                }
            }
            4..=5 => {
                let loss = records
                    .iter_mut()
                    .find_map(|r| match r {
                        SnapshotRecord::Loss(loss) if matches!(loss.values, LossValues::Row(_)) => {
                            Some(loss)
                        }
                        _ => None,
                    })
                    .unwrap();
                if damage == 4 {
                    loss.generation = 3;
                } else {
                    let LossValues::Row(cells) = &mut loss.values else { unreachable!() };
                    cells.remove("title");
                }
            }
            _ => unreachable!(),
        }
        if damage == 1 {
            let index = records.iter().position(|r| matches!(r, SnapshotRecord::Loss(loss) if matches!(loss.values, LossValues::Cell { .. }))).unwrap();
            let cell = records.remove(index);
            let end = records
                .iter()
                .rposition(|r| matches!(r, SnapshotRecord::Loss(_)))
                .map_or(records.len(), |last| last + 1);
            records.insert(end, cell);
        }
        let (mut encoder, mut plaintext) = SnapshotEncoder::start(header).unwrap();
        for record in records {
            plaintext.extend(encoder.record(record).unwrap());
        }
        plaintext.extend(encoder.finish().unwrap());
        assert!(
            load_one(target, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(plaintext))
                .await
                .is_err(),
            "damage {damage}"
        );
        assert_eq!(contents(target), original, "damage {damage}");
    }
    let reads = measured_load(a, target).await;
    for change in [&initial, &losing, &records(c)[0]] {
        target.receive(change.clone().into()).await.unwrap();
    }

    sql(extra, "UPDATE notes SET body=2").await.unwrap();
    let additional = records(extra)[0].clone();
    a.receive(additional.clone().into()).await.unwrap();
    assert_eq!(a.lost_values().await.unwrap().len(), 3);
    assert_eq!(
        measured_load(a, larger_target).await,
        reads,
        "additional losses must not reload row history"
    );
    for change in [&initial, &losing, &records(c)[0]] {
        larger_target.receive(change.clone().into()).await.unwrap();
    }
    target.receive(additional.into()).await.unwrap();
    sql(c, "UPDATE notes SET body=5").await.unwrap();
    let restoring = records(c).pop().unwrap();
    for database in [a, target, larger_target] {
        database.receive(restoring.clone().into()).await.unwrap();
        assert_eq!(count(database, "notes"), 1);
    }
    assert!(a
        .lost_values()
        .await
        .unwrap()
        .iter()
        .all(|loss| matches!(loss.lost, coven_database_base::Lost::Cell(_))));
    coven_database::test_support::snapshots::assert_loaded_losses(a, target).await;
    for database in databases {
        database.close().await.unwrap();
    }
}

/// A snapshot's cell loss is kept only against a replacing write that had not
/// read the lost value's setter; one whose replacing write had read it is
/// refused, and nothing is loaded (§8.2).
#[tokio::test]
async fn a_cell_loss_whose_replacing_write_read_its_setter_is_refused() {
    const SCHEMA: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL)";
    let ids = SequentialIds::new();
    let stores: Vec<_> = (0..4).map(|_| TestStore::with_ids(&ids)).collect();
    let mut databases = Vec::new();
    for (millis, store) in [1000, 2000, 3000, 4000].into_iter().zip(&stores) {
        databases.push(
            store
                .builder(
                    notes(),
                    vec![coven_database_transactions::Migration::addition(1, "notes", SCHEMA)],
                )
                .clock(Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_millis(millis))))
                .open()
                .await
                .unwrap(),
        );
    }
    let [a, b, c, target] = databases.as_slice() else { unreachable!() };
    sql(a, "INSERT INTO notes VALUES('n','first')").await.unwrap();
    let initial = records(a)[0].clone();
    for database in [a, b, c] {
        database.receive(initial.clone().into()).await.unwrap();
    }
    sql(b, "UPDATE notes SET title='second'").await.unwrap();
    sql(c, "UPDATE notes SET title='third'").await.unwrap();
    for change in [records(b)[0].clone(), records(c)[0].clone()] {
        a.receive(change.into()).await.unwrap();
    }
    assert_eq!(a.lost_values().await.unwrap().len(), 1);

    let snapshot = frames(a, Audience::Store).await;
    let (header, snapshot_records) = decode(&snapshot);
    let load = |records: Vec<SnapshotRecord>| {
        let (mut encoder, mut plaintext) = SnapshotEncoder::start(header.clone()).unwrap();
        for record in records {
            plaintext.extend(encoder.record(record).unwrap());
        }
        plaintext.extend(encoder.finish().unwrap());
        load_one(target, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(plaintext))
    };
    let original = contents(target);

    // The same loss, but claiming the initial insert as the lost setter: the
    // replacing write read it.
    let mut forged = snapshot_records.clone();
    for record in &mut forged {
        if let SnapshotRecord::Loss(loss) = record {
            if let LossValues::Cell { cell, .. } = &mut loss.values {
                cell.write = initial.header.position;
            }
        }
    }
    assert!(load(forged).await.is_err());
    assert_eq!(contents(target), original);

    load(snapshot_records).await.unwrap();
    assert_eq!(target.lost_values().await.unwrap().len(), 1);
    for database in databases {
        database.close().await.unwrap();
    }
}
