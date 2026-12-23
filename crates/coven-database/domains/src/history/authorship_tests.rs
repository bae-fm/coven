use super::*;
use coven_database_base::DbError;
use coven_merge::RowId;

/// The key every part's leaves are keyed with.
fn store_key() -> coven_crypto::StoreKey {
    coven_crypto::StoreKey::from_bytes(
        coven_foundation::id_source::KeyId(uuid::Uuid::from_bytes([1; 16])),
        [17; 32],
    )
}

fn row() -> RowId {
    coven_merge::RowId {
        table: "rows".into(),
        key: coven_format::key::encode_key(&[coven_format::value::Value::Text("0".into())])
            .unwrap(),
        audience: coven_merge::Audience::Store,
    }
}

/// The storage model's `prune` over `neededLeaves`, as `authorshipRunner` computes it.
fn lean_proof(runner: &std::ffi::OsStr, input: serde_json::Value) -> serde_json::Value {
    use std::io::Write as _;
    let mut child = std::process::Command::new(runner)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("start Lean authorship runner");
    child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "Lean input {input}");
    serde_json::from_slice(&output.stdout).unwrap()
}

fn rust_proof(proof: &Multiproof) -> serde_json::Value {
    serde_json::json!({
        "opened": proof.revealed.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
        "hashes": proof.hidden.len(),
    })
}

/// Every tree size and many keep sets: the multiproof opens exactly the kept
/// positions with the model's minimal hash count (`multiproof_minimal`).
#[test]
#[ignore = "requires COVEN_AUTHORSHIP_LEAN; lean_differential_test supplies the storage runner"]
fn multiproofs_match_the_storage_model() {
    let runner = std::env::var_os("COVEN_AUTHORSHIP_LEAN").expect("built authorshipRunner");
    let hasher = store_key().derive().authorship_hasher();
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    for count in 1..40u64 {
        let leaves: Vec<_> =
            (0..count).map(|generation| Leaf::Deletion { row: row(), generation }).collect();
        for _ in 0..6 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let keep = |generation: u64| state >> (generation % 64) & 1 == 1;
            let proof = Multiproof::prove(
                &hasher,
                &leaves,
                |leaf| matches!(leaf, Leaf::Deletion { generation, .. } if keep(*generation) || generation % 2 == 0),
            )
            .unwrap();
            let (_, hashes) = proof.root_with_leaf_hashes(&hasher).unwrap();
            let retained: Vec<_> = proof.revealed.iter().map(|(i, _)| keep(*i)).collect();
            let proof = proof.retain_opened(&hashes, &retained);
            let input = serde_json::json!({
                "leaves": (0..count).map(|g| serde_json::json!({"kind": "deletion", "key": 0, "generation": g})).collect::<Vec<_>>(),
                "creations": [], "cells": [],
                "deletions": (0..count).filter(|g| keep(*g)).map(|g| [0, g]).collect::<Vec<_>>(),
            });
            assert_eq!(rust_proof(&proof), lean_proof(&runner, input), "{count} leaves");
        }
    }
}

/// A stored list of hashes is whole 32-byte hashes; a remainder is a stored
/// fact that doesn't decode (§19.3), never dropped.
#[test]
fn a_stored_hash_list_with_a_remainder_is_damaged_database() {
    let hashes = [[1; 32], [2; 32]];
    assert_eq!(hash_list(&hash_bytes(&hashes)).unwrap(), hashes);
    assert!(hash_list(&[]).unwrap().is_empty());
    assert!(matches!(hash_list(&[0; 33]), Err(DbError::DamagedDatabase)));
}
