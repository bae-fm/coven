//! The authorship evidence a snapshot carries (§9.6, D7.5, D9): each
//! write's signed header and roots, each audience part's leaves and proof,
//! and what each raise's signer attested.

macro_rules! coven_authorship_tables {
    ($visit:ident) => {
        $visit!(
            _coven_write_evidence,
            "
            CREATE TABLE _coven_write_evidence (
                write_id BLOB PRIMARY KEY NOT NULL CHECK(length(write_id)=16),
                prefix BLOB NOT NULL,
                header BLOB NOT NULL,
                roots BLOB NOT NULL CHECK(length(roots)%32=0),
                signature BLOB NOT NULL CHECK(length(signature)=64)
            ) STRICT, WITHOUT ROWID;
        "
        );
        $visit!(
            _coven_part_leaves,
            "
            CREATE TABLE _coven_part_leaves (
                write_id BLOB NOT NULL CHECK(length(write_id)=16),
                audience TEXT NOT NULL,
                hashes BLOB NOT NULL CHECK(length(hashes)%32=0),
                PRIMARY KEY(write_id,audience)
            ) STRICT, WITHOUT ROWID;
        "
        );
        $visit!(
            _coven_part_proofs,
            "
            CREATE TABLE _coven_part_proofs (
                write_id BLOB NOT NULL CHECK(length(write_id)=16),
                audience TEXT NOT NULL,
                first INTEGER NOT NULL,
                proof BLOB NOT NULL,
                hashes BLOB NOT NULL CHECK(length(hashes)%32=0),
                PRIMARY KEY(write_id,audience,first)
            ) STRICT, WITHOUT ROWID;
        "
        );
        $visit!(
            _coven_attestations,
            "
            CREATE TABLE _coven_attestations (
                audience TEXT NOT NULL,
                device BLOB NOT NULL CHECK(length(device)=8),
                number BLOB NOT NULL CHECK(length(number)=8),
                first INTEGER NOT NULL,
                version INTEGER NOT NULL,
                after INTEGER NOT NULL,
                key BLOB NOT NULL CHECK(length(key)=16),
                proof BLOB NOT NULL,
                hashes BLOB NOT NULL CHECK(length(hashes)%32=0),
                PRIMARY KEY(audience,device,number,first)
            ) STRICT, WITHOUT ROWID;
        "
        );
    };
}
