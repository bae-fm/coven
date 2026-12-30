//! The authorship evidence a snapshot carries (§9.6, D7.5, D9): each
//! write's signed header and roots, each audience part's leaf hashes, kept
//! leaves and proofs, what each raise's signer attested, and the migration
//! writes it named.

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
                signature BLOB NOT NULL CHECK(length(signature)=64),
                schema_version INTEGER NOT NULL,
                migration INTEGER NOT NULL CHECK(migration IN (0,1))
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
        // Files of one loaded snapshot can open different leaves of one part,
        // and their proofs can start with the same leaf. `file` tells the
        // proofs apart: the place among the files of the one it is from.
        $visit!(
            _coven_part_proofs,
            "
            CREATE TABLE _coven_part_proofs (
                write_id BLOB NOT NULL CHECK(length(write_id)=16),
                audience TEXT NOT NULL,
                file INTEGER NOT NULL,
                first INTEGER NOT NULL,
                proof BLOB NOT NULL,
                hashes BLOB NOT NULL CHECK(length(hashes)%32=0),
                PRIMARY KEY(write_id,audience,file,first)
            ) STRICT, WITHOUT ROWID;
        "
        );
        // What a leaf of a part is, while a snapshot can need to open it: a
        // row's listed creation, or a cell of a change that sets a cell of its
        // row or supplies its generation. Named as its write named it. The
        // write's own row of `_coven_writes` can go before its leaves do.
        $visit!(
            _coven_kept_leaves,
            "
            CREATE TABLE _coven_kept_leaves (
                write_id BLOB NOT NULL CHECK(length(write_id)=16),
                audience TEXT NOT NULL,
                table_name TEXT NOT NULL,
                key BLOB NOT NULL,
                position INTEGER NOT NULL,
                creation INTEGER NOT NULL CHECK(creation IN (0,1)),
                leaf BLOB NOT NULL,
                PRIMARY KEY(write_id,audience,table_name,key,position)
            ) STRICT, WITHOUT ROWID;
        "
        );
        // `file` is as in `_coven_part_proofs`.
        $visit!(
            _coven_attestations,
            "
            CREATE TABLE _coven_attestations (
                audience TEXT NOT NULL,
                device BLOB NOT NULL CHECK(length(device)=8),
                number BLOB NOT NULL CHECK(length(number)=8),
                file INTEGER NOT NULL,
                first INTEGER NOT NULL,
                version INTEGER NOT NULL,
                after INTEGER NOT NULL,
                key BLOB NOT NULL CHECK(length(key)=16),
                proof BLOB NOT NULL,
                hashes BLOB NOT NULL CHECK(length(hashes)%32=0),
                PRIMARY KEY(audience,device,number,file,first)
            ) STRICT, WITHOUT ROWID;
        "
        );
        // The migration writes that a kept attestation of an audience names,
        // whose headers stay in `_coven_write_evidence` for it.
        $visit!(
            _coven_attested_migrations,
            "
            CREATE TABLE _coven_attested_migrations (
                write_id BLOB NOT NULL CHECK(length(write_id)=16),
                audience TEXT NOT NULL,
                PRIMARY KEY(write_id,audience)
            ) STRICT, WITHOUT ROWID;
        "
        );
    };
}
