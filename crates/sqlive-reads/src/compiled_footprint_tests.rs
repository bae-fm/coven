use super::CompiledFootprint;
use crate::{SchemaProbe, StandInFunction};

const SCHEMA: &str = "
    CREATE TABLE releases (id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, year REAL);
    CREATE TABLE tracks (id TEXT NOT NULL PRIMARY KEY, release_id TEXT NOT NULL, title TEXT);
    CREATE VIEW titled AS SELECT id, title FROM releases WHERE title <> '';";

const TRACKS_OF: &str = "SELECT t.title FROM tracks AS t JOIN releases AS r ON r.id = t.release_id
     WHERE r.id = :release AND r.year < 1e999";

fn probe(schema: &str) -> SchemaProbe {
    let functions = [StandInFunction { name: "fold".into(), arguments: 1, deterministic: true }];
    SchemaProbe::open(&[schema.to_owned()], &functions, &[]).unwrap()
}

fn compiled(probe: &SchemaProbe, sql: &str) -> CompiledFootprint {
    probe.compiled_footprint(sql).unwrap().unwrap()
}

/// A footprint read back from its text narrows as the footprint built: its constants,
/// an infinity among them, its join and its parameter.
#[test]
fn a_footprint_read_back_from_its_text_narrows_as_it_did() {
    let probe = probe(SCHEMA);
    let footprint = compiled(&probe, TRACKS_OF);
    let decoded = CompiledFootprint::decode(&footprint.encode()).unwrap();
    assert_eq!(crate::ReadReport::of(&decoded), footprint.report());
    assert_eq!(
        footprint.report().to_string(),
        "releases at line 1, column 38: keyed by id\n\
         tracks at line 1, column 21: keyed by release_id"
    );
}

/// A compiled footprint says which tables and views its statement reads,
/// through a view too, and no other.
#[test]
fn a_compiled_footprint_names_what_its_statement_reads() {
    let probe = probe(SCHEMA);
    let titled = compiled(&probe, "SELECT title FROM titled WHERE id = :id");
    assert!(titled.reads("titled") && titled.reads("RELEASES"));
    assert!(!titled.reads("tracks"));
}

/// A statement sqlive can't analyze has no compiled footprint: neither one
/// whose shape keeps every table whole, nor one that counts every column of
/// the schema it was built against as read, as a view the parser can't read
/// makes it.
#[test]
fn a_statement_sqlive_cant_analyze_has_no_footprint() {
    let probe = probe(SCHEMA);
    let why = probe.compiled_footprint("SELECT title FROM tracks NATURAL JOIN releases").unwrap();
    assert_eq!(why.err().unwrap().why, "a NATURAL or RIGHT join");
    let unparsed = format!("{SCHEMA} CREATE VIEW unparsed AS SELECT id FROM releases /* open");
    let probe = SchemaProbe::open(&[unparsed], &[], &[]).unwrap();
    let why = probe.compiled_footprint("SELECT id FROM unparsed").unwrap().err().unwrap().why;
    assert!(why.contains("unparsed"), "{why}");
}
