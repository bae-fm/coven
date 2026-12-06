//! A crate's view part: a view for each of its fragments that reads no value
//! from outside, which the app runs in its schema after the view parts of the
//! crates it depends on (`SPEC.md`, section 10).

use std::collections::BTreeSet;

use sqlive_reads::{SchemaProbe, SqliteResult};

use super::error::Cause;
use super::lex::{self, Kind};
use super::model::CrateViews;
use super::{SchemaFingerprint, Setup, ViewPart};

/// The view parts of the crates a crate depends on, at any depth, as their
/// manifests give them, each after those of the crates it depends on.
#[derive(Default)]
pub(crate) struct DependencyViews(Vec<CrateViews>);

impl DependencyViews {
    /// Add the view parts one manifest gives. Each manifest lists a crate's
    /// view part after those of the crates it depends on, so the first place
    /// a crate takes keeps that order. A crate whose view part an earlier
    /// manifest gave otherwise fails.
    pub(crate) fn add(&mut self, parts: Vec<CrateViews>) -> Result<(), Cause> {
        for part in parts {
            match self.0.iter().find(|held| held.crate_name == part.crate_name) {
                Some(held) if held.sql != part.sql => {
                    return Err(Cause::ViewPartsDiffer { crate_name: part.crate_name });
                }
                Some(_) => {}
                None => self.0.push(part),
            }
        }
        Ok(())
    }

    /// Run each view part on `probe`, in order.
    pub(crate) fn run(&self, probe: &mut SchemaProbe) -> Result<(), Cause> {
        for part in &self.0 {
            probe
                .run(&part.sql)
                .map_err(|error| Cause::ViewPart { crate_name: part.crate_name.clone(), error })?;
        }
        Ok(())
    }

    /// The view parts a crate's manifest lists: these, then the crate's own
    /// when it has views.
    pub(crate) fn with_own(self, crate_name: &str, own: &ViewPart) -> Vec<CrateViews> {
        let mut parts = self.0;
        if !own.sql.is_empty() {
            parts.push(CrateViews { crate_name: crate_name.to_owned(), sql: own.sql.clone() });
        }
        parts
    }
}

/// The views a crate's compile writes, in the order their fragments compile,
/// each after the views it names, and their piece of the fingerprint.
#[derive(Default)]
pub(crate) struct OwnViews {
    views: Vec<String>,
    piece: SchemaFingerprint,
}

impl OwnViews {
    /// Run `create`, a `CREATE VIEW` statement, on `probe`, so the fragments
    /// and statements compiled after it read the view, and keep it.
    pub(crate) fn run(&mut self, probe: &mut SchemaProbe, create: &str) -> SqliteResult<()> {
        let piece = probe.run(create)?;
        self.piece.merge(&piece).expect("each view is an entry no earlier view has");
        self.views.push(create.to_owned());
        Ok(())
    }

    /// The crate's view part, which calls the functions and collations of
    /// `setup` that its SQL names.
    pub(crate) fn into_part(self, setup: &Setup) -> ViewPart {
        let sql = self.views.join("\n");
        let (functions, collations) = setup_calls(setup, &sql);
        ViewPart { sql, piece: self.piece, functions, collations }
    }
}

/// The setup's functions that `sql` calls, and the collations it names, each
/// by the name the setup gives it, in the setup's order.
fn setup_calls(setup: &Setup, sql: &str) -> (Vec<String>, Vec<String>) {
    let tokens = lex::tokens(sql);
    let mut called = BTreeSet::new();
    let mut collated = BTreeSet::new();
    for (index, token) in tokens.iter().enumerate() {
        let next = tokens.get(index + 1);
        if token.kind == Kind::Word && next.is_some_and(|next| next.is_symbol(sql, '(')) {
            called.insert(token.text(sql).to_ascii_lowercase());
        }
        if token.is_word(sql, "collate") {
            collated.extend(next.and_then(|name| name.name(sql)));
        }
    }
    let functions = setup.functions.iter().map(|function| &function.name);
    let functions = functions.filter(|name| called.contains(&name.to_ascii_lowercase()));
    let collations = setup.collations.iter();
    let collations = collations.filter(|name| collated.contains(&name.to_ascii_lowercase()));
    (functions.cloned().collect(), collations.cloned().collect())
}

#[cfg(test)]
#[path = "view_part_tests.rs"]
mod tests;
