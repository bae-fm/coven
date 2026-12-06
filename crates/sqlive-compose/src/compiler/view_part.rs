//! A crate's view part: a view for each of its fragments that reads no value
//! from outside, which the app runs in its schema after the view parts of the
//! crates it depends on (`SPEC.md`, section 10).

use sqlive_reads::{SchemaProbe, SqliteResult};

use super::error::Cause;
use super::model::CrateViews;
use super::{SchemaFingerprint, ViewPart};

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

    /// The crate's view part.
    pub(crate) fn into_part(self) -> ViewPart {
        ViewPart { sql: self.views.join("\n"), piece: self.piece }
    }
}

#[cfg(test)]
#[path = "view_part_tests.rs"]
mod tests;
