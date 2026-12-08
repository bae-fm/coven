//! A record a compile writes beside its metadata file, for what reads the
//! crate later: the read rule's for the crates compiled after it
//! (`read_rule/records.rs`), and the unused-pub check's for the report after
//! the workspace's compiles (`unused_pub.rs`). cargo finds a crate's
//! metadata file where its last compile wrote it, so a record beside it is
//! that compile's.

use std::path::{Path, PathBuf};

use rustc_middle::ty::TyCtxt;
use rustc_session::config::{OutFileName, OutputType};

/// Writes `text` whole to the file `file_of` names beside the compile's
/// metadata file: a reader finds the last compile's record or this one,
/// never part of one. A record that can't be written stops the compile,
/// naming `check`, the check whose record it is.
pub(crate) fn write(tcx: TyCtxt<'_>, check: &str, file_of: impl Fn(&Path) -> PathBuf, text: &str) {
    let OutFileName::Real(metadata) = tcx.output_filenames(()).path(OutputType::Metadata) else {
        tcx.dcx().fatal(format!(
            "typed lints: {check} writes the crate's record beside its metadata file, and this \
             compile writes its metadata to the standard output"
        ));
    };
    let file = file_of(&metadata);
    let written = file.with_extension("toml.partial");
    if let Err(error) =
        std::fs::write(&written, text).and_then(|()| std::fs::rename(&written, &file))
    {
        tcx.dcx().fatal(format!(
            "typed lints: {check} could not write the crate's record {}: {error}",
            file.display()
        ));
    }
}
