//! What the driver's tests share: compiling a fixture crate with the driver,
//! as cargo runs it. The tests of a lint's findings compare them with the
//! fixture's marks (`findings/mod.rs`).

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

/// The driver as cargo runs it on the workspace's crates: through its
/// wrapper, which has rustc write each function's MIR into the metadata.
const DRIVER: &str = env!("CARGO_BIN_EXE_typed-lints-rustc");
pub const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");

/// A fixture crate: its source, under `tests/fixtures`, and the folder the
/// driver takes for the crate's own (`CARGO_MANIFEST_DIR`), where the lints
/// look for the workspace's policy file.
pub struct Fixture<'a> {
    pub source: &'a str,
    pub crate_name: &'a str,
    pub manifest_dir: &'a str,
}

impl Fixture<'_> {
    fn source_path(&self) -> PathBuf {
        Path::new(FIXTURES).join(self.source)
    }

    /// The arguments of a compile of the crate as a library, with `extra`
    /// arguments, as cargo hands them to rustc.
    pub fn arguments(
        &self,
        out_dir: &Path,
        extra: impl IntoIterator<Item = impl AsRef<OsStr>>,
    ) -> Vec<OsString> {
        let mut arguments = ["--edition=2021", "--crate-type=lib", "--error-format=json"]
            .into_iter()
            .chain(["--crate-name", self.crate_name, "--out-dir"])
            .map(OsString::from)
            .collect::<Vec<_>>();
        arguments.push(out_dir.into());
        arguments.push(self.source_path().into());
        arguments.extend(extra.into_iter().map(|argument| argument.as_ref().to_owned()));
        arguments
    }

    /// Runs the driver with `arguments` after `rustc`, as cargo runs a
    /// workspace wrapper (`<driver> rustc <args>`).
    pub fn run_with(&self, arguments: impl IntoIterator<Item = impl AsRef<OsStr>>) -> Output {
        self.run_with_env(arguments, &[])
    }

    /// Runs the driver as `run_with` does, with the environment variables
    /// `env` set.
    fn run_with_env(
        &self,
        arguments: impl IntoIterator<Item = impl AsRef<OsStr>>,
        env: &[(&str, &OsStr)],
    ) -> Output {
        Command::new(DRIVER)
            .arg("rustc")
            .args(arguments)
            .env("CARGO_MANIFEST_DIR", Path::new(FIXTURES).join(self.manifest_dir))
            .envs(env.iter().copied())
            .output()
            .expect("the driver runs")
    }

    /// Runs the driver on the crate as a library, with `extra` arguments.
    pub fn run(
        &self,
        out_dir: &Path,
        extra: impl IntoIterator<Item = impl AsRef<OsStr>>,
    ) -> Output {
        self.run_with(self.arguments(out_dir, extra))
    }

    /// The diagnostics of a compile that succeeds, one JSON object per line.
    pub fn compile(
        &self,
        out_dir: &Path,
        extra: impl IntoIterator<Item = impl AsRef<OsStr>>,
    ) -> String {
        Self::succeeded(self.crate_name, self.run(out_dir, extra))
    }

    /// The diagnostics of a compile that succeeds, as `compile` gives them,
    /// with the environment variables `env` set.
    #[allow(dead_code, reason = "each test file compiles this module, and few set variables")]
    pub fn compile_with_env(
        &self,
        out_dir: &Path,
        extra: impl IntoIterator<Item = impl AsRef<OsStr>>,
        env: &[(&str, &OsStr)],
    ) -> String {
        Self::succeeded(self.crate_name, self.run_with_env(self.arguments(out_dir, extra), env))
    }

    /// The diagnostics of the compile of the crate `crate_name` that wrote
    /// `output`, which must have succeeded.
    fn succeeded(crate_name: &str, output: Output) -> String {
        let diagnostics = String::from_utf8(output.stderr).expect("rustc writes UTF-8");
        assert!(output.status.success(), "{crate_name} did not compile:\n{diagnostics}");
        diagnostics
    }
}

/// A folder of the test's own for the compiled fixtures.
pub fn out_dir(name: &str) -> PathBuf {
    let out_dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    std::fs::create_dir_all(&out_dir).expect("the test's folder is made");
    out_dir
}

/// The arguments that let a fixture use the library `name` compiled into
/// `out_dir`.
pub fn extern_library(name: &str, out_dir: &Path) -> Vec<String> {
    vec![
        "--extern".to_string(),
        format!("{name}={}", out_dir.join(format!("lib{name}.rlib")).display()),
        "-L".to_string(),
        out_dir.to_str().expect("a UTF-8 path").to_string(),
    ]
}
