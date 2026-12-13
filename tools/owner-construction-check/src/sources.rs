//! Reading the workspace: every member the workspace manifest lists, each
//! Rust file under it parsed and tagged with its package, each SQL file under
//! it, every member manifest, and the workspace manifest's dependency table.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use crate::crate_dependencies::{dependency_entries, dependency_package};
use crate::module_sources::mark_test_modules;
use crate::syntax::{is_in_test_directory, RustFile};

pub(crate) struct Workspace {
    pub(crate) files: Vec<RustFile>,
    pub(crate) sql_files: Vec<SqlFile>,
    pub(crate) manifests: Vec<Manifest>,
    /// The workspace manifest's `[workspace.dependencies]`.
    pub(crate) workspace_dependencies: toml::Table,
}

/// A `.sql` file under a member, such as the tables and triggers a domain
/// keeps beside its code, which the member's code includes as text.
#[derive(Clone)]
pub(crate) struct SqlFile {
    /// Relative to the workspace root, with `/` separators.
    pub(crate) relative_path: String,
    /// The directory of the workspace member that holds the file, relative to
    /// the workspace root and ending in `/`.
    pub(crate) package_root: String,
    /// That member's package name.
    pub(crate) package: String,
    pub(crate) text: String,
}

impl SqlFile {
    /// A file under its member's own `tests/` or `examples/` directory, as
    /// a Rust file there is (`RustFile::is_in_test_directory`).
    pub(crate) fn is_test_source(&self) -> bool {
        is_in_test_directory(&self.relative_path, &self.package_root)
    }
}

pub(crate) struct Manifest {
    /// Relative to the workspace root, with `/` separators.
    pub(crate) relative_path: String,
    pub(crate) table: toml::Table,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum LoadError {
    #[error("read {}: {source}", path.display())]
    ReadFile {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("parse {}: {source}", path.display())]
    ParseFile {
        path: PathBuf,
        #[source]
        source: syn::Error,
    },
    #[error("parse {}: {source}", path.display())]
    ParseManifest {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("relativize {} against {}: {source}", path.display(), root.display())]
    Relativize {
        path: PathBuf,
        root: PathBuf,
        #[source]
        source: std::path::StripPrefixError,
    },
    #[error("read directory {}: {source}", path.display())]
    ReadDirectory {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("read directory entry in {}: {source}", path.display())]
    ReadDirectoryEntry {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("{} has no [workspace] table", path.display())]
    NotAWorkspace { path: PathBuf },
    #[error("{}: workspace members are listed by directory, without globs: {member}", path.display())]
    MemberPattern { path: PathBuf, member: String },
    #[error("{} has no [package] name", path.display())]
    UnnamedPackage { path: PathBuf },
    #[error("{}: the member at the workspace root must be its only member", path.display())]
    RootMemberAmongOthers { path: PathBuf },
    #[error("{} has no Cargo.toml", path.display())]
    MissingManifest { path: PathBuf },
    #[error("{} is a crate outside the workspace inside one of its members", path.display())]
    CrateInsideMember { path: PathBuf },
}

/// The workspace at `root`. `library_names` holds the policy's dependencies
/// whose library is not named after their package (`Policy::library_names`),
/// and `test_support_features` the Cargo features only tests turn on
/// (`Policy::test_support_features`).
pub(crate) fn load(
    root: &Path,
    library_names: &BTreeMap<String, String>,
    test_support_features: &[String],
) -> Result<Workspace, LoadError> {
    let workspace_manifest = root.join("Cargo.toml");
    let Some(toml::Value::Table(mut workspace_table)) =
        parse_manifest(&workspace_manifest)?.remove("workspace")
    else {
        return Err(LoadError::NotAWorkspace { path: workspace_manifest });
    };
    let members = match workspace_table.remove("members") {
        Some(toml::Value::Array(members)) => members
            .into_iter()
            .map(|member| match member {
                toml::Value::String(member)
                    if !member.contains(['*', '?', '[']) && !member.is_empty() =>
                {
                    Ok(member.trim_end_matches('/').to_string())
                }
                member => Err(LoadError::MemberPattern {
                    path: workspace_manifest.clone(),
                    member: member.to_string(),
                }),
            })
            .collect::<Result<Vec<_>, _>>()?,
        _ => Vec::new(),
    };
    if members.len() > 1 && members.iter().any(|member| member == ".") {
        return Err(LoadError::RootMemberAmongOthers { path: workspace_manifest });
    }
    let workspace_dependencies = match workspace_table.remove("dependencies") {
        Some(toml::Value::Table(dependencies)) => dependencies,
        _ => toml::Table::new(),
    };
    let mut paths = Paths::default();
    // A member may lie inside another's directory. Its files are its own, so
    // the walk of the outer one passes it over.
    let member_directories =
        members.iter().map(|member| root.join(member)).collect::<BTreeSet<_>>();
    for member in &member_directories {
        collect_paths(member, &member_directories, &mut paths)?;
    }
    let Paths { rust: mut rust_paths, sql: mut sql_paths, manifests: mut manifest_paths } = paths;
    rust_paths.sort();
    sql_paths.sort();
    manifest_paths.sort();
    if let Some(path) = manifest_paths
        .iter()
        .find(|path| !members.iter().any(|member| **path == root.join(member).join("Cargo.toml")))
    {
        return Err(LoadError::CrateInsideMember { path: path.clone() });
    }
    let manifests = manifest_paths
        .into_iter()
        .map(|path| {
            Ok(Manifest { relative_path: relative(root, &path)?, table: parse_manifest(&path)? })
        })
        .collect::<Result<Vec<_>, LoadError>>()?;
    let mut workspace =
        Workspace { files: Vec::new(), sql_files: Vec::new(), manifests, workspace_dependencies };
    let mut packages = Vec::new();
    for member in &members {
        let relative_path = format!("{member}/Cargo.toml");
        let manifest = workspace
            .manifests
            .iter()
            .find(|manifest| manifest.relative_path == relative_path)
            .ok_or_else(|| LoadError::MissingManifest { path: root.join(&relative_path) })?;
        let name = manifest
            .package_name()
            .ok_or_else(|| LoadError::UnnamedPackage { path: root.join(&relative_path) })?;
        let names = dependency_entries(&manifest.table)
            .into_iter()
            .map(|(name, entry)| {
                let package = dependency_package(&workspace, name, entry);
                // A renamed dependency goes by its key; any other by its
                // package's library name.
                let source_name = if package != *name {
                    name.replace('-', "_")
                } else {
                    library_name(&package, library_names)
                };
                (source_name, package.replace('-', "_"))
            })
            .collect::<BTreeMap<_, _>>();
        packages.push((format!("{member}/"), name, names));
    }
    workspace.files = rust_paths
        .into_iter()
        .map(|path| {
            let relative_path = relative(root, &path)?;
            let (package_root, package, extern_crates) = member_of(&packages, &relative_path);
            let source = read(&path)?;
            let syntax = syn::parse_file(&source)
                .map_err(|source| LoadError::ParseFile { path: path.clone(), source })?;
            Ok(RustFile {
                relative_path,
                package_root: package_root.clone(),
                package: package.clone(),
                syntax,
                lines: source.lines().count(),
                extern_crates: extern_crates.clone(),
                test_module: false,
            })
        })
        .collect::<Result<Vec<_>, LoadError>>()?;
    workspace.sql_files = sql_paths
        .into_iter()
        .map(|path| {
            let relative_path = relative(root, &path)?;
            let (package_root, package, _) = member_of(&packages, &relative_path);
            Ok(SqlFile {
                relative_path,
                package_root: package_root.clone(),
                package: package.clone(),
                text: read(&path)?,
            })
        })
        .collect::<Result<Vec<_>, LoadError>>()?;
    mark_test_modules(&mut workspace.files, test_support_features);
    Ok(workspace)
}

/// A member's root directory, package name and dependency names.
type Package = (String, String, BTreeMap<String, String>);

/// The directory of the innermost member that holds `path`: the longest of
/// the members' directories, `roots`, that it starts with.
pub(crate) fn innermost_root<'a>(
    roots: impl Iterator<Item = &'a str>,
    path: &str,
) -> Option<&'a str> {
    roots.filter(|root| path.starts_with(root)).max_by_key(|root| root.len())
}

/// The member a file belongs to.
fn member_of<'a>(packages: &'a [Package], relative_path: &str) -> &'a Package {
    let roots = packages.iter().map(|(package_root, _, _)| package_root.as_str());
    innermost_root(roots, relative_path)
        .and_then(|root| packages.iter().find(|(package_root, _, _)| package_root == root))
        .expect("every source lies under the member it was collected from")
}

impl Manifest {
    pub(crate) fn package_name(&self) -> Option<String> {
        self.table.get("package")?.get("name")?.as_str().map(str::to_string)
    }
}

/// The name source code gives a package's library: the policy's row for it,
/// else the package's name with `-` as `_`, as Cargo names it by default.
fn library_name(package: &str, library_names: &BTreeMap<String, String>) -> String {
    library_names.get(package).cloned().unwrap_or_else(|| package.replace('-', "_"))
}

fn read(path: &Path) -> Result<String, LoadError> {
    std::fs::read_to_string(path)
        .map_err(|source| LoadError::ReadFile { path: path.to_path_buf(), source })
}

fn parse_manifest(path: &Path) -> Result<toml::Table, LoadError> {
    read(path)?
        .parse::<toml::Table>()
        .map_err(|source| LoadError::ParseManifest { path: path.to_path_buf(), source })
}

fn relative(root: &Path, path: &Path) -> Result<String, LoadError> {
    Ok(path
        .strip_prefix(root)
        .map_err(|source| LoadError::Relativize {
            path: path.to_path_buf(),
            root: root.to_path_buf(),
            source,
        })?
        .to_string_lossy()
        .replace('\\', "/"))
}

/// The files of the members, by kind.
#[derive(Default)]
struct Paths {
    rust: Vec<PathBuf>,
    sql: Vec<PathBuf>,
    manifests: Vec<PathBuf>,
}

/// The files under `directory`, but for those of `members` inside it.
fn collect_paths(
    directory: &Path,
    members: &BTreeSet<PathBuf>,
    paths: &mut Paths,
) -> Result<(), LoadError> {
    let entries = std::fs::read_dir(directory)
        .map_err(|source| LoadError::ReadDirectory { path: directory.to_path_buf(), source })?;
    for entry in entries {
        let entry = entry.map_err(|source| LoadError::ReadDirectoryEntry {
            path: directory.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().is_some_and(|name| matches!(name.to_str(), Some(".git" | "target")))
            {
                continue;
            }
            if !members.contains(&path) {
                collect_paths(&path, members, paths)?;
            }
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            paths.rust.push(path);
        } else if path.extension().is_some_and(|extension| extension == "sql") {
            paths.sql.push(path);
        } else if path.file_name().is_some_and(|name| name == "Cargo.toml") {
            paths.manifests.push(path);
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "sources_tests.rs"]
mod tests;
