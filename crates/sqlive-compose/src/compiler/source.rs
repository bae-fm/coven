//! A crate's macro calls, found by walking its modules from `src/lib.rs`
//! through the source reader the build script hands in.

use std::io;

use syn::{Attribute, Expr, Item, Lit, Meta, Visibility};

use super::error::{Cause, CompileError, Location};
use super::header::{self, CallKind, Choice, Header, HeaderError};
use super::model::MacrosCrate;

/// A source reader: the text of the file at a path below the crate's folder.
pub(crate) type Reader<'a> = &'a dyn Fn(&str) -> io::Result<String>;

/// What a call declares.
pub(crate) enum Parsed {
    /// A `fragment!`, `read!` or `write!` call's header and SQL.
    Statement(Header),
    /// A `choice!` call's columns.
    Choice(Choice),
}

impl Parsed {
    /// The call's name.
    pub(crate) fn name(&self) -> &str {
        match self {
            Self::Statement(header) => &header.name,
            Self::Choice(choice) => &choice.name,
        }
    }
}

/// One `fragment!`, `read!`, `write!` or `choice!` call.
pub(crate) struct Call {
    /// Where the call is.
    pub(crate) location: Location,
    /// The modules from the crate's root to the call's.
    pub(crate) module: Vec<String>,
    /// Whether every module from the crate's root to the call's is `pub`,
    /// so that the call's items can be reached from outside the crate.
    pub(crate) exported: bool,
    /// The call's name, which names its file.
    pub(crate) name: String,
    /// The call's `#[cfg(…)]` attributes, which every item of its file
    /// carries too, so that a tool reading the compiled items sees under
    /// which configuration the call compiles.
    pub(crate) cfgs: Vec<Attribute>,
    /// The `#[cfg(…)]` attributes of the modules around the call, which
    /// decide with `cfgs` whether a build compiles it.
    pub(crate) module_cfgs: Vec<Attribute>,
    /// What the call declares, or why its tokens declare nothing.
    pub(crate) parsed: Result<Parsed, HeaderError>,
}

/// Every call of a crate, and every file read to find them.
pub(crate) struct Walked {
    pub(crate) calls: Vec<Call>,
    pub(crate) read: Vec<String>,
}

/// The calls of the crate whose files `reader` gives.
pub(crate) fn walk(reader: Reader<'_>, macros: &MacrosCrate) -> Result<Walked, Vec<CompileError>> {
    let mut walk = Walk {
        reader,
        macros,
        calls: Vec::new(),
        read: Vec::new(),
        errors: Vec::new(),
        private: 0,
        cfgs: Vec::new(),
    };
    walk.file("src/lib.rs", "src", &mut Vec::new());
    if walk.errors.is_empty() {
        Ok(Walked { calls: walk.calls, read: walk.read })
    } else {
        Err(walk.errors)
    }
}

struct Walk<'a> {
    reader: Reader<'a>,
    macros: &'a MacrosCrate,
    calls: Vec<Call>,
    read: Vec<String>,
    errors: Vec<CompileError>,
    /// How many of the modules around the walk's place are not `pub`.
    private: usize,
    /// The `cfg` attributes of the modules around the walk's place, outermost
    /// first.
    cfgs: Vec<Attribute>,
}

impl Walk<'_> {
    fn fail(&mut self, cause: Cause) {
        self.errors.push(CompileError::Crate { cause });
    }

    /// The calls of the module file at `path`, whose child modules' files
    /// are in `dir`.
    fn file(&mut self, path: &str, dir: &str, module: &mut Vec<String>) {
        let text = match (self.reader)(path) {
            Ok(text) => text,
            Err(source) => return self.fail(Cause::SourceRead { path: path.to_owned(), source }),
        };
        self.read.push(path.to_owned());
        match syn::parse_file(&text) {
            Ok(file) => {
                let around = self.cfgs.len();
                self.cfgs.extend(cfg_attributes(&file.attrs));
                self.items(&file.items, path, dir, module);
                self.cfgs.truncate(around);
            }
            Err(error) => {
                self.fail(Cause::SourceSyntax {
                    path: path.to_owned(),
                    message: error.to_string(),
                });
            }
        }
    }

    fn items(&mut self, items: &[Item], file: &str, dir: &str, module: &mut Vec<String>) {
        for item in items {
            match item {
                Item::Macro(item) => {
                    let segments: Vec<String> = item
                        .mac
                        .path
                        .segments
                        .iter()
                        .map(|segment| segment.ident.to_string())
                        .collect();
                    let tokens = item.mac.tokens.clone();
                    let statement =
                        |kind| header::parse(kind, tokens.clone()).map(Parsed::Statement);
                    let parsed = match segments.iter().map(String::as_str).collect::<Vec<_>>()[..] {
                        [krate, name] if self.macros.is(krate) => match name {
                            "fragment" => statement(CallKind::Fragment),
                            "read" => statement(CallKind::Read),
                            "write" => statement(CallKind::Write),
                            "choice" => header::parse_choice(tokens.clone()).map(Parsed::Choice),
                            _ => continue,
                        },
                        _ => continue,
                    };
                    let start = item.mac.path.segments[0].ident.span().start();
                    let location = Location {
                        file: file.to_owned(),
                        line: start.line,
                        column: start.column + 1,
                    };
                    let name = tokens.into_iter().next().map(|token| token.to_string());
                    self.calls.push(Call {
                        location,
                        module: module.clone(),
                        exported: self.private == 0,
                        name: name.unwrap_or_default(),
                        cfgs: cfg_attributes(&item.attrs).collect(),
                        module_cfgs: self.cfgs.clone(),
                        parsed,
                    });
                }
                Item::Mod(item) if !is_test_only(&item.attrs) => {
                    let name = item.ident.to_string();
                    module.push(name.clone());
                    let hidden = !matches!(item.vis, Visibility::Public(_));
                    self.private += usize::from(hidden);
                    let around = self.cfgs.len();
                    self.cfgs.extend(cfg_attributes(&item.attrs));
                    match &item.content {
                        Some((_, items)) => {
                            self.items(items, file, &format!("{dir}/{name}"), module);
                        }
                        None => self.module_file(&item.attrs, &name, file, dir, module),
                    }
                    self.cfgs.truncate(around);
                    self.private -= usize::from(hidden);
                    module.pop();
                }
                _ => {}
            }
        }
    }

    /// The file of `mod name;`, declared in `file`, whose modules' files are
    /// in `dir`.
    fn module_file(
        &mut self,
        attributes: &[Attribute],
        name: &str,
        file: &str,
        dir: &str,
        module: &mut Vec<String>,
    ) {
        if let Some(path) = path_attribute(attributes) {
            let folder = file.rsplit_once('/').map_or("", |(folder, _)| folder);
            let path = if folder.is_empty() { path } else { format!("{folder}/{path}") };
            let child_dir =
                path.rsplit_once('/').map_or(String::new(), |(folder, _)| folder.to_owned());
            return self.file(&path, &child_dir, module);
        }
        let flat = format!("{dir}/{name}.rs");
        let nested = format!("{dir}/{name}/mod.rs");
        let child_dir = format!("{dir}/{name}");
        match (self.reader)(&flat) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.file(&nested, &child_dir, module);
            }
            _ => self.file(&flat, &child_dir, module),
        }
    }
}

/// The `#[cfg(…)]` attributes among `attributes`.
fn cfg_attributes(attributes: &[Attribute]) -> impl Iterator<Item = Attribute> + '_ {
    attributes.iter().filter(|attribute| attribute.path().is_ident("cfg")).cloned()
}

/// Whether `attributes` hold `#[cfg(test)]`.
fn is_test_only(attributes: &[Attribute]) -> bool {
    attributes.iter().any(|attribute| {
        matches!(&attribute.meta, Meta::List(list)
            if list.path.is_ident("cfg") && list.tokens.to_string() == "test")
    })
}

/// The path of a `#[path = "…"]` attribute.
fn path_attribute(attributes: &[Attribute]) -> Option<String> {
    attributes.iter().find_map(|attribute| match &attribute.meta {
        Meta::NameValue(pair) if pair.path.is_ident("path") => match &pair.value {
            Expr::Lit(literal) => match &literal.lit {
                Lit::Str(path) => Some(path.value()),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    })
}

#[cfg(test)]
#[path = "source_tests.rs"]
mod tests;
