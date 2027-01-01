//! The compile of a whole crate: every call, in the order the spreads allow.

use std::collections::{BTreeMap, BTreeSet};

use super::cfg;
use super::choice::Choices;
use super::error::{Cause, CompileError, Location};
use super::header::{FieldValue, Header};
use super::model::{Field, MacrosCrate};
use super::record::{self, RecordShape, Resolved};
use super::source::{Call, Parsed};
use super::spread::{spread_paths, Registry};
use super::unit::{self, fragment_path, Product};
use super::view_part::{DependencyViews, OwnViews};
use super::{generate, model, source, CompiledCall, Input, Output, SchemaFingerprint, Setup};
use crate::growth::{DeclaredParameter, DeclaredRead, DeclaredStatement, DeclaredWrite};

/// Compile the crate `input` describes, or return every error.
pub fn compile_crate(input: Input<'_>) -> Result<Output, Vec<CompileError>> {
    let setup_error = |cause: Cause| vec![CompileError::Crate { cause }];
    let macros = MacrosCrate::new(&input.macros_crate)
        .ok_or_else(|| setup_error(Cause::BadMacrosCrate { name: input.macros_crate.clone() }))?;
    let walked = source::walk(input.source_reader, &macros)?;
    let mut probe = input.setup.probe().map_err(|error| setup_error(Cause::Setup(error)))?;
    let mut registry = Registry::new(&input.crate_name);
    let mut dependency_views = DependencyViews::default();
    for text in &input.manifests {
        let manifest: model::Manifest =
            serde_json::from_str(text).map_err(|error| setup_error(Cause::ManifestRead(error)))?;
        for record in manifest.fragments {
            if syn::parse_str::<syn::Path>(&record.path).is_err() {
                return Err(setup_error(Cause::BadPath { path: record.path }));
            }
            registry.add(record);
        }
        dependency_views.add(manifest.view_parts).map_err(setup_error)?;
    }
    dependency_views.run(&mut probe).map_err(setup_error)?;
    let mut errors = Vec::new();
    let mut calls = Vec::new();
    let mut choices = Choices::new();
    let mut choice_files = Vec::new();
    let mut names: BTreeMap<String, Location> = BTreeMap::new();
    let built = walked
        .calls
        .iter()
        .filter(|call| cfg::may_compile(&input.cfgs, call.module_cfgs.iter().chain(&call.cfgs)));
    for call in built {
        match &call.parsed {
            Ok(parsed) => match names.get(parsed.name()) {
                Some(other) => errors.push(error_of(
                    call,
                    parsed.name(),
                    Cause::DuplicateName { name: parsed.name().to_owned(), other: other.clone() },
                )),
                None => {
                    names.insert(parsed.name().to_owned(), call.location.clone());
                    match parsed {
                        Parsed::Statement(header) => calls.push((call, header)),
                        Parsed::Choice(choice) => {
                            let path = fragment_path(&input.crate_name, &call.module, &choice.name);
                            let code = generate::under_cfgs(
                                generate::choice(choice, call.exported),
                                &call.cfgs,
                            );
                            choice_files.push((format!("{}.rs", choice.name), code));
                            choice_files.push(call_file(&choice.name, &call.location));
                            choices.insert(path, choice.clone());
                        }
                    }
                }
            },
            Err(error) => {
                errors.push(error_of(call, &call.name, Cause::Header(error.clone())));
            }
        }
    }
    let order = order(&input.crate_name, &registry, &calls, &mut errors);
    let homes = homes(&input.crate_name, &calls);
    let home_paths: BTreeMap<String, String> =
        homes.iter().map(|(name, home)| (name.clone(), home.path.clone())).collect();
    let mut fragment_fields: BTreeMap<String, Vec<Field>> = BTreeMap::new();
    let mut products = Vec::new();
    let mut manifest = model::Manifest::default();
    let mut warnings = Vec::new();
    let mut reported = BTreeMap::new();
    let mut reads = BTreeMap::new();
    let mut writes = BTreeMap::new();
    // What a build of the app without its tests decides.
    let mut shipped = input.cfgs.clone();
    shipped.insert("test".to_owned(), false);
    shipped.extend(input.test_features.iter().map(|name| (cfg::feature(name), false)));
    let mut failed: BTreeSet<usize> = order.failed;
    let mut views = OwnViews::default();
    for &position in &order.compile {
        let (call, header) = calls[position];
        let waits_on_failure =
            order.dependencies[position].iter().any(|dependency| failed.contains(dependency));
        if waits_on_failure {
            failed.insert(position);
            continue;
        }
        let context = unit::Context {
            crate_name: &input.crate_name,
            views: input.views,
            probe: &probe,
            registry: &registry,
            choices: &choices,
            macros: &macros,
            records: record::Crate {
                registry: &registry,
                fragment_fields: &fragment_fields,
                homes: &home_paths,
            },
        };
        match unit::compile(&context, call, header) {
            Ok(compiled) => {
                let record = match &compiled.product {
                    Product::View { record, create, .. } => {
                        if let Err(error) = views.run(&mut probe, create) {
                            errors.push(error_of(call, &header.name, Cause::Sqlite(error)));
                            failed.insert(position);
                            continue;
                        }
                        Some(record)
                    }
                    Product::Fragment { record, .. } => Some(record),
                    Product::Statement { .. } => None,
                };
                if let Some(record) = record {
                    let fields = compiled.product.fields().to_vec();
                    fragment_fields.insert(record.path.clone(), fields);
                    registry.add(record.clone());
                    manifest.fragments.push(record.clone());
                }
                products.push((call, header, compiled.product, compiled.record));
                warnings.extend(compiled.warnings);
                let path = fragment_path(&input.crate_name, &call.module, &header.name);
                if cfg::may_compile(&shipped, call.module_cfgs.iter().chain(&call.cfgs)) {
                    let statements = compiled.statements;
                    if header.is_read() {
                        let read =
                            declared_read(path.clone(), header, &choices, &registry, statements);
                        reads.insert(position, read);
                    } else if header.is_write() {
                        let [statement] =
                            <[_; 1]>::try_from(statements).expect("a write runs one statement");
                        let write = DeclaredWrite { path: path.clone(), sql: statement.sql };
                        writes.insert(position, write);
                    }
                }
                let report = CompiledCall::of(
                    call,
                    header,
                    path,
                    compiled.variant_sql,
                    compiled.reads,
                    compiled.spreads,
                );
                reported.insert(position, report);
            }
            Err(error) => {
                errors.push(error);
                failed.insert(position);
            }
        }
    }
    check_records(&registry, &home_paths, &products, &mut errors);
    if !errors.is_empty() {
        errors
            .sort_by_key(|error| error.location().map(|at| (at.file.clone(), at.line, at.column)));
        return Err(errors);
    }
    let view_part = views.into_part();
    manifest.view_parts = dependency_views.with_own(&input.crate_name, &view_part);
    let calls: Vec<CompiledCall> = reported.into_values().collect();
    manifest.calls = calls.clone();
    let manifest = serde_json::to_string_pretty(&manifest)
        .map_err(|error| setup_error(Cause::Manifest(error)))?;
    let mut files = files(&registry, &macros, &homes, products);
    files.extend(choice_files);
    Ok(Output {
        files,
        manifest,
        read: walked.read,
        warnings,
        calls,
        reads: reads.into_values().collect(),
        writes: writes.into_values().collect(),
        pieces: probe.pieces().clone(),
        fingerprint: probe.fingerprint().clone(),
        view_part,
    })
}

/// The read `header` at `path` as the crate's list of reads gives it, with
/// `statements` and the parameters that they bind: all but its choice.
fn declared_read(
    path: String,
    header: &Header,
    choices: &Choices,
    registry: &Registry,
    statements: Vec<DeclaredStatement>,
) -> DeclaredRead {
    let parameters = header
        .parameters
        .iter()
        .filter(|parameter| !choices.contains_key(&registry.key(&parameter.ty.0)))
        .map(|parameter| DeclaredParameter {
            name: parameter.name.clone(),
            ty: parameter.ty.0.clone(),
        })
        .collect();
    DeclaredRead { path, parameters, statements }
}

/// The fingerprint pieces of `texts`, SQL texts that run after `setup`'s and
/// that no read compiles against, such as a test's own tables: one for each
/// text, each holding the objects whose last creation or change was that
/// text's, as `setup` and `texts` leave them. Merged with the setup's pieces,
/// a text's piece lets a store that ran the text open.
///
/// # Errors
///
/// Fails when SQLite fails to run the setup or a text, as `compile_crate`
/// fails on the setup.
pub fn pieces_after(
    setup: &Setup,
    texts: &[String],
) -> Result<Vec<SchemaFingerprint>, CompileError> {
    let after = Setup { sql: [setup.sql.as_slice(), texts].concat(), ..setup.clone() };
    let probe =
        after.probe().map_err(|error| CompileError::Crate { cause: Cause::Setup(error) })?;
    Ok(probe.pieces().sql[setup.sql.len()..].to_vec())
}

/// Each call's generated file, with the file that names where the call is
/// beside it (`call_file`), from the calls' `products` in the order they
/// compiled: each fragment before what spreads it. The last is the crate's
/// records macro, whose file is `crate-records.rs`, a name that no call's
/// name gives.
///
/// A fragment's file has its type when other crates can name it, or when a
/// read's row names it, itself or through the field of a type that is written.
/// No code names the type of any other fragment, whose file is empty, so a
/// crate that refuses dead code can spread it in writes and FROM clauses alone.
/// A record's struct goes in the file of the first call that declares it.
fn files(
    registry: &Registry,
    macros: &MacrosCrate,
    homes: &BTreeMap<String, Home>,
    products: Vec<(&Call, &Header, Product, Option<Resolved>)>,
) -> Vec<(String, String)> {
    let record_path = |name: &str| registry.code_path(&homes[name].path);
    let paths = generate::RecordPaths { record: &record_path, macros };
    let mut shapes: BTreeMap<&str, RecordShape> = BTreeMap::new();
    for (_, _, _, resolved) in &products {
        for record in resolved.iter().flat_map(Resolved::declared) {
            shapes.entry(&record.name).or_insert_with(|| record.shape(&record_path));
        }
    }
    let mut named = BTreeSet::new();
    let mut files: Vec<(String, String)> = products
        .iter()
        .rev()
        .flat_map(|(call, header, product, resolved)| {
            let (mut code, fields) = match product {
                Product::Statement { code, fields } => (code.clone(), fields.as_slice()),
                Product::Fragment { record, fields } | Product::View { record, fields, .. }
                    if call.exported || named.contains(&record.path) =>
                {
                    (generate::fragment(header, fields, call.exported, macros), fields.as_slice())
                }
                Product::Fragment { .. } | Product::View { .. } => (String::new(), [].as_slice()),
            };
            if let Some(resolved) = resolved.as_ref().filter(|_| !code.is_empty()) {
                code.push_str(&if header.is_fragment() {
                    generate::fragment_record(header, resolved, call.exported, &paths)
                } else {
                    generate::read_records(header, resolved, call.exported, &paths)
                });
            }
            for (name, home) in homes {
                if home.call == call.location {
                    code.push_str(&generate::record_struct(
                        name,
                        &shapes[name.as_str()],
                        home.exported,
                    ));
                }
            }
            let fragments = fields.iter().filter_map(|field| field.reading.fragment());
            named.extend(fragments.map(|path| registry.key(path)));
            let code = generate::under_cfgs(code, &call.cfgs);
            [call_file(&header.name, &call.location), (format!("{}.rs", header.name), code)]
        })
        .collect();
    files.reverse();
    let exported: Vec<(String, RecordShape)> = homes
        .iter()
        .filter(|(_, home)| home.exported)
        .map(|(name, home)| (registry.code_path(&home.path), shapes[name.as_str()].clone()))
        .collect();
    let crate_name = registry.crate_path();
    files.push(("crate-records.rs".to_owned(), generate::records_macro(crate_name, &exported)));
    files
}

/// The file beside the call `name`'s generated file that names where the call
/// is, `<name>.call.json`: `{"file": "src/issues.rs", "line": 12}`, the file
/// below the crate's folder as the source reader got it, and the line of the
/// call's macro path. A tool that finds an item in the generated file, as
/// coven's unused-pub check does, names the call that declared it.
fn call_file(name: &str, location: &Location) -> (String, String) {
    let place = serde_json::json!({ "file": location.file, "line": location.line });
    (format!("{name}.call.json"), place.to_string())
}

/// Where a record the crate declares is written.
struct Home {
    /// The key of the record's path: its crate, the modules of the first call
    /// that declares it, and its name.
    path: String,
    /// The first call that declares it, whose file holds its struct.
    call: Location,
    /// Whether any call that declares it is `pub` to other crates, so that
    /// the record is too.
    exported: bool,
}

/// The home of each record that `calls` declare, by its name.
fn homes(crate_name: &str, calls: &[(&Call, &Header)]) -> BTreeMap<String, Home> {
    let mut homes: BTreeMap<String, Home> = BTreeMap::new();
    for (call, header) in calls {
        let Some(declaration) = &header.record else { continue };
        let lists = declaration.fields.iter().filter_map(|field| match &field.value {
            FieldValue::List { record, .. } => Some(record),
            _ => None,
        });
        for name in std::iter::once(&declaration.name).chain(lists) {
            let home = homes.entry(name.clone()).or_insert_with(|| Home {
                path: fragment_path(crate_name, &call.module, name),
                call: call.location.clone(),
                exported: false,
            });
            home.exported |= call.exported;
        }
    }
    homes
}

/// Whether every call that declares a record gives it the fields and types
/// of the first that compiled, reporting each that doesn't.
fn check_records(
    registry: &Registry,
    homes: &BTreeMap<String, String>,
    products: &[(&Call, &Header, Product, Option<Resolved>)],
    errors: &mut Vec<CompileError>,
) {
    let record_path = |name: &str| registry.code_path(&homes[name]);
    let mut first: BTreeMap<&str, (&Call, RecordShape)> = BTreeMap::new();
    for (call, header, _, resolved) in products {
        for record in resolved.iter().flat_map(Resolved::declared) {
            let shape = record.shape(&record_path);
            match first.get(record.name.as_str()) {
                None => {
                    first.insert(&record.name, (call, shape));
                }
                Some((other, other_shape)) if *other_shape != shape => {
                    let text = |shape: &[(String, String)]| {
                        let fields: Vec<String> =
                            shape.iter().map(|(name, ty)| format!("{name}: {ty}")).collect();
                        format!("{{ {} }}", fields.join(", "))
                    };
                    errors.push(error_of(
                        call,
                        &header.name,
                        Cause::RecordsDiffer {
                            concerns: header.name.clone(),
                            record: record.name.clone(),
                            fields: text(&shape),
                            other: other.location.clone(),
                            other_fields: text(other_shape),
                        },
                    ));
                }
                Some(_) => {}
            }
        }
    }
}

fn error_of(call: &Call, concerns: &str, cause: Cause) -> CompileError {
    CompileError::Call { location: call.location.clone(), concerns: concerns.to_owned(), cause }
}

/// The order to compile the calls in.
struct Order {
    /// The calls' positions: fragments after the fragments they spread, then
    /// reads and writes.
    compile: Vec<usize>,
    /// The positions of the own fragments that each call spreads.
    dependencies: Vec<Vec<usize>>,
    /// The calls that are in a circle of spreads, already reported.
    failed: BTreeSet<usize>,
}

fn order(
    crate_name: &str,
    registry: &Registry,
    calls: &[(&Call, &Header)],
    errors: &mut Vec<CompileError>,
) -> Order {
    let own: BTreeMap<String, usize> = calls
        .iter()
        .enumerate()
        .filter(|(_, (_, header))| header.is_fragment())
        .map(|(position, (call, header))| {
            (fragment_path(crate_name, &call.module, &header.name), position)
        })
        .collect();
    let dependencies: Vec<Vec<usize>> = calls
        .iter()
        .map(|(_, header)| {
            spread_paths(&header.sql)
                .iter()
                .filter_map(|path| own.get(&registry.key(path)).copied())
                .collect()
        })
        .collect();
    let mut order = Order { compile: Vec::new(), dependencies, failed: BTreeSet::new() };
    let mut state = vec![0u8; calls.len()];
    for position in 0..calls.len() {
        let mut stack = Vec::new();
        visit(position, calls, crate_name, &mut state, &mut stack, &mut order, errors);
    }
    // A read or a write is compiled after every fragment, in the order it is
    // written.
    let (fragments, others): (Vec<usize>, Vec<usize>) =
        order.compile.iter().partition(|&&position| calls[position].1.is_fragment());
    order.compile = fragments.into_iter().chain(others).collect();
    order
}

/// Put `position` after the fragments it spreads, reporting a circle.
fn visit(
    position: usize,
    calls: &[(&Call, &Header)],
    crate_name: &str,
    state: &mut [u8],
    stack: &mut Vec<usize>,
    order: &mut Order,
    errors: &mut Vec<CompileError>,
) {
    match state[position] {
        2 => return,
        1 => {
            let start = stack.iter().position(|&member| member == position).unwrap_or(0);
            let path = |member: usize| {
                let (call, header) = calls[member];
                fragment_path(crate_name, &call.module, &header.name)
            };
            let mut chain: Vec<String> =
                stack[start..].iter().map(|&member| path(member)).collect();
            chain.push(path(position));
            let (call, header) = calls[position];
            errors.push(error_of(
                call,
                &header.name,
                Cause::Cycle { first: path(position), chain },
            ));
            order.failed.extend(stack[start..].iter().copied());
            return;
        }
        _ => {}
    }
    state[position] = 1;
    stack.push(position);
    for dependency in order.dependencies[position].clone() {
        visit(dependency, calls, crate_name, state, stack, order, errors);
    }
    stack.pop();
    state[position] = 2;
    order.compile.push(position);
}

#[cfg(test)]
#[path = "crate_compile_tests.rs"]
pub(super) mod tests;
