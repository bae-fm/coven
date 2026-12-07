//! The compile of a whole crate: every call, in the order the spreads allow.

use std::collections::{BTreeMap, BTreeSet};

use super::choice::Choices;
use super::error::{Cause, CompileError, Location};
use super::header::Header;
use super::model::MacrosCrate;
use super::source::{Call, Parsed};
use super::spread::{spread_paths, Registry};
use super::unit::{self, fragment_path, Product};
use super::view_part::{DependencyViews, OwnViews};
use super::{generate, model, source, CompiledCall, Input, Output, SchemaFingerprint, Setup};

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
    for call in &walked.calls {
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
                            let code = generate::choice(choice, call.exported);
                            choice_files.push((format!("{}.rs", choice.name), code));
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
    let mut products = Vec::new();
    let mut manifest = model::Manifest::default();
    let mut warnings = Vec::new();
    let mut reported = BTreeMap::new();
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
            probe: &probe,
            registry: &registry,
            choices: &choices,
            macros: &macros,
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
                    registry.add(record.clone());
                    manifest.fragments.push(record.clone());
                }
                products.push((call, header, compiled.product));
                warnings.extend(compiled.warnings);
                reported.insert(position, CompiledCall::of(call, header, compiled.reads));
            }
            Err(error) => {
                errors.push(error);
                failed.insert(position);
            }
        }
    }
    if !errors.is_empty() {
        errors
            .sort_by_key(|error| error.location().map(|at| (at.file.clone(), at.line, at.column)));
        return Err(errors);
    }
    let view_part = views.into_part();
    manifest.view_parts = dependency_views.with_own(&input.crate_name, &view_part);
    let manifest = serde_json::to_string_pretty(&manifest)
        .map_err(|error| setup_error(Cause::Manifest(error)))?;
    let mut files = files(&registry, &macros, products);
    files.extend(choice_files);
    Ok(Output {
        files,
        manifest,
        read: walked.read,
        warnings,
        calls: reported.into_values().collect(),
        pieces: probe.pieces().clone(),
        fingerprint: probe.fingerprint().clone(),
        view_part,
    })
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

/// Each call's generated file, from the calls' `products` in the order they
/// compiled: each fragment before what spreads it.
///
/// A fragment's file has its type when other crates can name it, or when a
/// read's row names it, itself or through the field of a type that is written.
/// No code names the type of any other fragment, whose file is empty, so a
/// crate that refuses dead code can spread it in writes and FROM clauses alone.
fn files(
    registry: &Registry,
    macros: &MacrosCrate,
    products: Vec<(&Call, &Header, Product)>,
) -> Vec<(String, String)> {
    let mut named = BTreeSet::new();
    let mut files: Vec<(String, String)> = products
        .into_iter()
        .rev()
        .map(|(call, header, product)| {
            let (code, fields) = match product {
                Product::Statement { code, fields } => (code, fields),
                Product::Fragment { record, fields } | Product::View { record, fields, .. }
                    if call.exported || named.contains(&record.path) =>
                {
                    (generate::fragment(header, &fields, call.exported, macros), fields)
                }
                Product::Fragment { .. } | Product::View { .. } => (String::new(), Vec::new()),
            };
            let fragments = fields.iter().filter_map(|field| field.reading.fragment());
            named.extend(fragments.map(|path| registry.key(path)));
            (format!("{}.rs", header.name), code)
        })
        .collect();
    files.reverse();
    files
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
