//! The compile of one macro call: its spreads expanded, its SQL checked
//! against the schema, its columns typed, and its Rust written.

use std::collections::BTreeSet;
use std::ops::Range;

use sqlive_reads::{ReadPlace, SqlPosition};

use super::choice::{self, ChoiceParameter, Choices, Edited, Statements};
use super::columns;
use super::core::{self, all_from_items};
use super::crate_report::ReportedSpread;
use super::entries::{Entries, Statement};
use super::error::{Cause, CompileError, Warning, WholePlace};
use super::generate::{self, ReadStatements, VariantStatement};
use super::header::{Header, HeaderKind, Parameter};
use super::lex::{self, Origin};
use super::model::{Class, Field, MacrosCrate, Reading, Record};
use super::record::{self, Resolved};
use super::rename;
use super::source::Call;
use super::spread::{self, record_prefix, Expansion, Place, Placed, Registry, Spreads};
use super::write;
use super::Views;
use crate::growth::DeclaredStatement;

/// What compiling a call needs of the crate it is in.
pub(crate) struct Context<'a> {
    pub(crate) crate_name: &'a str,
    /// Whether the app's schema runs the crate's view part, which holds its
    /// fragments that read no value from outside.
    pub(crate) views: Views,
    pub(crate) probe: &'a sqlive_reads::SchemaProbe,
    pub(crate) registry: &'a Registry,
    pub(crate) choices: &'a Choices,
    pub(crate) macros: &'a MacrosCrate,
    /// The fields of the crate's fragments that have compiled, and the
    /// records it declares.
    pub(crate) records: record::Crate<'a>,
}

/// The Rust of a call, or what it is written from.
pub(crate) enum Product {
    /// A fragment that is no view: its record, for the crates that spread it,
    /// and the fields of its type, which the compile of the whole crate writes
    /// or leaves out.
    Fragment { record: Record, fields: Vec<Field> },
    /// A fragment that is a view: as `Fragment`, and the `CREATE VIEW`
    /// statement that makes the view.
    View { record: Record, fields: Vec<Field>, create: String },
    /// A read's or a write's Rust, and the fields of its row.
    Statement { code: String, fields: Vec<Field> },
}

impl Product {
    /// The fields of the fragment's type or the statement's row.
    pub(crate) fn fields(&self) -> &[Field] {
        match self {
            Product::Fragment { fields, .. }
            | Product::View { fields, .. }
            | Product::Statement { fields, .. } => fields,
        }
    }
}

/// What a call compiles to.
pub(crate) struct Compiled {
    pub(crate) product: Product,
    /// The read's warnings.
    pub(crate) warnings: Vec<Warning>,
    /// The tables and views the call's own SQL reads.
    pub(crate) reads: BTreeSet<String>,
    /// Each spread the call's own SQL writes.
    pub(crate) spreads: Vec<ReportedSpread>,
    /// The call's own SQL under each variant of its choice, with its spreads
    /// in place: empty for a call with no choice.
    pub(crate) variant_sql: Vec<String>,
    /// The record the call declares, typed.
    pub(crate) record: Option<Resolved>,
    /// The statements of a read, or a write's one, which its crate's list of
    /// them gives.
    pub(crate) statements: Vec<DeclaredStatement>,
}

/// Where a call whose SQL is `written` reads a table or view whole: `place`
/// is where the SQL the read runs names it, which `chosen`'s edits, then
/// `renames` and then `statement`'s spreads and entries made of `written`.
fn whole_place(
    written: &str,
    chosen: &[(Range<usize>, String)],
    renames: &[(Range<usize>, String)],
    statement: &Statement,
    place: ReadPlace,
) -> WholePlace {
    // A rename replaces a CTE's or relation's name with text that starts
    // where the name does, and a choice's column replaces its marker.
    let before = |edits: &[(Range<usize>, String)], offset| match lex::origin(edits, offset) {
        Origin::Kept(offset) => offset,
        Origin::Edit(edit) => edits[edit].0.start,
    };
    let unrenamed = |offset| before(chosen, before(renames, offset));
    let position = |offset| SqlPosition::at(written, offset);
    match place {
        ReadPlace::Within(name) => WholePlace::Named(ReadPlace::Within(name)),
        ReadPlace::Statement(run) => match lex::origin(&statement.edits, run.offset) {
            Origin::Kept(offset) => {
                WholePlace::Named(ReadPlace::Statement(position(unrenamed(offset))))
            }
            Origin::Edit(edit) => {
                let at = unrenamed(statement.spreads[edit].start);
                let marker = lex::tokens(&written[at..])[0].text(&written[at..]).to_owned();
                WholePlace::Spread { marker, at: position(at) }
            }
        },
    }
}

/// Compile `call`, whose header is `header`.
pub(crate) fn compile(
    context: &Context<'_>,
    call: &Call,
    header: &Header,
) -> Result<Compiled, CompileError> {
    let fail = |cause: Cause| CompileError::Call {
        location: call.location.clone(),
        concerns: header.name.clone(),
        cause,
    };
    let choice_of = |parameter: &Parameter| {
        context.choices.get(&context.registry.key(&parameter.ty.0)).cloned()
    };
    let mut compiled = if header.is_read() {
        let statements = choice::statements(header, choice_of).map_err(&fail)?;
        compile_read(context, call, header, statements)?
    } else {
        choice::refuse(header, choice_of).map_err(&fail)?;
        if header.is_write() {
            return compile_write(context, call, header);
        }
        let (query, warnings, spreads) =
            compile_query(context, call, header, &Edited::whole(header))?;
        let Query::Fragment(product) = query else {
            unreachable!("a fragment compiles to a fragment");
        };
        Compiled {
            product,
            warnings,
            reads: own_reads(header),
            spreads,
            variant_sql: Vec::new(),
            record: None,
            statements: Vec::new(),
        }
    };
    if let Some(declaration) = &header.record {
        let fields = compiled.product.fields();
        let resolved = record::resolve(header, declaration, fields, &context.records);
        compiled.record = Some(resolved.map_err(&fail)?);
    }
    Ok(compiled)
}

/// What the SQL of a fragment or a read compiles to.
enum Query {
    /// A fragment's product.
    Fragment(Product),
    /// One statement of a read and the fields of its row.
    Read { sql: String, footprint: Vec<u8>, fields: Vec<Field> },
}

/// Compile the read `call`, whose header is `header`, once for each of its
/// `statements`.
fn compile_read(
    context: &Context<'_>,
    call: &Call,
    header: &Header,
    statements: Statements,
) -> Result<Compiled, CompileError> {
    let (statements, fields, warnings, reads, spreads, variant_sql) = match statements {
        Statements::One => {
            let (query, warnings, spreads) =
                compile_query(context, call, header, &Edited::whole(header))?;
            let Query::Read { sql, footprint, fields } = query else {
                unreachable!("a read compiles to a read");
            };
            let statements = ReadStatements::One { sql, footprint };
            (statements, fields, warnings, own_reads(header), spreads, Vec::new())
        }
        Statements::Chosen { parameter, variants } => {
            let compiled = compile_variants(context, call, header, &parameter, variants)?;
            let Variants { statements, fields, warnings, reads, spreads, sql } = compiled;
            let statements = ReadStatements::Chosen { parameter, statements };
            (statements, fields, warnings, reads, spreads, sql)
        }
    };
    let code = generate::read(header, &statements, &fields, call.exported, context.macros);
    let product = Product::Statement { code, fields };
    let statements = match statements {
        ReadStatements::One { sql, .. } => vec![DeclaredStatement { variant: None, sql }],
        ReadStatements::Chosen { statements, .. } => statements
            .into_iter()
            .map(|one| DeclaredStatement { variant: Some(one.variant), sql: one.sql })
            .collect(),
    };
    Ok(Compiled { product, warnings, reads, spreads, variant_sql, record: None, statements })
}

/// What the variants of a read's choice compile to.
struct Variants {
    /// Each variant's statement, in the choice's order.
    statements: Vec<VariantStatement>,
    /// The fields of the row every statement gives.
    fields: Vec<Field>,
    warnings: Vec<Warning>,
    /// The tables and views the statements' own SQL reads.
    reads: BTreeSet<String>,
    /// The spreads of the first variant's statement, which every variant's
    /// statement writes, since a choice edits no spread.
    spreads: Vec<ReportedSpread>,
    /// Each variant's own SQL, with its spreads in place, in the choice's
    /// order.
    sql: Vec<String>,
}

/// Compile the read `call`, whose header is `header`, once for each of
/// `variants` of its choice `parameter`. Every statement gives the row of the
/// first.
fn compile_variants(
    context: &Context<'_>,
    call: &Call,
    header: &Header,
    parameter: &ChoiceParameter,
    variants: Vec<(String, Edited)>,
) -> Result<Variants, CompileError> {
    let fail = |cause: Cause| CompileError::Call {
        location: call.location.clone(),
        concerns: header.name.clone(),
        cause,
    };
    let mut statements: Vec<VariantStatement> = Vec::new();
    // The first variant's row, with the variant's label.
    let mut first: Option<(Vec<Field>, String)> = None;
    let mut warnings: Vec<Warning> = Vec::new();
    let mut reads = BTreeSet::new();
    let mut spreads = Vec::new();
    let mut variant_sql = Vec::new();
    for (variant, edited) in variants {
        let label = parameter.label(&variant);
        let under = |error: CompileError| match error {
            CompileError::Call { location, concerns, cause } => {
                let cause = Cause::UnderChoice {
                    concerns: concerns.clone(),
                    value: label.clone(),
                    cause: Box::new(cause),
                };
                CompileError::Call { location, concerns, cause }
            }
            CompileError::Crate { cause } => CompileError::Crate { cause },
        };
        let (query, more, variant_spreads) =
            compile_query(context, call, header, &edited).map_err(under)?;
        let Query::Read { sql, footprint, fields } = query else {
            unreachable!("a read compiles to a read");
        };
        match &first {
            Some((row, first_label)) => {
                let first = (row.as_slice(), first_label.clone());
                same_row(header, first, (&fields, label.clone())).map_err(&fail)?;
            }
            None => {
                first = Some((fields, label.clone()));
                spreads = variant_spreads;
            }
        }
        for warning in more {
            merge_warning(&mut warnings, warning, label.clone());
        }
        reads.extend(own_reads(&edited.header));
        variant_sql.push(edited.header.sql);
        statements.push(VariantStatement { variant, sql, footprint });
    }
    let (fields, _) = first.expect("a choice lists at least one variant");
    Ok(Variants { statements, fields, warnings, reads, spreads, sql: variant_sql })
}

/// Add `warning`, which a read's statement gives under the choice's value
/// `label`, to `warnings`: as the value of a warning that another statement
/// gave of the same place, or as a warning of its own.
fn merge_warning(warnings: &mut Vec<Warning>, warning: Warning, label: String) {
    let same =
        |other: &&mut Warning| Warning { choices: Vec::new(), ..(*other).clone() } == warning;
    match warnings.iter_mut().find(same) {
        Some(other) => other.choices.push(label),
        None => warnings.push(Warning { choices: vec![label], ..warning }),
    }
}

/// Whether a read's row is the same under two values of its choice, `first`
/// and `other`, each with the fields of its row and the value's label.
fn same_row(
    header: &Header,
    first: (&[Field], String),
    other: (&[Field], String),
) -> Result<(), Cause> {
    let ((first, first_label), (other, other_label)) = (first, other);
    let columns_differ = || Cause::ChoiceColumnsDiffer {
        concerns: header.name.clone(),
        first: first_label.clone(),
        second: other_label.clone(),
    };
    if first.len() != other.len() {
        return Err(columns_differ());
    }
    for (one, two) in first.iter().zip(other) {
        if one.name == two.name && one.ty != two.ty {
            return Err(Cause::ChoiceTypesDiffer {
                concerns: header.name.clone(),
                column: one.name.as_text(),
                first: first_label,
                first_type: one.ty.0.clone(),
                second: other_label,
                second_type: two.ty.0.clone(),
            });
        }
        if one != two {
            return Err(columns_differ());
        }
    }
    Ok(())
}

/// Compile the SQL of the fragment or read `call`, whose header is
/// `written`, as `edited` gives it.
fn compile_query(
    context: &Context<'_>,
    call: &Call,
    written: &Header,
    edited: &Edited,
) -> Result<(Query, Vec<Warning>, Vec<ReportedSpread>), CompileError> {
    let header = &edited.header;
    let fail = |cause: Cause| CompileError::Call {
        location: call.location.clone(),
        concerns: header.name.clone(),
        cause,
    };
    let crate_path = context.crate_name.replace('-', "_");
    let prefix = format!("{crate_path}__{}", header.name);
    let relation_names: Vec<String> =
        header.relations().iter().map(|relation| relation.name.clone()).collect();
    let renames = rename::edits(&header.sql, &prefix, &relation_names);
    let renamed = lex::apply(&header.sql, &renames);
    let standing: Vec<String> = header
        .relations()
        .iter()
        .map(|relation| spread::empty_relation(&prefix, relation))
        .collect();
    let path = fragment_path(context.crate_name, &call.module, &header.name);
    let view = (header.is_fragment()
        && context.views == Views::InSchema
        && header.parameters.is_empty()
        && header.parent().is_none()
        && header.relations().is_empty())
    .then(|| view_name(&path));
    let mut entries = match &view {
        Some(view) => Entries::of_view(view),
        None => Entries::standing(standing.clone()),
    };
    let spreads =
        Spreads { registry: context.registry, probe: context.probe, concerns: &header.name };
    let expansion = spread::expand(&spreads, &mut entries, header.parent().is_some(), &renamed)
        .map_err(&fail)?;
    let statement = entries.statement(&renamed, &expansion.edits, &expansion.added);
    // A read and a view run with their entries in their WITH; a fragment that
    // is neither prepares under its relations and the entries it reads.
    let prepared_sql = match header.parent() {
        _ if header.is_read() || view.is_some() => statement.sql.clone(),
        Some(table) => {
            spread::with_ctes(&entries.declared(), &spread::without_parent(&expansion.sql, table))
        }
        None => spread::with_ctes(&entries.declared(), &expansion.sql),
    };
    let sql = statement.sql.as_str();
    let tokens = lex::tokens(&prepared_sql);
    check_spreads(&expansion.placed, &all_from_items(&prepared_sql, &tokens)).map_err(&fail)?;
    let prepared =
        context.probe.prepare(&prepared_sql).map_err(|error| fail(Cause::Sqlite(error)))?;
    if prepared.writes {
        return Err(fail(Cause::WriteInRead { concerns: header.name.clone() }));
    }
    check_parameters(header, &prepared).map_err(&fail)?;
    let bare = sqlive_reads::bare_column_beside_table_function(&expansion.own)
        .map_err(|error| fail(Cause::Sqlite(error)))?
        .map_err(|sqlive_reads::Unanalyzable { why }| {
            fail(Cause::Unanalyzable { concerns: header.name.clone(), why })
        })?;
    if let Some(column) = bare {
        return Err(fail(Cause::BareColumn { concerns: header.name.clone(), column }));
    }
    let mut warnings = Vec::new();
    // A read ships its footprint, built from the SQL it runs; a fragment
    // runs only inside the reads that spread it.
    let (report, footprint) = if header.is_read() {
        let built =
            context.probe.compiled_footprint(sql).map_err(|error| fail(Cause::Sqlite(error)))?;
        let footprint = built.map_err(|sqlive_reads::Unanalyzable { why }| {
            fail(Cause::Unanalyzable { concerns: header.name.clone(), why })
        })?;
        (footprint.report(), Some(footprint.encode()))
    } else {
        let report =
            context.probe.read_report(&prepared_sql).map_err(|error| fail(Cause::Sqlite(error)))?;
        (report, None)
    };
    match report {
        sqlive_reads::ReadReport::Whole { why } => {
            return Err(fail(Cause::Unanalyzable { concerns: header.name.clone(), why }));
        }
        sqlive_reads::ReadReport::Entries(entries) if header.is_read() => {
            for entry in entries {
                if let sqlive_reads::ReadRows::Whole { why } = entry.rows {
                    let place = entry.place.expect("a compiled footprint's report has each place");
                    warnings.push(Warning {
                        location: call.location.clone(),
                        concerns: header.name.clone(),
                        table: entry.object,
                        place: whole_place(
                            &written.sql,
                            &edited.edits,
                            &renames,
                            &statement,
                            place,
                        ),
                        reason: why.join(", "),
                        choices: Vec::new(),
                    });
                }
            }
        }
        sqlive_reads::ReadReport::Entries(_) => {}
    }
    let outline = core::outline(&prepared_sql, &tokens);
    if header.parent().is_some() && prepared.columns.len() != 1 {
        return Err(fail(Cause::ParentColumns {
            concerns: header.name.clone(),
            width: prepared.columns.len(),
        }));
    }
    let typed = columns::fields(
        header,
        &outline,
        &prepared,
        &expansion.placed,
        context,
        &prepared_sql,
        &tokens,
    )
    .map_err(&fail)?;
    let fields = typed.fields;
    let query = match &header.kind {
        HeaderKind::Fragment { parent, relations, .. } => {
            let record = |class| Record {
                path,
                parameters: header.parameters.clone(),
                parent: parent.clone(),
                relations: relations.clone(),
                class,
                width: prepared.columns.len(),
                required: required(&fields, &typed.sql_alone_held),
                one_row: outline.one_row(),
                record: header
                    .record
                    .as_ref()
                    .map(|declaration| context.records.homes[&declaration.name].clone()),
            };
            Query::Fragment(match (view, parent) {
                (Some(name), _) => {
                    let create = format!("CREATE VIEW {name} AS {};", statement.sql.trim());
                    Product::View { record: record(Class::View { name }), fields, create }
                }
                (None, Some(_)) => {
                    let record = record(Class::Inline(entries.into_body(&expansion.sql)));
                    Product::Fragment { record, fields }
                }
                (None, None) => {
                    let record = record(Class::Entry(entries.into_body(&expansion.sql)));
                    Product::Fragment { record, fields }
                }
            })
        }
        HeaderKind::Read => {
            let footprint = footprint.expect("a read's footprint is built before its columns");
            Query::Read { sql: statement.sql.clone(), footprint, fields }
        }
        HeaderKind::Write => unreachable!("a write compiles in compile_write"),
    };
    Ok((query, warnings, reported(&expansion)))
}

/// The spreads of `expansion`, as the call's report gives them: those it
/// placed, then those its relations' arguments spread.
fn reported(expansion: &Expansion) -> Vec<ReportedSpread> {
    let placed = expansion.placed.iter().map(|spread| ReportedSpread {
        fragment: spread.record.path.clone(),
        alias: spread.alias.clone(),
        in_from: spread.in_from,
    });
    let in_arguments = expansion.in_arguments.iter().map(|fragment| ReportedSpread {
        fragment: fragment.clone(),
        alias: None,
        in_from: false,
    });
    placed.chain(in_arguments).collect()
}

/// Compile the write `call`, whose header is `header`. It has no relations
/// and no parent row, and sqlive analyzes none of it, since no live query
/// runs a write.
fn compile_write(
    context: &Context<'_>,
    call: &Call,
    header: &Header,
) -> Result<Compiled, CompileError> {
    let fail = |cause: Cause| CompileError::Call {
        location: call.location.clone(),
        concerns: header.name.clone(),
        cause,
    };
    let crate_path = context.crate_name.replace('-', "_");
    let prefix = format!("{crate_path}__{}", header.name);
    let renamed = rename::rename(&header.sql, &prefix, &[]);
    let mut entries = Entries::new();
    let spreads =
        Spreads { registry: context.registry, probe: context.probe, concerns: &header.name };
    let expansion = spread::expand(&spreads, &mut entries, false, &renamed).map_err(&fail)?;
    let statement = entries.statement(&renamed, &expansion.edits, &expansion.added);
    let sql = statement.sql.as_str();
    let tokens = lex::tokens(sql);
    let target = write::target(sql, &tokens)
        .ok_or_else(|| fail(Cause::NotAWrite { concerns: header.name.clone() }))?;
    // A spread that reads a parent row may name the table the write changes.
    let mut from = all_from_items(sql, &tokens);
    from.push(target.item.clone());
    check_spreads(&expansion.placed, &from).map_err(&fail)?;
    let prepared = context.probe.prepare(sql).map_err(|error| fail(Cause::Sqlite(error)))?;
    check_parameters(header, &prepared).map_err(&fail)?;
    let table_columns =
        context.probe.table_columns(&target.table).map_err(|error| fail(Cause::Sqlite(error)))?;
    let outline = core::outline(sql, &tokens);
    write::check_not_null(header, sql, &tokens, &target, &table_columns, &outline.items)
        .map_err(&fail)?;
    let returning = write::returning(sql, &tokens, target.item);
    let fields = columns::fields(header, &returning, &prepared, &[], context, sql, &tokens)
        .map_err(&fail)?
        .fields;
    let code = generate::write(header, sql, &fields, context.macros);
    let statements = vec![DeclaredStatement { variant: None, sql: sql.to_owned() }];
    Ok(Compiled {
        product: Product::Statement { code, fields },
        warnings: Vec::new(),
        reads: own_reads(header),
        spreads: reported(&expansion),
        variant_sql: Vec::new(),
        record: None,
        statements,
    })
}

/// The tables and views that `header`'s own SQL reads by name in FROM and
/// JOIN, at any depth. A CTE it declares, a relation it is given and a spread
/// are not among them: a spread's fragment's own SQL reads what it reads.
fn own_reads(header: &Header) -> BTreeSet<String> {
    let tokens = lex::tokens(&header.sql);
    let relations: Vec<String> =
        header.relations().iter().map(|relation| relation.name.clone()).collect();
    let own = rename::renamed_names(&header.sql, &relations);
    core::all_from_items(&header.sql, &tokens)
        .iter()
        .filter_map(core::FromItem::table)
        .filter(|name| !own.contains(*name))
        .map(str::to_owned)
        .collect()
}

/// The positions, among a fragment's columns, of those that each of its rows
/// holds a value in.
fn required(fields: &[Field], sql_alone_held: &[usize]) -> Vec<usize> {
    let mut required = sql_alone_held.to_vec();
    for field in fields {
        match &field.reading {
            _ if field.ty.is_option() => {}
            Reading::Value | Reading::Json => required.push(field.column),
            Reading::Spread { required: inner, .. } => {
                required.extend(inner.iter().map(|inner| field.column + inner));
            }
            Reading::MissingSpread { .. } => {}
        }
    }
    required.sort_unstable();
    required
}

/// The Rust path of a fragment type: its crate's name, the modules it is in
/// and its own name.
pub(crate) fn fragment_path(crate_name: &str, module: &[String], name: &str) -> String {
    let mut path = crate_name.replace('-', "_");
    for part in module {
        path.push_str("::");
        path.push_str(part);
    }
    format!("{path}::{name}")
}

/// The name of the view that the fragment at `path` is, when it reads no
/// input: its crate and name, lowercase.
pub(crate) fn view_name(path: &str) -> String {
    record_prefix(path).to_ascii_lowercase()
}

/// Whether each spread sits where its fragment can: a parent row's value
/// beside a FROM item that reads the parent's table, never in FROM itself.
fn check_spreads(placed: &[Placed], from: &[core::FromItem]) -> Result<(), Cause> {
    for spread in placed {
        let Place::Value { parent, table } = &spread.place else {
            continue;
        };
        if let Some(alias) = &spread.alias {
            let in_from = from.iter().any(|item| {
                item.table().is_none() && item.qualifier.as_deref() == Some(alias.as_str())
            });
            if in_from {
                return Err(Cause::ParentSpreadInFrom { fragment: spread.record.path.clone() });
            }
        }
        let reads = from.iter().any(|item| {
            item.qualifier.as_deref() == Some(parent.as_str())
                && item.table().is_some_and(|read| read.eq_ignore_ascii_case(table))
        });
        if !reads {
            return Err(Cause::WrongParentTable {
                fragment: spread.record.path.clone(),
                alias: parent.clone(),
                table: table.clone(),
            });
        }
    }
    Ok(())
}

/// Whether the parameters the statement reads are the ones the header
/// declares, each written `:name`.
fn check_parameters(
    header: &Header,
    prepared: &sqlive_reads::ProbedStatement,
) -> Result<(), Cause> {
    if prepared.unnamed_parameters > 0 {
        return Err(Cause::ForeignParameter {
            concerns: header.name.clone(),
            parameter: "?".to_owned(),
        });
    }
    let mut read = BTreeSet::new();
    for parameter in &prepared.parameters {
        let Some(name) = parameter.strip_prefix(':') else {
            return Err(Cause::ForeignParameter {
                concerns: header.name.clone(),
                parameter: parameter.clone(),
            });
        };
        if !header.parameters.iter().any(|declared| declared.name == name) {
            return Err(Cause::UndeclaredParameter {
                concerns: header.name.clone(),
                parameter: name.to_owned(),
            });
        }
        read.insert(name);
    }
    for declared in &header.parameters {
        if !read.contains(declared.name.as_str()) {
            return Err(Cause::UnreadParameter {
                concerns: header.name.clone(),
                parameter: declared.name.clone(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "unit_tests.rs"]
mod tests;
