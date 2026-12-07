//! A read's choice: the parameter whose type is a `choice!` of the crate,
//! which binds no value and picks the column that each `{parameter}` marker of
//! the read's SQL stands for, so the read has one statement for each variant
//! of its choice (`SPEC.md`, section 5).

use std::collections::BTreeMap;
use std::ops::Range;

use super::error::Cause;
use super::header::{Choice, Header, Parameter};
use super::lex::{self, Kind};

/// The choices of a crate, by the Rust path of their enum.
pub(crate) type Choices = BTreeMap<String, Choice>;

/// A read's choice parameter, whose type is the choice's path as the header
/// writes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ChoiceParameter(pub(crate) Parameter);

impl ChoiceParameter {
    /// The value `variant` as Rust writes it: the choice's path and the
    /// variant.
    pub(crate) fn path(&self, variant: &str) -> String {
        format!("{}::{variant}", self.0.ty.0)
    }

    /// The value `variant` as an error or a warning names it, such as
    /// `sort = Sort::Title`.
    pub(crate) fn label(&self, variant: &str) -> String {
        let path = &self.0.ty.0;
        let choice = path.rsplit_once("::").map_or(path.as_str(), |(_, name)| name);
        format!("{} = {choice}::{variant}", self.0.name)
    }
}

/// A call's SQL as one statement compiles it.
pub(crate) struct Edited {
    /// The call's header with each marker replaced by its column, and only
    /// the parameters the statement binds.
    pub(crate) header: Header,
    /// The edits that make the SQL of `header` of the SQL the call writes.
    pub(crate) edits: Vec<(Range<usize>, String)>,
}

impl Edited {
    /// The SQL of the call `header`, which takes no choice, as it writes it.
    pub(crate) fn whole(header: &Header) -> Self {
        Self { header: header.clone(), edits: Vec::new() }
    }
}

/// The statements of a read.
pub(crate) enum Statements {
    /// A read that takes no choice has one statement, its SQL as it writes
    /// it.
    One,
    /// A read with a choice has a statement for each variant of the choice.
    Chosen {
        parameter: ChoiceParameter,
        /// Each variant's name and statement, in the choice's order.
        variants: Vec<(String, Edited)>,
    },
}

/// A `{name}` marker of a call's SQL.
struct Marker {
    name: String,
    range: Range<usize>,
}

/// The `{name}` markers of `sql`: a `{`, a name and a `}` with nothing
/// between them.
fn markers(sql: &str) -> Vec<Marker> {
    let tokens = lex::tokens(sql);
    tokens
        .windows(3)
        .filter(|three| {
            three[0].is_symbol(sql, '{')
                && three[1].kind == Kind::Word
                && three[2].is_symbol(sql, '}')
                && three[0].range.end == three[1].range.start
                && three[1].range.end == three[2].range.start
        })
        .map(|three| Marker {
            name: three[1].text(sql).to_owned(),
            range: three[0].range.start..three[2].range.end,
        })
        .collect()
}

/// The parameters of `header` whose type `choice_of` finds among the crate's
/// choices, each with its choice.
fn choices(
    header: &Header,
    choice_of: impl Fn(&Parameter) -> Option<Choice>,
) -> Vec<(&Parameter, Choice)> {
    let with_choice = |parameter| choice_of(parameter).map(|choice| (parameter, choice));
    header.parameters.iter().filter_map(with_choice).collect()
}

/// Whether the fragment or write `header` takes no choice: no parameter of a
/// choice's type and no marker.
pub(crate) fn refuse(
    header: &Header,
    choice_of: impl Fn(&Parameter) -> Option<Choice>,
) -> Result<(), Cause> {
    if choices(header, choice_of).is_empty() && markers(&header.sql).is_empty() {
        Ok(())
    } else {
        Err(Cause::ChoiceOutsideRead { concerns: header.name.clone() })
    }
}

/// The statements of the read `header`: one for each variant of its choice
/// parameter, whose type `choice_of` finds among the crate's choices, or its
/// one statement when it has none.
pub(crate) fn statements(
    header: &Header,
    choice_of: impl Fn(&Parameter) -> Option<Choice>,
) -> Result<Statements, Cause> {
    let concerns = || header.name.clone();
    let choices = choices(header, choice_of);
    let markers = markers(&header.sql);
    let found = match &choices[..] {
        [] => None,
        [one] => Some(one),
        [_, (second, _), ..] => {
            return Err(Cause::SecondChoice {
                concerns: concerns(),
                parameter: second.name.clone(),
            });
        }
    };
    let is_choice = |name: &str| found.is_some_and(|(parameter, _)| parameter.name == name);
    if let Some(marker) = markers.iter().find(|marker| !is_choice(&marker.name)) {
        return Err(Cause::NotAChoice { concerns: concerns(), parameter: marker.name.clone() });
    }
    let Some((parameter, choice)) = found else {
        return Ok(Statements::One);
    };
    if markers.is_empty() {
        return Err(Cause::UnusedChoice {
            concerns: concerns(),
            parameter: parameter.name.clone(),
        });
    }
    let tokens = lex::tokens(&header.sql);
    let bound = format!(":{}", parameter.name);
    let binds =
        |token: &lex::Token| token.kind == Kind::Parameter && token.text(&header.sql) == bound;
    if tokens.iter().any(binds) {
        return Err(Cause::ChoiceBound { concerns: concerns(), parameter: parameter.name.clone() });
    }
    let parameters: Vec<Parameter> =
        header.parameters.iter().filter(|other| other.name != parameter.name).cloned().collect();
    let variants = choice
        .variants
        .iter()
        .map(|variant| {
            let edits: Vec<(Range<usize>, String)> = markers
                .iter()
                .map(|marker| (marker.range.clone(), variant.column.clone()))
                .collect();
            let sql = lex::apply(&header.sql, &edits);
            let header = Header { sql, parameters: parameters.clone(), ..header.clone() };
            (variant.name.clone(), Edited { header, edits })
        })
        .collect();
    Ok(Statements::Chosen { parameter: ChoiceParameter((*parameter).clone()), variants })
}

#[cfg(test)]
#[path = "choice_tests.rs"]
mod tests;
