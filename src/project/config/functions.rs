//! `[functions]`: expressions that the SQL of the project uses by name.
//!
//! A call is replaced by the expression before anything else reads the SQL. So the tables and
//! variables of a model, its lineage, its fingerprint and a cluster need to know nothing of them.
//! Only the calls change: the rest of the text, its comments too, stays as it was written.
//!
//! An expression has no names but its arguments. Else it could mean another column in each model,
//! or a column of its own where the caller's was meant.
//!
//! Tests: `tests/it/functions.rs`.

use anyhow::{anyhow, bail, Context, Result};
use datafusion::sql::sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, Query, Select,
    SelectItem, Visit, Visitor,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, Tokenizer};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::{ControlFlow, Range};

/// Name -> what it stands for, without calls of the others.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "BTreeMap<String, Written>")]
pub struct Functions(BTreeMap<String, Body>);

/// A function as it is in `pqflow.toml`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Written {
    #[serde(default)]
    args: Vec<String>,
    sql: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Body {
    args: usize,
    parts: Vec<Part>,
}

/// A piece of an expression.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Text(String),
    /// Where the argument with this number goes.
    Arg(usize),
}

/// The SQL of a model that uses functions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Expanded {
    pub(crate) sql: String,
    pub(crate) shared: Shared,
}

/// What the SQL was before functions and masks were put into it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Shared {
    pub(crate) written: String,
    /// Those that it calls.
    pub(super) functions: BTreeSet<String>,
    /// The table of `[columns]` that masks it, if one does.
    pub(super) masks: Option<String>,
}

impl Shared {
    /// The functions and masks, to put behind the name of a model in an error.
    pub(crate) fn shown(&self) -> String {
        let names: Vec<&str> = self.functions.iter().map(String::as_str).collect();
        let functions = (!names.is_empty()).then(|| format!("{} of [functions]", names.join(", ")));
        let masks = self.masks.as_ref();
        let masks = masks.map(|table| format!("the masks of [columns.{table}]"));
        let all: Vec<String> = functions.into_iter().chain(masks).collect();
        format!(", with {} in its SQL", all.join(" and "))
    }
}

impl TryFrom<BTreeMap<String, Written>> for Functions {
    type Error = String;

    fn try_from(written: BTreeMap<String, Written>) -> Result<Self, String> {
        let mut functions = Self::default();
        for name in written.keys() {
            let read = functions.add(name, &written, &mut Vec::new());
            read.map_err(|e| format!("{e:#}"))?;
        }
        Ok(functions)
    }
}

impl Functions {
    pub(crate) fn names(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }

    /// Reads the function `name` after those that it calls; `callers` are the ones that led here.
    fn add(
        &mut self,
        name: &str,
        all: &BTreeMap<String, Written>,
        callers: &mut Vec<String>,
    ) -> Result<()> {
        if self.0.contains_key(name) {
            return Ok(());
        }
        if callers.iter().any(|caller| caller == name) {
            bail!("[functions] {name} calls itself, through its own sql or that of another");
        }
        callers.push(name.to_string());
        let written = &all[name];
        let body = check_name(name).and_then(|()| {
            let called = called(&expression(&written.sql)?);
            for other in called.iter().filter(|other| all.contains_key(*other)) {
                self.add(other, all, callers)?;
            }
            self.body(written)
        });
        // One that calls a broken one has nothing to add.
        let body = body.map_err(|e| match e.to_string().starts_with("[functions]") {
            true => e,
            false => anyhow!("[functions] {name}: {e:#}"),
        })?;
        callers.pop();
        self.0.insert(name.to_string(), body);
        Ok(())
    }

    fn body(&self, written: &Written) -> Result<Body> {
        let mut args = BTreeMap::new();
        for (i, arg) in written.args.iter().enumerate() {
            check_name(arg).context("args")?;
            if args.insert(arg.as_str(), i).is_some() {
                bail!("args has \"{arg}\" twice");
            }
        }
        let mut calls = Calls::of(self);
        let _ = expression(&written.sql)?.visit(&mut calls);
        let sql = self.replaced(&written.sql, calls)?;
        let mut names = Names::default();
        if let ControlFlow::Break(why) = expression(&sql)?.visit(&mut names) {
            bail!("sql {why}");
        }
        let text = Text::of(&sql)?;
        let mut parts = Vec::new();
        let mut at = 0;
        for name in &names.found {
            let Some(arg) = args.get(normal(name).as_str()) else {
                bail!("sql has the name \"{name}\", which is not one of its args");
            };
            let place = text.token_at(name.span.start)?;
            parts.push(Part::Text(sql[at..place.start].to_string()));
            parts.push(Part::Arg(*arg));
            at = place.end;
        }
        parts.push(Part::Text(sql[at..].to_string()));
        let used = |arg: &usize| parts.contains(&Part::Arg(*arg));
        if let Some((arg, _)) = args.iter().find(|(_, i)| !used(i)) {
            bail!("sql doesn't use its argument \"{arg}\"");
        }
        let args = args.len();
        Ok(Body { args, parts })
    }

    /// `sql` with the calls replaced, `None` when it has none. SQL that can't be parsed has none
    /// either: what reads it next says what is wrong with it.
    pub(crate) fn expand(&self, sql: &str) -> Result<Option<Expanded>> {
        if self.0.is_empty() {
            return Ok(None);
        }
        let mut calls = Calls::of(self);
        if let Ok(statements) = Parser::parse_sql(&GenericDialect {}, sql) {
            let _ = statements.visit(&mut calls);
        }
        let functions: BTreeSet<_> = calls.found.iter().map(|call| call.name.clone()).collect();
        if calls.wrong.is_none() && functions.is_empty() {
            return Ok(None);
        }
        let written = sql.to_string();
        let sql = self.replaced(sql, calls)?;
        let shared = Shared {
            written,
            functions,
            masks: None,
        };
        Ok(Some(Expanded { sql, shared }))
    }

    /// `expand` for SQL that is only run, and not kept.
    pub(crate) fn expanded(&self, sql: &str) -> Result<String> {
        let expanded = self.expand(sql)?;
        Ok(expanded.map_or_else(|| sql.to_string(), |expanded| expanded.sql))
    }

    /// `sql` with the `calls` in it replaced.
    fn replaced(&self, sql: &str, calls: Calls<'_>) -> Result<String> {
        if let Some(wrong) = calls.wrong {
            bail!(wrong);
        }
        if calls.found.is_empty() {
            return Ok(sql.to_string());
        }
        let text = Text::of(sql)?;
        let mut at = BTreeMap::new();
        for call in &calls.found {
            at.insert(text.index_at(call.start)?, call);
        }
        let text = Replacing {
            text: &text,
            functions: self,
            at,
        };
        text.part(0..text.text.tokens.len(), false)
    }
}

/// A name that is the same with and without quotes.
fn check_name(name: &str) -> Result<()> {
    let is_plain = name.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
        && !name.contains(|c: char| !(c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'));
    if !is_plain {
        bail!("the name \"{name}\" must have only small letters, digits and _, and start with no digit");
    }
    // Words of SQL, such as `not` and `interval`, are read in their own way.
    let parsed = expression(&format!("{name}(1)"));
    let is_call = matches!(&parsed, Ok(Expr::Function(f)) if f.name.to_string() == name);
    let is_column = matches!(expression(name), Ok(Expr::Identifier(_)));
    if !is_call || !is_column {
        bail!("\"{name}\" is a word of SQL, and can't be a name here");
    }
    Ok(())
}

pub(super) fn expression(sql: &str) -> Result<Expr> {
    let mut parser = Parser::new(&GenericDialect {}).try_with_sql(sql)?;
    let expression = parser.parse_expr()?;
    let next = parser.peek_token();
    if next.token != Token::EOF {
        bail!(
            "sql must be one expression, and has more from \"{}\" on",
            next.token
        );
    }
    Ok(expression)
}

/// A name as DataFusion compares it.
fn normal(name: &Ident) -> String {
    match name.quote_style {
        Some(_) => name.value.clone(),
        None => name.value.to_lowercase(),
    }
}

/// The function that a call names, unless it is one of a schema.
fn name_of(function: &Function) -> Option<&Ident> {
    match function.name.0.as_slice() {
        [name] => name.as_ident(),
        _ => None,
    }
}

/// The names of all functions in `expression`.
fn called(expression: &Expr) -> BTreeSet<String> {
    struct All(BTreeSet<String>);
    impl Visitor for All {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            if let Expr::Function(function) = expr {
                self.0.extend(name_of(function).map(normal));
            }
            ControlFlow::Continue(())
        }
    }
    let mut all = All(BTreeSet::new());
    let _ = expression.visit(&mut all);
    all.0
}

/// The columns that an expression names, in the order of its text. Breaks at what none can have.
#[derive(Default)]
struct Names {
    found: Vec<Ident>,
}

impl Visitor for Names {
    type Break = String;

    fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<String> {
        ControlFlow::Break("has a SELECT, and can only be an expression".into())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<String> {
        match expr {
            Expr::Identifier(name) => self.found.push(name.clone()),
            Expr::CompoundIdentifier(_) | Expr::CompoundFieldAccess { .. } => {
                return ControlFlow::Break(format!("has \"{expr}\", and can only name its args"));
            }
            Expr::Lambda(_) => {
                return ControlFlow::Break("has a function in it, which isn't supported".into())
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _: &Expr) -> ControlFlow<String> {
        self.found.sort_by_key(|name| name.span.start);
        ControlFlow::Continue(())
    }
}

struct Call {
    name: String,
    start: Location,
    /// Whether it is a column of a SELECT that has no name of its own.
    is_column: bool,
}

/// The calls of the project's functions in a parsed SQL text.
struct Calls<'a> {
    functions: &'a Functions,
    found: Vec<Call>,
    columns: BTreeSet<Location>,
    /// What is wrong with the first one that is.
    wrong: Option<String>,
}

impl<'a> Calls<'a> {
    fn of(functions: &'a Functions) -> Self {
        Self {
            functions,
            found: Vec::new(),
            columns: BTreeSet::new(),
            wrong: None,
        }
    }
}

impl Visitor for Calls<'_> {
    type Break = ();

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        let columns = select.projection.iter().filter_map(|item| match item {
            SelectItem::UnnamedExpr(Expr::Function(function)) => name_of(function),
            _ => None,
        });
        self.columns.extend(columns.map(|name| name.span.start));
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        let Expr::Function(function) = expr else {
            return ControlFlow::Continue(());
        };
        let Some(ident) = name_of(function) else {
            return ControlFlow::Continue(());
        };
        let name = normal(ident);
        let Some(body) = self.functions.0.get(&name) else {
            return ControlFlow::Continue(());
        };
        if let Err(why) = check_call(function, body.args) {
            self.wrong = Some(format!("{expr}: the function {name} of [functions] {why}"));
            return ControlFlow::Break(());
        }
        let start = ident.span.start;
        let is_column = self.columns.contains(&start);
        self.found.push(Call {
            name,
            start,
            is_column,
        });
        ControlFlow::Continue(())
    }
}

fn check_call(call: &Function, args: usize) -> Result<(), String> {
    let has_more = call.over.is_some()
        || call.filter.is_some()
        || call.null_treatment.is_some()
        || !call.within_group.is_empty();
    if has_more {
        return Err("can't have OVER, FILTER or the like: put it into its sql".into());
    }
    let given = match &call.args {
        FunctionArguments::List(list)
            if list.duplicate_treatment.is_none() && list.clauses.is_empty() =>
        {
            &list.args
        }
        _ => return Err("takes only expressions".into()),
    };
    let is_plain = |arg: &FunctionArg| matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) if !matches!(expr, Expr::Lambda(_)));
    if !given.iter().all(is_plain) {
        return Err("takes only expressions".into());
    }
    if given.len() != args {
        let arguments = if args == 1 { "argument" } else { "arguments" };
        return Err(format!("takes {args} {arguments}, not {}", given.len()));
    }
    Ok(())
}

/// A SQL text with the places of its tokens.
pub(super) struct Text<'a> {
    sql: &'a str,
    pub(super) tokens: Vec<(Token, Range<usize>)>,
    at: BTreeMap<Location, usize>,
}

impl<'a> Text<'a> {
    pub(super) fn of(sql: &'a str) -> Result<Self> {
        let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize_with_location()?;
        // A line and a column count characters from 1, and a token starts where the last ended.
        let mut places = Places::of(sql);
        let mut at = BTreeMap::new();
        let mut found = Vec::with_capacity(tokens.len());
        for token in tokens {
            at.insert(token.span.start, found.len());
            let place = places.byte(token.span.start)..places.byte(token.span.end);
            found.push((token.token, place));
        }
        Ok(Self {
            sql,
            tokens: found,
            at,
        })
    }

    fn index_at(&self, location: Location) -> Result<usize> {
        let index = self.at.get(&location).copied();
        index.with_context(|| format!("no token of the SQL starts at {location}"))
    }

    fn token_at(&self, location: Location) -> Result<Range<usize>> {
        Ok(self.tokens[self.index_at(location)?].1.clone())
    }
}

/// Goes through a text once, as locations are asked for in their order.
struct Places<'a> {
    rest: std::str::CharIndices<'a>,
    length: usize,
    line: u64,
    column: u64,
}

impl<'a> Places<'a> {
    fn of(sql: &'a str) -> Self {
        Self {
            rest: sql.char_indices(),
            length: sql.len(),
            line: 1,
            column: 1,
        }
    }

    fn byte(&mut self, location: Location) -> usize {
        while (self.line, self.column) < (location.line, location.column) {
            match self.rest.next() {
                Some((_, '\n')) => (self.line, self.column) = (self.line + 1, 1),
                Some(_) => self.column += 1,
                None => return self.length,
            }
        }
        self.rest.clone().next().map_or(self.length, |(at, _)| at)
    }
}

struct Replacing<'a> {
    text: &'a Text<'a>,
    functions: &'a Functions,
    /// The calls, by the token of their name.
    at: BTreeMap<usize, &'a Call>,
}

impl Replacing<'_> {
    /// The text of `tokens`. In an argument a comment is a space: one that ends with its line
    /// would go over what follows.
    fn part(&self, tokens: Range<usize>, in_argument: bool) -> Result<String> {
        let mut out = String::new();
        let mut i = tokens.start;
        while i < tokens.end {
            let (token, place) = &self.text.tokens[i];
            if let Some(call) = self.at.get(&i) {
                let (args, end) = self.arguments(i)?;
                let args = args.into_iter().map(|arg| self.part(arg, true));
                let args = args.collect::<Result<Vec<_>>>()?;
                out.push('(');
                for part in &self.functions.0[&call.name].parts {
                    match part {
                        Part::Text(text) => out.push_str(text),
                        Part::Arg(arg) => out.push_str(&format!("({})", args[*arg].trim())),
                    }
                }
                out.push(')');
                if call.is_column {
                    out.push_str(&format!(" AS {}", call.name));
                }
                i = end;
                continue;
            }
            match token {
                Token::Whitespace(space) if in_argument && space.to_string().trim() != "" => {
                    out.push(' ');
                }
                _ => out.push_str(&self.text.sql[place.clone()]),
            }
            i += 1;
        }
        Ok(out)
    }

    /// The tokens of each argument of the call at the token `name`, and the one after the call.
    fn arguments(&self, name: usize) -> Result<(Vec<Range<usize>>, usize)> {
        let mut depth = 0;
        let mut args = Vec::new();
        let mut start = name;
        let mut is_empty = true;
        for (i, (token, _)) in self.text.tokens.iter().enumerate().skip(name + 1) {
            match token {
                Token::LParen | Token::LBracket | Token::LBrace => {
                    depth += 1;
                    if depth == 1 {
                        start = i + 1;
                        continue;
                    }
                }
                Token::RParen | Token::RBracket | Token::RBrace => depth -= 1,
                Token::Comma if depth == 1 => {
                    args.push(start..i);
                    start = i + 1;
                    continue;
                }
                Token::Whitespace(_) => continue,
                _ => {}
            }
            if depth == 0 {
                if !is_empty {
                    args.push(start..i);
                }
                return Ok((args, i + 1));
            }
            is_empty = false;
        }
        bail!("a call of a function has no end")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn functions(toml: &str) -> Functions {
        toml::from_str(toml).unwrap()
    }

    fn problem(toml: &str) -> String {
        toml::from_str::<Functions>(toml).unwrap_err().to_string()
    }

    const NET: &str = "net = { args = [\"gross\", \"rate\"], sql = \"gross / (1 + Rate)\" }\n\
                       twice = { args = [\"a\"], sql = \"net(a, 1) + a\" }\n\
                       one = { sql = \"1\" }";

    #[test]
    fn calls_are_replaced_and_the_rest_stays() {
        let functions = functions(NET);
        for (sql, expected) in [
            (
                "-- pqflow: tags = [\"ü\"]\nSELECT 'ü', NET(a, b) AS n -- net(1, 2)\nFROM t",
                "-- pqflow: tags = [\"ü\"]\nSELECT 'ü', ((a) / (1 + (b))) AS n -- net(1, 2)\nFROM t",
            ),
            ("SELECT net(a, b), 1 FROM t", "SELECT ((a) / (1 + (b))) AS net, 1 FROM t"),
            (
                "SELECT 1 FROM t WHERE net(f(x, y), -- why\n [1, 2][1]) > 1",
                "SELECT 1 FROM t WHERE ((f(x, y)) / (1 + ([1, 2][1]))) > 1",
            ),
            (
                "SELECT net(net(a, b), one()) AS n",
                "SELECT ((((a) / (1 + (b)))) / (1 + ((1)))) AS n",
            ),
            (
                "SELECT twice(rate) AS n",
                "SELECT ((((rate)) / (1 + (1))) + (rate)) AS n",
            ),
        ] {
            let expanded = functions.expand(sql).unwrap().unwrap();
            assert_eq!(expanded.sql, expected);
        }
        for sql in [
            "WITH net(a, b) AS (SELECT 1, 2) SELECT net.a, 'net(1, 2)' FROM net",
            "SELECT \"NET\"(1, 2), s.net(1, 2)",
            "SELECT FROM net(",
        ] {
            assert_eq!(functions.expand(sql).unwrap(), None, "{sql}");
        }
    }

    #[test]
    fn calls_that_cannot_be_replaced_are_refused() {
        let functions = functions(NET);
        for (sql, wanted) in [
            (
                "SELECT net(1)",
                "net(1): the function net of [functions] takes 2 arguments, not 1",
            ),
            ("SELECT net(1, 2) OVER ()", "can't have OVER"),
            ("SELECT net(DISTINCT 1, 2)", "takes only expressions"),
            ("SELECT net(*, 2)", "takes only expressions"),
        ] {
            let e = functions.expand(sql).unwrap_err().to_string();
            assert!(e.contains(wanted), "{sql}: {e}");
        }
    }

    #[test]
    fn functions_that_make_no_sense_are_refused() {
        for (toml, wanted) in [
            (
                "a = { sql = \"b(1)\" }\nb = { args = [\"x\"], sql = \"a() + x\" }",
                "calls itself",
            ),
            (
                "a = { sql = \"x + 1\" }",
                "[functions] a: sql has the name \"x\", which is not one of its args",
            ),
            (
                "a = { args = [\"x\"], sql = \"x.y\" }",
                "can only name its args",
            ),
            (
                "a = { args = [\"x\"], sql = \"1\" }",
                "doesn't use its argument \"x\"",
            ),
            (
                "a = { args = [\"x\", \"x\"], sql = \"x\" }",
                "has \"x\" twice",
            ),
            (
                "a = { args = [\"x\"], sql = \"(SELECT max(x))\" }",
                "has a SELECT",
            ),
            (
                "a = { args = [\"x\"], sql = \"x, 1\" }",
                "has more from \",\" on",
            ),
            ("a = { args = [\"x\"], sql = \"x +\" }", "[functions] a: "),
            ("A = { sql = \"1\" }", "only small letters"),
            ("not = { sql = \"1\" }", "is a word of SQL"),
            ("a = { text = \"1\" }", "unknown field"),
        ] {
            let e = problem(toml);
            assert!(e.contains(wanted), "{toml}: {e}");
        }
    }
}
