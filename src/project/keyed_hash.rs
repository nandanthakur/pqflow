//! `hmac(text, 'name')`: a hash that only somebody with the key `name` of `[keys]` can make again,
//! so it is a pseudonym where a plain hash of an email address isn't.
//!
//! The SQL has only the name of the key. No plan, error or state has more: the state has a mark
//! (`mark`) that differs for another key.
//!
//! Tests: `tests/it/keyed_hash.rs`.

use crate::project::config::vars::{key_entry, Value, Values};
use crate::project::config::Keys;
use anyhow::bail;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{exec_err, plan_err};
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::functions::crypto::sha256;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Value as SqlValue, Visit, Visitor,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::sync::Arc;

pub(super) const NAME: &str = "hmac";

pub(super) fn function(keys: &Keys) -> ScalarUDF {
    let signature = Signature::user_defined(Volatility::Immutable);
    let keys = keys.clone();
    Hmac { keys, signature }.into()
}

/// What a model has of the keys in its SQL.
pub(super) struct KeysUsed {
    pub(super) marks: Values,
    pub(super) missing: Option<String>,
}

impl KeysUsed {
    pub(super) fn of(sql: &str, keys: &Keys) -> anyhow::Result<Self> {
        let (mut marks, mut missing) = (Values::new(), None);
        for name in keys_used(sql)? {
            match keys.get(&name) {
                Ok(key) => {
                    marks.insert(key_entry(&name), Value::string(&mark(key)?));
                }
                Err(why) if !keys.has(&name) => bail!("{why}"),
                Err(why) => missing = Some(why),
            }
        }
        Ok(Self { marks, missing })
    }
}

/// The names of the keys that `sql` uses. SQL that can't be parsed fails elsewhere.
fn keys_used(sql: &str) -> anyhow::Result<BTreeSet<String>> {
    #[derive(Default)]
    struct Found {
        names: BTreeSet<String>,
        is_unclear: bool,
    }
    impl Visitor for Found {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            let Expr::Function(function) = expr else {
                return ControlFlow::Continue(());
            };
            if function.name.to_string().to_lowercase() == NAME {
                match key_name(&function.args) {
                    Some(name) => _ = self.names.insert(name.to_string()),
                    None => self.is_unclear = true,
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut found = Found::default();
    if let Ok(statements) = Parser::parse_sql(&GenericDialect {}, sql) {
        let _ = statements.visit(&mut found);
    }
    match found.is_unclear {
        true => bail!("{USE}"),
        false => Ok(found.names),
    }
}

const USE: &str = "hmac needs a text and the name of a key in [keys], as in hmac(email, \
                   'pseudonyms'); the name can't be a column or a variable";

fn key_name(args: &FunctionArguments) -> Option<&str> {
    let FunctionArguments::List(list) = args else {
        return None;
    };
    match list.args.as_slice() {
        [_, FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(name)))] => match &name.value {
            SqlValue::SingleQuotedString(name) => Some(name),
            _ => None,
        },
        _ => None,
    }
}

/// What the state has of a key, to notice another one. It costs as many hashes as `ROUNDS` to
/// try whether a guess is right, as with a password that is stored.
fn mark(key: &str) -> Result<String> {
    const ROUNDS: u32 = 10_000;
    let rounds = (0..ROUNDS).map(|n| Some(format!("pqflow key mark {n}")));
    let hashes = hmac(key, rounds)?;
    let all: Vec<u8> = hashes.iter().flatten().flatten().copied().collect();
    let mark = hash(BinaryArray::from_iter_values([all]))?;
    let hex = mark.value(0).iter().map(|byte| format!("{byte:02x}"));
    Ok(hex.collect())
}

/// HMAC with SHA-256, as RFC 2104 has it. `None` stays `None`.
fn hmac<T: AsRef<[u8]>>(key: &str, texts: impl Iterator<Item = Option<T>>) -> Result<BinaryArray> {
    const BLOCK: usize = 64;
    let mut block = match key.len() > BLOCK {
        true => hash(BinaryArray::from_iter_values([key]))?
            .value(0)
            .to_vec(),
        false => key.as_bytes().to_vec(),
    };
    block.resize(BLOCK, 0);
    let pad = |with: u8| block.iter().map(|b| b ^ with).collect::<Vec<u8>>();
    let (inner, outer) = (pad(0x36), pad(0x5c));
    let inner = texts.map(|text| text.map(|text| [&inner, text.as_ref()].concat()));
    let inner = hash(inner.collect())?;
    let outer = inner
        .iter()
        .map(|hash| hash.map(|hash| [&outer, hash].concat()));
    hash(outer.collect())
}

fn hash(values: BinaryArray) -> Result<BinaryArray> {
    let field: FieldRef = Arc::new(Field::new("hash", DataType::Binary, true));
    let args = ScalarFunctionArgs {
        number_rows: values.len(),
        args: vec![ColumnarValue::Array(Arc::new(values))],
        arg_fields: vec![Arc::clone(&field)],
        return_field: field,
        config_options: Arc::new(ConfigOptions::default()),
    };
    let rows = args.number_rows;
    let hashes = sha256().inner().invoke_with_args(args)?.into_array(rows)?;
    Ok(hashes.as_binary().clone())
}

/// `Debug` prints the names of the keys only.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Hmac {
    keys: Keys,
    signature: Signature,
}

impl ScalarUDFImpl for Hmac {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let name = args.scalar_arguments.get(1).copied().flatten();
        match name.and_then(|name| name.try_as_str().flatten()) {
            Some(name) if self.keys.has(name) => {
                Ok(Arc::new(Field::new(NAME, DataType::Binary, true)))
            }
            Some(name) => match self.keys.get(name) {
                Err(why) => plan_err!("{why}"),
                Ok(_) => unreachable!("a key that isn't there has no value"),
            },
            None => plan_err!("{USE}"),
        }
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [text, name] if (text.is_string() || text.is_null()) && name.is_string() => {
                // The name as it is: a cast around it would hide that it is a fixed text.
                Ok(vec![DataType::Utf8, name.clone()])
            }
            _ => plan_err!("{USE}"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [text, ColumnarValue::Scalar(name)] = args.args.as_slice() else {
            return exec_err!("{USE}");
        };
        let name = name.try_as_str().flatten().unwrap_or_default();
        let key = (self.keys.get(name)).map_err(DataFusionError::Execution)?;
        let is_one = matches!(text, ColumnarValue::Scalar(_));
        let texts = text.to_array(if is_one { 1 } else { args.number_rows })?;
        let hashes: ArrayRef = Arc::new(hmac(key, texts.as_string::<i32>().iter())?);
        Ok(match is_one {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&hashes, 0)?),
            false => ColumnarValue::Array(hashes),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(key: &str, text: &str) -> String {
        let hashes = hmac(key, [Some(text)].into_iter()).unwrap();
        hashes.value(0).iter().map(|b| format!("{b:02x}")).collect()
    }

    /// Each as `openssl dgst -sha256 -hmac` gives it.
    #[test]
    fn it_is_the_hash_that_others_give() {
        for (key, text, expected) in [
            (
                "key",
                "ann@example.com",
                "9e477c88a643485898d5bad53f82b84a26a0d030f5639ec82b492b8dbae118a7",
            ),
            (
                "key",
                "",
                "5d5d139563c95b5967b9bd9a8c9b233a9dedb45072794cd232dc1b74832607d0",
            ),
            (
                &"k".repeat(64),
                "ü",
                "8ba48cee5c9287f2f376217e7d20c213094067076977abaf44b3c2aebfd5bfbf",
            ),
            (
                &"k".repeat(65),
                "ü",
                "aade33774bb05a4e1f3ef3bb511e4fbb09bd8f25587e40acb9b3f4ee8031c06b",
            ),
        ] {
            assert_eq!(hex(key, text), expected, "{text}");
        }
    }

    #[test]
    fn another_key_has_another_mark() {
        let one = mark("one").unwrap();
        assert_eq!(one.len(), 64);
        assert_eq!(one, mark("one").unwrap());
        assert_ne!(one, mark("two").unwrap());
    }

    #[test]
    fn the_keys_of_a_model_are_in_its_sql() {
        let names = |sql| keys_used(sql).map(|names| names.into_iter().collect::<Vec<_>>());
        let sql = "SELECT HMAC(a, 'b'), lower('hmac(a, c)') FROM t WHERE hmac(x, 'a') > y";
        assert_eq!(names(sql).unwrap(), ["a", "b"]);
        assert!(names("SELECT sha256(a) FROM t").unwrap().is_empty());
        for sql in [
            "SELECT hmac(a, b) FROM t",
            "SELECT hmac(a) FROM t",
            "SELECT hmac(a, $key) FROM t",
        ] {
            assert!(names(sql).is_err(), "{sql}");
        }
    }
}
