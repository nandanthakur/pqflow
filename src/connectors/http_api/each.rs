//! `each`: the rows of an address that has a value of another source in it, such as the messages
//! of each ticket. There are the requests of one address for every value.
//!
//! A value is data from outside, and goes into an address that the login is sent to. So all of
//! it but letters and digits is escaped, and what would still lead to another path is an error.
//! In the body it is part of a text, and escaped as JSON does.

use crate::connectors::http_api::rows::Columns;
use crate::connectors::http_api::Body;
use crate::project::connector::Settings;
use anyhow::{bail, Context, Result};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{Column, ScalarValue};
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::prelude::{DataFrame, Expr};
use reqwest::Url;
use serde_json::value::RawValue;

/// `each = { source = "tickets", column = "id" }`.
pub(super) struct Each {
    pub(super) source: String,
    pub(super) column: String,
    /// Whether a value that a model has already isn't asked for again: see `keep`.
    pub(super) keep: bool,
    /// With `keep`, the column of the source that says when a value is to be asked for again. A
    /// model has the value only together with the newest of it.
    pub(super) changed: Option<String>,
    /// Whether the address has the value, and not only the body.
    is_in_url: bool,
}

/// The values of the column, each once and in order, and with `changed` what that column has.
pub(super) struct Values {
    pub(super) fields: Vec<Field>,
    pub(super) all: Vec<Vec<ScalarValue>>,
}

impl Each {
    pub(super) fn parse(
        value: &toml::Value,
        url: &Url,
        body: Option<&Body>,
        columns: Option<&Columns>,
    ) -> Result<Self> {
        let toml::Value::Table(table) = value else {
            bail!("each must be a table such as {{ source = \"tickets\", column = \"id\" }}");
        };
        let settings = Settings::new("each".to_string(), table.clone());
        settings.only(&["source", "column", "keep", "changed"])?;
        let source = settings.text("source")?.to_string();
        let column = settings.text("column")?.to_string();
        let keep = settings.get::<bool>("keep")?.unwrap_or(false);
        let changed = settings.get::<String>("changed")?;
        if changed.is_some() && !keep {
            bail!("changed of each needs keep = true, as without it every value is asked for in each run");
        }
        if changed.as_ref() == Some(&column) {
            bail!("changed of each is the same column as column");
        }
        let is_plain = |c: char| c.is_ascii_alphanumeric() || c == '_';
        if column.is_empty() || !column.chars().all(is_plain) {
            bail!("column of each can only have letters, digits and _");
        }
        let Some(columns) = columns else {
            bail!("each needs columns, as there may be no rows to tell them from");
        };
        for column in [&column].into_iter().chain(&changed) {
            if columns.schema().field_with_name(column).is_ok() {
                bail!(
                    "columns has \"{column}\", which is the column of each; give it another name, \
                     with from = \"/{column}\""
                );
            }
        }
        let mut each = Self {
            source,
            column,
            keep,
            changed,
            is_in_url: false,
        };
        each.is_in_url = each.fill(url, "") != *url;
        let place = each.place();
        let is_in_body = body.is_some_and(|body| body.values().any(|v| v.get().contains(&place)));
        if !each.is_in_url && !is_in_body {
            bail!(
                "each needs {place} in the path or the query of the address, or in a text of body"
            );
        }
        Ok(each)
    }

    pub(super) async fn values(&self, rows: &DataFrame) -> Result<Values> {
        let (source, column) = (&self.source, &self.column);
        let type_of = |column: &str| {
            let field = rows.schema().field_with_unqualified_name(column).ok();
            field
                .map(|field| field.data_type().clone())
                .with_context(|| format!("source '{source}' has no column \"{column}\""))
        };
        let data_type = type_of(column)?;
        let is_text = matches!(
            data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        );
        if !is_text && !data_type.is_integer() {
            bail!(
                "column \"{column}\" of source '{source}' is {data_type}; an address can have \
                 a text or a whole number"
            );
        }
        let mut fields = vec![Field::new(column, data_type, true)];
        let value = Expr::Column(Column::from_name(column));
        let values = rows.clone().filter(value.clone().is_not_null())?;
        let newest = match &self.changed {
            None => vec![],
            Some(changed) => {
                fields.push(Field::new(changed, type_of(changed)?, true));
                vec![max(Expr::Column(Column::from_name(changed))).alias(changed)]
            }
        };
        let values = values.aggregate(vec![value.clone()], newest)?;
        let batches = values.sort(vec![value.sort(true, false)])?.collect().await;
        let batches = batches.with_context(|| format!("reading source '{source}'"))?;
        let mut all = Vec::new();
        for batch in batches {
            for row in 0..batch.num_rows() {
                let values = batch.columns().iter();
                let values = values.map(|column| ScalarValue::try_from_array(column, row));
                all.push(values.collect::<Result<_, _>>()?);
            }
        }
        Ok(Values { fields, all })
    }

    /// What stands for the value in the address and the body.
    fn place(&self) -> String {
        format!("{{{}}}", self.column)
    }

    /// `body` with the value in its texts.
    pub(super) fn body(&self, body: &Body, value: &ScalarValue) -> Result<Body> {
        let text = serde_json::to_string(&value.to_string())?;
        // Without its quotes. In JSON the braces with a name in them are always inside a text.
        let text = &text[1..text.len() - 1];
        let place = self.place();
        let fields = body.iter().map(|(name, field)| {
            let field = RawValue::from_string(field.get().replace(&place, text))?;
            Ok((name.clone(), field))
        });
        fields.collect()
    }

    pub(super) fn address(&self, url: &Url, value: &ScalarValue) -> Result<Url> {
        if !self.is_in_url {
            return Ok(url.clone());
        }
        let value = value.to_string();
        // A URL takes the dots for a folder, also when they are escaped.
        if ["", ".", ".."].contains(&value.as_str()) {
            bail!("the value is empty or only dots, which an address can't have");
        }
        Ok(self.fill(url, &escaped(&value)))
    }

    /// `url` with `text` for each `{column}`, whose braces a path has escaped and a query hasn't.
    /// The server stays the same.
    fn fill(&self, url: &Url, text: &str) -> Url {
        let column = &self.column;
        let path = url.path().replace(&format!("%7B{column}%7D"), text);
        let query = url.query();
        let query = query.map(|query| query.replace(&self.place(), text));
        let mut filled = url.clone();
        filled.set_path(&path);
        filled.set_query(query.as_deref());
        filled
    }
}

fn escaped(text: &str) -> String {
    let byte = |byte: u8| match byte {
        b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z' | b'-' | b'_' | b'.' | b'~' => {
            char::from(byte).to_string()
        }
        _ => format!("%{byte:02X}"),
    };
    text.bytes().map(byte).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_stays_in_its_place() {
        let each = Each {
            source: "s".to_string(),
            column: "id".to_string(),
            keep: false,
            changed: None,
            is_in_url: true,
        };
        let url = Url::parse("https://h/a/{id}/b?k={id}&x=1").unwrap();
        let address = |value: &str| {
            let filled = each.address(&url, &ScalarValue::from(value));
            filled.map(|url| url.to_string()).ok()
        };
        let expected = |value: &str| Some(format!("https://h/a/{value}/b?k={value}&x=1"));
        assert_eq!(address("a-1"), expected("a-1"));
        assert_eq!(address("../x?y#z&w"), expected("..%2Fx%3Fy%23z%26w"));
        assert_eq!(address("é %2e"), expected("%C3%A9%20%252e"));
        assert_eq!(address("a{id}"), expected("a%7Bid%7D"));
        for refused in ["", ".", ".."] {
            assert_eq!(address(refused), None);
        }
    }
}
