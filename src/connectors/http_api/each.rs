//! `each`: the rows of an address that has a value of another source in it, such as the messages
//! of each ticket. There are the requests of one address for every value.
//!
//! A value is data from outside, and goes into an address that the login is sent to. So all of
//! it but letters and digits is escaped, and what would still lead to another path is an error.

use crate::connectors::http_api::rows::Columns;
use crate::project::connector::Settings;
use anyhow::{bail, Context, Result};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{Column, ScalarValue};
use datafusion::prelude::{DataFrame, Expr};
use reqwest::Url;

/// `each = { source = "tickets", column = "id" }`.
pub(super) struct Each {
    pub(super) source: String,
    column: String,
}

/// The values of the column, each once and in order.
pub(super) struct Values {
    pub(super) field: Field,
    pub(super) all: Vec<ScalarValue>,
}

impl Each {
    pub(super) fn parse(value: &toml::Value, url: &Url, columns: Option<&Columns>) -> Result<Self> {
        let toml::Value::Table(table) = value else {
            bail!("each must be a table such as {{ source = \"tickets\", column = \"id\" }}");
        };
        let settings = Settings::new("each".to_string(), table.clone());
        settings.only(&["source", "column"])?;
        let source = settings.text("source")?.to_string();
        let column = settings.text("column")?.to_string();
        let is_plain = |c: char| c.is_ascii_alphanumeric() || c == '_';
        if column.is_empty() || !column.chars().all(is_plain) {
            bail!("column of each can only have letters, digits and _");
        }
        let Some(columns) = columns else {
            bail!("each needs columns, as there may be no rows to tell them from");
        };
        if columns.schema().field_with_name(&column).is_ok() {
            bail!(
                "columns has \"{column}\", which is the column of each; give it another name, \
                 with from = \"/{column}\""
            );
        }
        let each = Self { source, column };
        if each.fill(url, "") == *url {
            bail!(
                "each needs {{{}}} in the path or the query of the address",
                each.column
            );
        }
        Ok(each)
    }

    pub(super) async fn values(&self, rows: &DataFrame) -> Result<Values> {
        let (source, column) = (&self.source, &self.column);
        let field = rows.schema().field_with_unqualified_name(column);
        let field = field
            .ok()
            .with_context(|| format!("source '{source}' has no column \"{column}\""))?;
        let data_type = field.data_type();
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
        let field = Field::new(column, data_type.clone(), true);
        let value = Expr::Column(Column::from_name(column));
        let values = rows.clone().filter(value.clone().is_not_null())?;
        let values = values.select([value.clone()])?.distinct()?;
        let batches = values.sort(vec![value.sort(true, false)])?.collect().await;
        let batches = batches.with_context(|| format!("reading source '{source}'"))?;
        let mut all = Vec::new();
        for batch in batches {
            for row in 0..batch.num_rows() {
                all.push(ScalarValue::try_from_array(batch.column(0), row)?);
            }
        }
        Ok(Values { field, all })
    }

    pub(super) fn address(&self, url: &Url, value: &ScalarValue) -> Result<Url> {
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
        let query = query.map(|query| query.replace(&format!("{{{column}}}"), text));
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
