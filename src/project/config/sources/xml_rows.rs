//! `rows` of an XML source and `from` of its columns: which elements are rows, and where in them
//! the values are. Names count without their prefix, so `cbc:ID` is `ID`.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct XmlRows {
    /// The names of the elements from the root of a file down to a row.
    pub path: Vec<String>,
    pub values: Vec<XmlValue>,
}

/// Where a column has its value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct XmlValue {
    pub column: String,
    /// Without one it is the attribute of the row with the name of the column, else the element.
    pub from: Option<XmlPath>,
}

/// A path from a row: up first, and down from there. Without an attribute, the value is the text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct XmlPath {
    pub up: usize,
    pub down: Vec<String>,
    pub attribute: Option<String>,
}

impl XmlRows {
    pub(super) fn read(table: &toml::Table, values: Vec<XmlValue>) -> Result<Self, String> {
        let example = "such as \"/orders/order\"";
        let rows = match table.get("rows") {
            None => {
                return Err(format!(
                    "an XML file needs rows, the path of the elements that are rows, {example}"
                ))
            }
            Some(rows) => rows.as_str().and_then(|rows| {
                let names = rows.strip_prefix('/')?.split('/').map(name);
                names.collect::<Option<Vec<_>>>()
            }),
        };
        let path = rows.ok_or_else(|| {
            format!("rows must be the path of an element from the root of the file, {example}")
        })?;
        let is_outside =
            |value: &&XmlValue| value.from.as_ref().is_some_and(|f| f.up >= path.len());
        if let Some(value) = values.iter().find(is_outside) {
            return Err(format!(
                "from of column \"{}\" goes up further than the root of the file",
                value.column
            ));
        }
        if values.is_empty() {
            return Err("an XML file needs columns".into());
        }
        Ok(Self { path, values })
    }
}

impl XmlPath {
    /// Reads `from` of a column: `.`, `@id`, `address/city` or `../number`.
    pub(super) fn read(from: &str) -> Option<Self> {
        let mut parts: Vec<&str> = from.split('/').collect();
        if parts == ["."] {
            parts.clear();
        }
        let up = parts.iter().take_while(|part| **part == "..").count();
        parts.drain(..up);
        let attribute = match parts.last().and_then(|last| last.strip_prefix('@')) {
            Some(attribute) => {
                parts.pop();
                Some(name(attribute)?)
            }
            None => None,
        };
        let down = parts.into_iter().map(name).collect::<Option<_>>()?;
        Some(Self {
            up,
            down,
            attribute,
        })
    }
}

/// A name without its prefix. What else XPath has isn't supported, and no name either.
fn name(text: &str) -> Option<String> {
    let name = text.rsplit(':').next().unwrap_or(text);
    let is_name = name.starts_with(|c: char| c.is_alphabetic() || c == '_')
        && !name.contains(|c: char| c.is_whitespace() || "[]()*@=|<>&\"'".contains(c));
    is_name.then(|| name.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_go_up_first_and_then_down() {
        let read = |from| XmlPath::read(from).map(|p| (p.up, p.down.join(" "), p.attribute));
        let at = |up, down: &str, attribute: Option<&str>| {
            Some((up, down.to_string(), attribute.map(str::to_string)))
        };
        assert_eq!(read("."), at(0, "", None));
        assert_eq!(read(".."), at(1, "", None));
        assert_eq!(read("@xsi:type"), at(0, "", Some("type")));
        assert_eq!(read("cac:Item/cbc:Name"), at(0, "Item Name", None));
        assert_eq!(read("../../a/@b"), at(2, "a", Some("b")));
        for wrong in [
            "", "/a", "a/", "a/..", "./a", "@a/b", "a[1]", "*", "@", "text()",
        ] {
            assert_eq!(read(wrong), None, "{wrong}");
        }
    }
}
