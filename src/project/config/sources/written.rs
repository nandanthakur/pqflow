//! `format` of a column: how its dates, times or numbers are written.

use datafusion::arrow::datatypes::DataType;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Written {
    /// With the signs of `strftime`, such as `%d.%m.%Y`.
    Time(String),
    /// Told from how 1234.56 is written.
    Number {
        /// What is between the thousands, if anything may be.
        thousands: Option<char>,
        point: char,
    },
}

impl Written {
    /// What `format` says of a column of `data_type`.
    pub(super) fn read(format: &str, data_type: &DataType) -> Result<Self, String> {
        if matches!(data_type, DataType::Date32 | DataType::Timestamp(..)) {
            return match format.contains('%') {
                true => Ok(Self::Time(format.to_string())),
                false => Err(format!(
                    "format \"{format}\" has no % in it; write \"%d.%m.%Y\" for 31.12.2026"
                )),
            };
        }
        if !data_type.is_numeric() {
            return Err("format is for a date, a timestamp or a number".into());
        }
        let wrong = || {
            format!(
                "format \"{format}\" doesn't say how 1234.56 is written; write it so, such as \
                 \"1.234,56\" or \"1234,56\""
            )
        };
        let rest = format.strip_prefix('1').ok_or_else(wrong)?;
        let (thousands, rest) = one_before(rest, "234").ok_or_else(wrong)?;
        let (point, rest) = one_before(rest, "56").ok_or_else(wrong)?;
        let point = point.filter(|_| rest.is_empty()).ok_or_else(wrong)?;
        let is_sign = |c: char| !c.is_alphanumeric() && !"+-".contains(c);
        let fits = is_sign(point) && thousands.is_none_or(|c| is_sign(c) && c != point);
        fits.then_some(Self::Number { thousands, point })
            .ok_or_else(wrong)
    }

    /// As in the config.
    pub(crate) fn text(&self) -> String {
        match self {
            Self::Time(format) => format.clone(),
            Self::Number { thousands, point } => {
                let thousands = thousands.map(String::from).unwrap_or_default();
                format!("1{thousands}234{point}56")
            }
        }
    }

    /// The number `text` as `1234.56`. `None` if it is written in another way.
    pub(crate) fn plain(&self, text: &str) -> Option<String> {
        let Self::Number { thousands, point } = self else {
            return None;
        };
        let (sign, digits) = match text.strip_prefix(['-', '+']) {
            Some(digits) if text.starts_with('-') => ("-", digits),
            Some(digits) => ("", digits),
            None => ("", text),
        };
        let (whole, decimals) = match digits.split_once(*point) {
            Some((whole, decimals)) => (whole, Some(decimals)),
            None => (digits, None),
        };
        let is_between = |c: char| {
            let is_space = |c: char| c == ' ' || c == '\u{a0}' || c == '\u{202f}';
            thousands.is_some_and(|wanted| c == wanted || (is_space(wanted) && is_space(c)))
        };
        let are_digits = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
        let groups: Vec<&str> = whole.split(is_between).collect();
        // Groups of another size say that the sign isn't for thousands here: `1.5` is no 15.
        let is_whole = match groups.as_slice() {
            [whole] => are_digits(whole),
            [first, rest @ ..] => {
                are_digits(first)
                    && first.len() <= 3
                    && rest
                        .iter()
                        .all(|group| are_digits(group) && group.len() == 3)
            }
            [] => false,
        };
        if !is_whole || !decimals.is_none_or(are_digits) {
            return None;
        }
        let decimals = decimals.map(|d| format!(".{d}")).unwrap_or_default();
        Some(format!("{sign}{}{decimals}", groups.concat()))
    }
}

/// The character before `text` at the start of `all`, if there is one, and what is after it.
fn one_before<'a>(all: &'a str, text: &str) -> Option<(Option<char>, &'a str)> {
    if let Some(rest) = all.strip_prefix(text) {
        return Some((None, rest));
    }
    let mut chars = all.chars();
    let first = chars.next()?;
    Some((Some(first), chars.as_str().strip_prefix(text)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    const NUMBER: DataType = DataType::Float64;

    #[test]
    fn a_number_is_read_as_the_example_is_written() {
        for (format, text, expected) in [
            ("1.234,56", "1.234,56", Some("1234.56")),
            ("1.234,56", "1234,5", Some("1234.5")),
            ("1.234,56", "-1.234.567", Some("-1234567")),
            ("1.234,56", "+7", Some("7")),
            ("1.234,56", "12.50", None),
            ("1.234,56", "1.5", None),
            ("1.234,56", "1234.567", None),
            ("1.234,56", "1,234.56", None),
            ("1.234,56", "5,", None),
            ("1.234,56", "-", None),
            ("1.234,56", "1,5 €", None),
            ("1234,56", "1.234,56", None),
            ("1234,56", "1234,56", Some("1234.56")),
            ("1,234.56", "1,234,567.8", Some("1234567.8")),
            ("1 234,56", "1\u{a0}234,56", Some("1234.56")),
            ("1'234.56", "1'234.56", Some("1234.56")),
        ] {
            let written = Written::read(format, &NUMBER).unwrap();
            assert_eq!(written.text(), format);
            assert_eq!(written.plain(text).as_deref(), expected, "{format}: {text}");
        }
    }

    #[test]
    fn a_format_that_says_nothing_is_an_error() {
        for format in [
            "",
            "1234",
            "%d",
            "1,234,56",
            "1x234,56",
            "#.##0,00",
            "1.234,567",
            "1-234,56",
        ] {
            assert!(Written::read(format, &NUMBER).is_err(), "{format}");
        }
        assert!(Written::read("dd.mm.yyyy", &DataType::Date32).is_err());
        assert!(Written::read("%d", &DataType::Utf8).is_err());
    }
}
