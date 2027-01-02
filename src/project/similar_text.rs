//! Functions that find the same name in two spellings: `unaccent`, named as in Postgres, and
//! `jaro_winkler_similarity`, named as in DuckDB.
//!
//! Tests: `tests/it/similar_text.rs`.

use crate::project::accents::ACCENTED;
use datafusion::arrow::array::{ArrayRef, AsArray, Float64Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::plan_err;
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::scalar::ScalarValue;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

pub(super) const NAMES: [&str; 2] = [UNACCENT, JARO_WINKLER];

const UNACCENT: &str = "unaccent";
const JARO_WINKLER: &str = "jaro_winkler_similarity";

pub(super) fn functions() -> Vec<ScalarUDF> {
    let of = |kind| ScalarUDF::from(TextFunction::new(kind));
    vec![of(Kind::Unaccent), of(Kind::JaroWinkler)]
}

/// The marks that stand after the letter they belong to, as the accent of a decomposed `é`.
const MARKS: std::ops::RangeInclusive<char> = '\u{300}'..='\u{36F}';

/// Letters that are no letter with an accent in Unicode, as Postgres writes them.
const OTHERS: [(char, &str); 27] = [
    ('Æ', "AE"),
    ('æ', "ae"),
    ('Œ', "OE"),
    ('œ', "oe"),
    ('Ø', "O"),
    ('ø', "o"),
    ('Ǿ', "O"),
    ('ǿ', "o"),
    ('Ǽ', "AE"),
    ('ǽ', "ae"),
    ('Ł', "L"),
    ('ł', "l"),
    ('Đ', "D"),
    ('đ', "d"),
    ('Ð', "D"),
    ('ð', "d"),
    ('Þ', "TH"),
    ('þ', "th"),
    ('Ħ', "H"),
    ('ħ', "h"),
    ('Ŧ', "T"),
    ('ŧ', "t"),
    ('Ŋ', "N"),
    ('ŋ', "n"),
    ('ı', "i"),
    ('ẞ', "SS"),
    ('ß', "ss"),
];

static PLAIN: LazyLock<HashMap<char, String>> = LazyLock::new(|| {
    let accented = ACCENTED
        .iter()
        .flat_map(|(plain, accented)| accented.chars().map(|letter| (letter, plain.to_string())));
    let others = OTHERS
        .iter()
        .map(|(letter, plain)| (*letter, plain.to_string()));
    accented.chain(others).collect()
});

/// Whether a mark after this letter is an accent. In other scripts it can make another letter.
fn takes_accents(letter: char) -> bool {
    letter.is_ascii_alphabetic() || ACCENTED.iter().any(|(plain, _)| *plain == letter)
}

fn unaccent(text: &str) -> Cow<'_, str> {
    if text.is_ascii() {
        return Cow::Borrowed(text);
    }
    let mut plain = String::with_capacity(text.len());
    let mut drops_marks = false;
    for letter in text.chars() {
        if MARKS.contains(&letter) {
            if !drops_marks {
                plain.push(letter);
            }
            continue;
        }
        match PLAIN.get(&letter) {
            Some(found) => {
                plain.push_str(found);
                drops_marks = true;
            }
            None => {
                plain.push(letter);
                drops_marks = takes_accents(letter);
            }
        }
    }
    Cow::Owned(plain)
}

/// Above it, the same beginning counts: it says little about two texts that are hardly alike.
const ALIKE: f64 = 0.7;
const LONGEST_BEGINNING: usize = 4;
const BEGINNING_WEIGHT: f64 = 0.1;

fn jaro_winkler(a: &str, b: &str) -> f64 {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    let jaro = jaro(&a, &b);
    if jaro <= ALIKE {
        return jaro;
    }
    let same = a.iter().zip(&b).take(LONGEST_BEGINNING);
    let same = same.take_while(|(a, b)| a == b).count();
    jaro + same as f64 * BEGINNING_WEIGHT * (1.0 - jaro)
}

/// The share of characters that both texts have at about the same place, less half of those that
/// are in another order.
fn jaro(a: &[char], b: &[char]) -> f64 {
    if a == b {
        return 1.0;
    }
    let reach = (a.len().max(b.len()) / 2).saturating_sub(1);
    let mut is_taken = vec![false; b.len()];
    let mut of_a = Vec::new();
    for (at, c) in a.iter().enumerate() {
        let from = at.saturating_sub(reach);
        let to = (at + reach + 1).min(b.len());
        if let Some(found) = (from..to).find(|&i| !is_taken[i] && b[i] == *c) {
            is_taken[found] = true;
            of_a.push(*c);
        }
    }
    if of_a.is_empty() {
        return 0.0;
    }
    let of_b = b.iter().zip(&is_taken).filter(|(_, is_taken)| **is_taken);
    let moved = of_a.iter().zip(of_b).filter(|(a, (b, _))| a != b).count();
    let (found, moved) = (of_a.len() as f64, (moved / 2) as f64);
    (found / a.len() as f64 + found / b.len() as f64 + (found - moved) / found) / 3.0
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Unaccent,
    JaroWinkler,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TextFunction {
    kind: Kind,
    signature: Signature,
}

impl TextFunction {
    fn new(kind: Kind) -> Self {
        let signature = Signature::user_defined(Volatility::Immutable);
        Self { kind, signature }
    }
}

impl ScalarUDFImpl for TextFunction {
    fn name(&self) -> &str {
        match self.kind {
            Kind::Unaccent => UNACCENT,
            Kind::JaroWinkler => JARO_WINKLER,
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(match self.kind {
            Kind::Unaccent => DataType::Utf8,
            Kind::JaroWinkler => DataType::Float64,
        })
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let name = self.name();
        let (count, needed) = match self.kind {
            Kind::Unaccent => (1, "one text"),
            Kind::JaroWinkler => (2, "two texts"),
        };
        if types.len() != count || !types.iter().all(|t| t.is_string() || t.is_null()) {
            return plan_err!("{name} needs {needed}");
        }
        Ok(vec![DataType::Utf8; count])
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let is_one = (args.args.iter()).all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let args = ColumnarValue::values_to_arrays(&args.args)?;
        let texts = args[0].as_string::<i32>();
        let result: ArrayRef = match self.kind {
            Kind::Unaccent => {
                let plain = texts.iter().map(|text| text.map(unaccent));
                Arc::new(plain.collect::<StringArray>())
            }
            Kind::JaroWinkler => {
                let pairs = texts.iter().zip(args[1].as_string::<i32>());
                let alike = pairs.map(|(a, b)| Some(jaro_winkler(a?, b?)));
                Arc::new(alike.collect::<Float64Array>())
            }
        };
        match is_one {
            true => Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?)),
            false => Ok(ColumnarValue::Array(result)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accents_go_however_they_are_written() {
        for (text, expected) in [
            ("Müller, José, Čapek", "Muller, Jose, Capek"),
            ("Jose\u{301} a\u{302}\u{301}", "Jose a"),
            ("ấ Ǟ", "a A"),
            ("Søren Łódź STRAẞE Straße", "Soren Lodz STRASSE Strasse"),
            ("Æsir þorn İstanbul ılık", "AEsir thorn Istanbul ilik"),
            ("Αθήνα", "Αθηνα"),
            ("ёлка", "елка"),
            // Another letter, and no й without something.
            ("й и\u{306} が か\u{3099}", "й и\u{306} が か\u{3099}"),
            ("plain 1,5 €", "plain 1,5 €"),
            ("\u{301}", "\u{301}"),
            ("", ""),
        ] {
            assert_eq!(unaccent(text), expected, "{text}");
        }
    }

    #[test]
    fn no_letter_has_two_plain_ones() {
        let accented: usize = ACCENTED.iter().map(|(_, all)| all.chars().count()).sum();
        assert_eq!(PLAIN.len(), accented + OTHERS.len());
    }

    /// The first six are those of Winkler's own papers.
    #[test]
    fn similar_texts_are_near_one() {
        for (a, b, expected) in [
            ("MARTHA", "MARHTA", 0.9611),
            ("DWAYNE", "DUANE", 0.84),
            ("DIXON", "DICKSONX", 0.8133),
            ("JONES", "JOHNSON", 0.8323),
            ("ABROMS", "ABRAMS", 0.9222),
            ("NICHLESON", "NICHULSON", 0.9556),
            ("Jo", "Al", 0.0),
            ("a", "", 0.0),
            ("", "", 1.0),
            ("Łódź", "Łódź", 1.0),
            ("ab", "ba", 0.0),
        ] {
            for (a, b) in [(a, b), (b, a)] {
                let found = jaro_winkler(a, b);
                assert!((found - expected).abs() < 1e-4, "{a} {b}: {found}");
            }
        }
    }
}
