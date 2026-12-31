//! `encoding`: how the text of a CSV or JSON file is written, when it isn't UTF-8.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Encoding {
    /// Windows-1252: a file that is called Latin-1 has the same letters, and where a `€` is in
    /// it, or a curly quote, it is this in truth.
    Latin1,
    /// With the order of its bytes in a mark at the start, or little-endian.
    Utf16,
}

/// The characters 0x80 to 0x9f of Windows-1252. Five aren't given to any, and stay as they are.
const HIGH: [char; 32] = [
    '€', '\u{81}', '‚', 'ƒ', '„', '…', '†', '‡', 'ˆ', '‰', 'Š', '‹', 'Œ', '\u{8d}', 'Ž', '\u{8f}',
    '\u{90}', '‘', '’', '“', '”', '•', '–', '—', '˜', '™', 'š', '›', 'œ', '\u{9d}', 'ž', 'Ÿ',
];

impl Encoding {
    pub(super) const NAMES: &'static str = "utf-8, latin-1, windows-1252 or utf-16";

    /// `Some(None)` is UTF-8, which needs no decoding.
    pub(super) fn parse(text: &str) -> Option<Option<Self>> {
        Some(match text.to_ascii_lowercase().as_str() {
            "utf-8" => None,
            "latin-1" | "windows-1252" => Some(Self::Latin1),
            "utf-16" => Some(Self::Utf16),
            _ => return None,
        })
    }

    /// `bytes` as text, or what is wrong with them, to follow the name of the file.
    pub(crate) fn decode(self, bytes: &[u8]) -> Result<String, String> {
        match self {
            Self::Latin1 => Ok(bytes.iter().map(|byte| windows_1252(*byte)).collect()),
            Self::Utf16 => utf_16(bytes),
        }
    }
}

fn windows_1252(byte: u8) -> char {
    match byte {
        0x80..=0x9f => HIGH[usize::from(byte - 0x80)],
        _ => char::from(byte),
    }
}

fn utf_16(bytes: &[u8]) -> Result<String, String> {
    let (bytes, read): (_, fn([u8; 2]) -> u16) = match bytes {
        [0xfe, 0xff, rest @ ..] => (rest, u16::from_be_bytes),
        [0xff, 0xfe, rest @ ..] => (rest, u16::from_le_bytes),
        _ => (bytes, u16::from_le_bytes),
    };
    let (units, rest) = bytes.as_chunks::<2>();
    if !rest.is_empty() {
        return Err("is not UTF-16: it has an odd number of bytes".into());
    }
    char::decode_utf16(units.iter().map(|unit| read(*unit)))
        .collect::<Result<String, _>>()
        .map_err(|e| format!("is not UTF-16: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latin_1_has_the_letters_of_windows_1252() {
        let decode = |bytes: &[u8]| Encoding::Latin1.decode(bytes).unwrap();
        assert_eq!(
            decode(b"M\xfcller, \x80 5 \x96 \x93ja\x94\xff"),
            "Müller, € 5 – “ja”ÿ"
        );
        assert_eq!(decode(&[0x81, 0x9f, 0xa0]), "\u{81}Ÿ\u{a0}");
    }

    #[test]
    fn utf_16_says_the_order_of_its_bytes() {
        let units: Vec<u16> = "Mü€😀".encode_utf16().collect();
        let little: Vec<u8> = units.iter().flat_map(|u| u.to_le_bytes()).collect();
        let big: Vec<u8> = units.iter().flat_map(|u| u.to_be_bytes()).collect();
        let with = |mark: [u8; 2], bytes: &[u8]| [&mark[..], bytes].concat();
        for bytes in [
            with([0xff, 0xfe], &little),
            with([0xfe, 0xff], &big),
            little.clone(),
        ] {
            assert_eq!(Encoding::Utf16.decode(&bytes).unwrap(), "Mü€😀");
        }
        for bytes in [&little[..3], &little[..little.len() - 2]] {
            let error = Encoding::Utf16.decode(bytes).unwrap_err();
            assert!(error.starts_with("is not UTF-16: "), "{error}");
        }
    }
}
