//! A JSON file that is one array, `[{"id": 1}, {"id": 2}]`, as a line for each of its rows.
//!
//! DataFusion reads the rows of such a file itself. This is for the look at its columns, which
//! goes line by line, and for what DataFusion 56 doesn't notice in a local file: rows after the
//! end of the array, as when each export was appended to the last, and an array without an end.
//! Both would lose rows without a word, so `Lines` gives an error for them.

use std::io::{Error, ErrorKind, Read, Result};

/// How much is read at once.
const CHUNK: usize = 64 * 1024;

enum At {
    Start,
    Rows,
    End,
}

pub(crate) struct Lines<R> {
    array: R,
    at: At,
    /// How many `{` and `[` are open in a row.
    depth: usize,
    in_text: bool,
    is_escaped: bool,
    /// Read and not converted yet, from `next` on.
    chunk: Vec<u8>,
    next: usize,
}

impl<R: Read> Lines<R> {
    pub(crate) fn new(array: R) -> Self {
        Self {
            array,
            at: At::Start,
            depth: 0,
            in_text: false,
            is_escaped: false,
            chunk: Vec::new(),
            next: 0,
        }
    }

    /// What stands for `byte` in the lines, if anything does.
    fn convert(&mut self, byte: u8) -> Result<Option<u8>> {
        let is_space = byte.is_ascii_whitespace();
        match self.at {
            At::Start | At::End if is_space => return Ok(None),
            At::Start if byte == b'[' => {
                self.at = At::Rows;
                return Ok(None);
            }
            At::Start => return Err(invalid("the file is no JSON array")),
            At::End => return Err(invalid("there is more after the end of the JSON array")),
            At::Rows => {}
        }
        if self.in_text {
            match byte {
                _ if self.is_escaped => self.is_escaped = false,
                b'\\' => self.is_escaped = true,
                b'"' => self.in_text = false,
                _ => {}
            }
            return Ok(Some(byte));
        }
        match byte {
            b'"' => self.in_text = true,
            b'{' | b'[' => self.depth += 1,
            b']' if self.depth == 0 => {
                self.at = At::End;
                return Ok(None);
            }
            // One too many is left to the parser of the rows.
            b'}' | b']' => self.depth = self.depth.saturating_sub(1),
            b',' if self.depth == 0 => return Ok(Some(b'\n')),
            _ if is_space => return Ok(Some(b' ')),
            _ => {}
        }
        Ok(Some(byte))
    }
}

impl<R: Read> Read for Lines<R> {
    fn read(&mut self, lines: &mut [u8]) -> Result<usize> {
        let mut written = 0;
        while written < lines.len() {
            if self.next == self.chunk.len() {
                // What is there already is not held back for the next chunk.
                if written > 0 {
                    break;
                }
                self.chunk.resize(CHUNK, 0);
                let read = self.array.read(&mut self.chunk)?;
                self.chunk.truncate(read);
                self.next = 0;
                if read == 0 {
                    return match self.at {
                        At::End => Ok(0),
                        _ => Err(invalid(
                            "the JSON array has no end; the file may be cut off",
                        )),
                    };
                }
            }
            let byte = self.chunk[self.next];
            self.next += 1;
            if let Some(byte) = self.convert(byte)? {
                lines[written] = byte;
                written += 1;
            }
        }
        Ok(written)
    }
}

fn invalid(reason: &str) -> Error {
    Error::new(ErrorKind::InvalidData, reason)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Gives a few bytes at a time, as a decoder may.
    struct Slowly<'a>(&'a [u8]);

    impl Read for Slowly<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> Result<usize> {
            let length = self.0.len().min(3).min(buffer.len());
            let (now, later) = self.0.split_at(length);
            buffer[..length].copy_from_slice(now);
            self.0 = later;
            Ok(length)
        }
    }

    fn lines(array: &str) -> std::result::Result<String, String> {
        let mut text = String::new();
        match Lines::new(Slowly(array.as_bytes())).read_to_string(&mut text) {
            Ok(_) => Ok(text),
            Err(e) => Err(e.to_string()),
        }
    }

    #[test]
    fn each_row_is_a_line() {
        for (array, expected) in [
            (r#"[{"a":1},{"a":2}]"#, "{\"a\":1}\n{\"a\":2}"),
            (" [ ] \n", " "),
            ("[{\n  \"a\": [1,\r\n 2]\n}]\n", "{   \"a\": [1,   2] }"),
            (
                r#"[{"a":"x]\",[{\\"},{"b":{"c":[[]]}}]"#,
                "{\"a\":\"x]\\\",[{\\\\\"}\n{\"b\":{\"c\":[[]]}}",
            ),
            ("[{\"ü\":\"é, ]\"}]", "{\"ü\":\"é, ]\"}"),
        ] {
            assert_eq!(lines(array).as_deref(), Ok(expected), "{array}");
        }
    }

    #[test]
    fn rows_that_would_be_lost_are_an_error() {
        for (array, expected) in [
            (r#"[{"a":1}][{"a":2}]"#, "there is more after the end"),
            ("[{\"a\":1}]\n{\"a\":2}\n", "there is more after the end"),
            (r#"[{"a":1},"#, "has no end"),
            (r#"[{"a":1}"#, "has no end"),
            (r#"[{"a":"]"#, "has no end"),
            ("", "has no end"),
            (r#"{"a":1}"#, "is no JSON array"),
        ] {
            let error = lines(array).unwrap_err();
            assert!(error.contains(expected), "{array}: {error}");
        }
    }
}
