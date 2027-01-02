//! XML files as CSV files: a line for each element that `rows` names, with the values that the
//! columns take from it and from what is around it.
//!
//! A value can come after the row in the file, such as the total of an invoice after its lines.
//! So all elements of a file are in memory before the first row is written.
//!
//! Tests: `tests/it/xml.rs`.

use crate::inputs::lines::{joined, quoted, row};
use crate::project::config::{Encoding, XmlPath, XmlRows, XmlValue};
use quick_xml::escape::resolve_xml_entity;
use quick_xml::events::{BytesRef, BytesStart, Event};
use quick_xml::{Reader, XmlVersion};

/// The byte order mark, which is no part of the XML.
const MARK: char = '\u{feff}';

/// How far into a file its encoding is looked for. The declaration is the first thing in it.
const DECLARATION: usize = 200;

struct Element {
    name: String,
    /// Where it starts in the text.
    at: usize,
    parent: usize,
    children: Vec<usize>,
    attributes: Vec<(String, String)>,
    /// Its own, without that of the elements in it.
    text: String,
}

/// The elements of a file, in its order. The first is the root.
struct Document<'a> {
    source: &'a str,
    elements: Vec<Element>,
}

/// What an XML file says of its own encoding, `None` for UTF-8.
pub(super) fn encoding(content: &[u8]) -> Result<Option<Encoding>, String> {
    if content.starts_with(&[0xff, 0xfe]) || content.starts_with(&[0xfe, 0xff]) {
        return Ok(Some(Encoding::Utf16));
    }
    let start = String::from_utf8_lossy(&content[..content.len().min(DECLARATION)]);
    let declaration = start.trim_start_matches(MARK).split_once("?>");
    let declared = declaration.filter(|(text, _)| text.starts_with("<?xml"));
    let Some((_, value)) = declared.and_then(|(text, _)| text.split_once("encoding")) else {
        return Ok(None);
    };
    let value = value.trim_start().trim_start_matches('=').trim();
    let name: String = (value.chars().skip(1))
        .take_while(|c| !"\"'".contains(*c))
        .collect();
    match name.to_ascii_lowercase().as_str() {
        // What is UTF-16 in truth has zeros between its letters, and isn't found here.
        "utf-8" | "utf8" | "us-ascii" | "ascii" | "utf-16" => Ok(None),
        "iso-8859-1" | "latin-1" | "latin1" | "windows-1252" => Ok(Some(Encoding::Latin1)),
        _ => Err(format!(
            "says that its encoding is {name}, and pqflow reads only UTF-8, ISO-8859-1, \
             windows-1252 and UTF-16"
        )),
    }
}

/// `text` as a CSV file with a header, or what is wrong with it, to follow the name of the file.
pub(super) fn table(text: &str, rows: &XmlRows) -> Result<String, String> {
    let document = Document::read(text.strip_prefix(MARK).unwrap_or(text))?;
    let header = rows.values.iter().map(|value| quoted(&value.column));
    let mut lines = vec![row(header)];
    // What a column found around the last row: the next one is usually in the same element.
    let mut around: Vec<Option<(usize, String)>> = vec![None; rows.values.len()];
    for element in document.rows(&rows.path)? {
        let mut values = Vec::with_capacity(rows.values.len());
        for (value, last) in rows.values.iter().zip(&mut around) {
            let up = value.from.as_ref().map_or(0, |from| from.up);
            let from = (0..up).fold(element, |at, _| document.elements[at].parent);
            let found = match last {
                Some((at, found)) if up > 0 && *at == from => found.clone(),
                _ => quoted(&document.value(from, value)?),
            };
            *last = (up > 0).then(|| (from, found.clone()));
            values.push(found);
        }
        lines.push(row(values.into_iter()));
    }
    Ok(joined(lines.iter().map(String::as_str)))
}

impl<'a> Document<'a> {
    fn read(source: &'a str) -> Result<Self, String> {
        let mut document = Self {
            source,
            elements: Vec::new(),
        };
        let mut reader = Reader::from_str(source);
        let mut open: Vec<usize> = Vec::new();
        loop {
            let at = position(reader.buffer_position());
            let event = reader.read_event().map_err(|e| {
                let line = document.line(position(reader.error_position()));
                format!("is not XML: {e}, in line {line}")
            })?;
            let text = match event {
                Event::Start(tag) => {
                    open.push(document.add(&tag, at, open.last().copied())?);
                    continue;
                }
                Event::Empty(tag) => {
                    document.add(&tag, at, open.last().copied())?;
                    continue;
                }
                Event::End(_) => {
                    open.pop();
                    continue;
                }
                Event::Text(text) => text.xml10_content(),
                Event::CData(text) => text.xml10_content(),
                Event::GeneralRef(reference) => document.character(&reference, at)?.into(),
                Event::Eof => break,
                Event::Comment(_) | Event::Decl(_) | Event::PI(_) | Event::DocType(_) => continue,
            };
            match open.last() {
                Some(element) => document.elements[*element].text.push_str(&text),
                None if text.trim().is_empty() => {}
                None => {
                    let spaces = text.len() - text.trim_start().len();
                    let line = document.line(at + spaces);
                    return Err(format!(
                        "is not XML: text outside of elements in line {line}"
                    ));
                }
            }
        }
        match open.last() {
            Some(element) => {
                let Element { name, at, .. } = &document.elements[*element];
                let line = document.line(*at);
                Err(format!("is not XML: <{name}> of line {line} has no end"))
            }
            None if document.elements.is_empty() => Err("is not XML: it has no element".into()),
            None => Ok(document),
        }
    }

    fn add(&mut self, tag: &BytesStart, at: usize, parent: Option<usize>) -> Result<usize, String> {
        let index = self.elements.len();
        if parent.is_none() && index > 0 {
            let line = self.line(at);
            return Err(format!("is not XML: a second root element in line {line}"));
        }
        let mut attributes = Vec::new();
        for attribute in tag.attributes() {
            let attribute = attribute.map_err(|e| e.to_string()).and_then(|attribute| {
                let value = attribute.normalized_value(XmlVersion::default());
                let value = value.map_err(|e| e.to_string())?.into_owned();
                Ok((attribute.key, value))
            });
            let (key, value) = attribute.map_err(|e| {
                format!("is not XML: {e}, in the element of line {}", self.line(at))
            })?;
            if key.as_namespace_binding().is_none() {
                attributes.push((key.local_name().as_ref().to_string(), value));
            }
        }
        self.elements.push(Element {
            name: tag.local_name().as_ref().to_string(),
            at,
            parent: parent.unwrap_or(index),
            children: Vec::new(),
            attributes,
            text: String::new(),
        });
        if let Some(parent) = parent {
            self.elements[parent].children.push(index);
        }
        Ok(index)
    }

    /// What `&lt;`, `&#228;` and the like stand for.
    fn character(&self, reference: &BytesRef, at: usize) -> Result<String, String> {
        let character = reference.resolve_char_ref();
        let character =
            character.map_err(|e| format!("is not XML: {e}, in line {}", self.line(at)))?;
        if let Some(character) = character {
            return Ok(character.to_string());
        }
        let known = resolve_xml_entity(reference).map(str::to_string);
        known.ok_or_else(|| {
            format!(
                "has &{}; in line {}, and pqflow reads only the entities that XML has itself",
                &**reference,
                self.line(at)
            )
        })
    }

    fn rows(&self, path: &[String]) -> Result<Vec<usize>, String> {
        let root = &self.elements[0].name;
        if *root != path[0] {
            return Err(format!(
                "has the root element <{root}>, and rows starts with /{}",
                path[0]
            ));
        }
        Ok(self.below(0, &path[1..]))
    }

    /// The elements that `names` lead to from `from`.
    fn below(&self, from: usize, names: &[String]) -> Vec<usize> {
        names.iter().fold(vec![from], |at, name| {
            let children = at.iter().flat_map(|at| &self.elements[*at].children);
            children
                .filter(|child| self.elements[**child].name == *name)
                .copied()
                .collect()
        })
    }

    /// The value of a column, for what its path starts at. Nothing there is an empty text.
    fn value(&self, from: usize, value: &XmlValue) -> Result<String, String> {
        let column = &value.column;
        let found = match &value.from {
            Some(path) => self.at(from, path),
            None => match self.attribute(from, column) {
                Some(value) => return Ok(value.to_string()),
                None => self.texts(&self.below(from, std::slice::from_ref(column))),
            },
        };
        let found = found.map_err(|e| format!("has no value for column '{column}': {e}"))?;
        match found.as_slice() {
            [] => Ok(String::new()),
            [one] => Ok(one.to_string()),
            [_, ..] => Err(format!(
                "has {} values for column '{column}' in <{}> of line {}, and a row can have only \
                 one: take `rows` down to the element that is there several times",
                found.len(),
                self.elements[from].name,
                self.line(self.elements[from].at)
            )),
        }
    }

    fn at(&self, from: usize, path: &XmlPath) -> Result<Vec<&str>, String> {
        let elements = self.below(from, &path.down);
        match &path.attribute {
            Some(name) => {
                let values = elements.iter().filter_map(|e| self.attribute(*e, name));
                Ok(values.collect())
            }
            None => self.texts(&elements),
        }
    }

    fn attribute(&self, element: usize, name: &str) -> Option<&str> {
        let mut attributes = self.elements[element].attributes.iter();
        let (_, value) = attributes.find(|(key, _)| key == name)?;
        Some(value.trim())
    }

    fn texts(&self, elements: &[usize]) -> Result<Vec<&str>, String> {
        let texts = elements.iter().map(|element| {
            let element = &self.elements[*element];
            let text = element.text.trim();
            if text.is_empty() && !element.children.is_empty() {
                return Err(format!(
                    "<{}> of line {} has elements and no text",
                    element.name,
                    self.line(element.at)
                ));
            }
            Ok(text)
        });
        texts.collect()
    }

    fn line(&self, at: usize) -> usize {
        let before = &self.source.as_bytes()[..at.min(self.source.len())];
        before.iter().filter(|byte| **byte == b'\n').count() + 1
    }
}

/// A place in a text, which is in memory and so never too large.
fn position(at: u64) -> usize {
    usize::try_from(at).unwrap_or(usize::MAX)
}
