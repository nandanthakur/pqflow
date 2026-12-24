//! Workbooks built in the test: a stored (uncompressed) zip of the few XML
//! parts a reader needs, so no binary fixture or zip crate is involved.

use std::fmt::Write;

pub enum Cell {
    Empty,
    /// A number as Excel writes it.
    Number(&'static str),
    Text(&'static str),
    Bool(bool),
    /// A serial number with a date format.
    Date(&'static str),
    Error(&'static str),
}

pub type Sheet<'a> = (&'a str, Vec<Vec<Cell>>);

pub fn xlsx(sheets: &[Sheet]) -> Vec<u8> {
    let (mut list, mut links, mut types) = (String::new(), String::new(), String::new());
    let mut parts = Vec::new();
    for (i, (name, rows)) in sheets.iter().enumerate() {
        let n = i + 1;
        write!(
            list,
            r#"<sheet name="{name}" sheetId="{n}" r:id="rId{n}"/>"#
        )
        .unwrap();
        write!(links, r#"<Relationship Id="rId{n}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet{n}.xml"/>"#).unwrap();
        write!(types, r#"<Override PartName="/xl/worksheets/sheet{n}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>"#).unwrap();
        parts.push((format!("xl/worksheets/sheet{n}.xml"), sheet_xml(rows)));
    }
    let main = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
    parts.push(("[Content_Types].xml".into(), format!(r#"<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="xml" ContentType="application/xml"/><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>{types}</Types>"#)));
    parts.push(("_rels/.rels".into(), r#"<?xml version="1.0"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#.into()));
    parts.push(("xl/workbook.xml".into(), format!(r#"<?xml version="1.0"?><workbook xmlns="{main}" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets>{list}</sheets></workbook>"#)));
    parts.push(("xl/_rels/workbook.xml.rels".into(), format!(r#"<?xml version="1.0"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">{links}</Relationships>"#)));
    // Style 1 is a date with a time (built-in format 22).
    parts.push(("xl/styles.xml".into(), format!(r#"<?xml version="1.0"?><styleSheet xmlns="{main}"><cellXfs count="2"><xf numFmtId="0"/><xf numFmtId="22" applyNumberFormat="1"/></cellXfs></styleSheet>"#)));
    zip(&parts)
}

fn sheet_xml(rows: &[Vec<Cell>]) -> String {
    let mut xml = String::from(
        r#"<?xml version="1.0"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>"#,
    );
    for (r, row) in rows.iter().enumerate() {
        write!(xml, r#"<row r="{}">"#, r + 1).unwrap();
        for (c, cell) in row.iter().enumerate() {
            let at = format!("{}{}", char::from(b'A' + c as u8), r + 1);
            match cell {
                Cell::Empty => Ok(()),
                Cell::Number(n) => write!(xml, r#"<c r="{at}"><v>{n}</v></c>"#),
                Cell::Text(t) => {
                    write!(xml, r#"<c r="{at}" t="inlineStr"><is><t>{t}</t></is></c>"#)
                }
                Cell::Bool(b) => write!(xml, r#"<c r="{at}" t="b"><v>{}</v></c>"#, *b as u8),
                Cell::Date(n) => write!(xml, r#"<c r="{at}" s="1"><v>{n}</v></c>"#),
                Cell::Error(e) => write!(xml, r#"<c r="{at}" t="e"><v>{e}</v></c>"#),
            }
            .unwrap();
        }
        xml.push_str("</row>");
    }
    xml.push_str("</sheetData></worksheet>");
    xml
}

/// An OpenDocument workbook with one sheet `S`; `cells` is the XML of its rows.
pub fn ods(rows: &str) -> Vec<u8> {
    zip(&[
        (
            "mimetype".into(),
            "application/vnd.oasis.opendocument.spreadsheet".into(),
        ),
        (
            "META-INF/manifest.xml".into(),
            r#"<?xml version="1.0"?><manifest:manifest xmlns:manifest="urn:oasis:names:tc:opendocument:xmlns:manifest:1.0"/>"#.into(),
        ),
        (
            "content.xml".into(),
            format!(r#"<?xml version="1.0"?><office:document-content xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0" xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0"><office:body><office:spreadsheet><table:table table:name="S">{rows}</table:table></office:spreadsheet></office:body></office:document-content>"#),
        ),
    ])
}

fn zip(parts: &[(String, String)]) -> Vec<u8> {
    let (mut out, mut directory) = (Vec::new(), Vec::new());
    for (name, text) in parts {
        let offset = out.len() as u32;
        let size = text.len() as u32;
        // Version, flags, method (stored), time, date, CRC, sizes, name length, extra length.
        let mut common = Vec::new();
        common.extend(20u16.to_le_bytes());
        common.extend([0; 6]);
        common.extend(0x21u16.to_le_bytes());
        common.extend(crc32(text.as_bytes()).to_le_bytes());
        common.extend(size.to_le_bytes());
        common.extend(size.to_le_bytes());
        common.extend((name.len() as u16).to_le_bytes());
        common.extend([0; 2]);
        out.extend(b"PK\x03\x04");
        out.extend(&common);
        out.extend(name.as_bytes());
        out.extend(text.as_bytes());
        directory.extend(b"PK\x01\x02");
        directory.extend(20u16.to_le_bytes());
        directory.extend(&common);
        directory.extend([0; 10]);
        directory.extend(offset.to_le_bytes());
        directory.extend(name.as_bytes());
    }
    let start = out.len() as u32;
    let count = (parts.len() as u16).to_le_bytes();
    out.extend(&directory);
    out.extend(b"PK\x05\x06");
    out.extend([0; 4]);
    out.extend(count);
    out.extend(count);
    out.extend((directory.len() as u32).to_le_bytes());
    out.extend(start.to_le_bytes());
    out.extend([0; 2]);
    out
}

fn crc32(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0u32, |crc, b| {
        (0..8).fold(crc ^ u32::from(*b), |c, _| {
            (c >> 1) ^ (0xEDB8_8320 & (!(c & 1)).wrapping_add(1))
        })
    })
}
