//! What one Parquet file says about itself, from its footer and page index
//! alone.

use super::SortEntry;
use crate::location::Location;
use anyhow::{Context, Result};
use datafusion::parquet::basic::{ConvertedType, LogicalType, Type as ParquetType};
use datafusion::parquet::errors::ParquetError;
use datafusion::parquet::file::metadata::{
    ColumnChunkMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
};
use datafusion::parquet::file::page_index::column_index::ColumnIndexMetaData;
use datafusion::parquet::file::statistics::Statistics;
use datafusion::prelude::SessionContext;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt;
use std::cmp::Ordering;
use std::collections::BTreeSet;

/// A min or max from statistics. Every value of one column has the same
/// variant, so the derived order is the value order.
#[derive(Clone, PartialEq, PartialOrd)]
pub(super) enum Bound {
    Int(i64),
    Float(f64),
    Bytes(Vec<u8>),
}

pub(super) type Range = (Bound, Bound);

/// What one file says about one column.
pub(super) struct ColumnFacts {
    pub(super) name: String,
    pub(super) physical_type: String,
    pub(super) logical_type: Option<String>,
    pub(super) compressed: u64,
    pub(super) uncompressed: u64,
    pub(super) encodings: BTreeSet<String>,
    pub(super) bloom_filter: bool,
    pub(super) page_stats: bool,
    pub(super) row_group_ranges: Vec<Range>,
    pub(super) page_ranges: Vec<Range>,
    pub(super) pages: u64,
    /// The file's pages, in file order, never step back (or, descending,
    /// never step forward). False without at least two pages.
    pub(super) ascending: bool,
    pub(super) descending: bool,
    /// `ascending`, and every page starts above the one before it.
    pub(super) increasing: bool,
}

/// What one file says, from its footer and page index alone.
pub(super) struct FileFacts {
    /// The directory it is in, so files compaction would merge share one.
    pub(super) directory: String,
    pub(super) size: u64,
    pub(super) rows: u64,
    pub(super) row_groups: u64,
    pub(super) columns: Vec<ColumnFacts>,
    /// The `sorting_columns` of each row group; `None` when it records none.
    pub(super) sorting: Vec<Option<Vec<SortEntry>>>,
}

/// What is fetched from the end of a remote file first; most footers fit.
const FIRST_READ_BYTES: u64 = 64 * 1024;

/// One footer read for local and remote files alike: only the footer and the
/// page index are fetched, never a data page.
pub(super) async fn file_facts(
    ctx: &SessionContext,
    file: &Location,
    size: u64,
) -> Result<FileFacts> {
    let reader = ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional);
    let metadata = match file {
        Location::Local(path) => {
            let handle =
                std::fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
            reader.parse_and_finish(&handle)?
        }
        Location::Remote { key, .. } => {
            let (store, _) = file.store(ctx)?;
            // As listed, so a partition value is already percent-encoded.
            let key = ObjectPath::parse(key)?;
            let mut reader = reader;
            let mut tail = FIRST_READ_BYTES.min(size);
            loop {
                let bytes = store.get_range(&key, size - tail..size).await?;
                match reader.try_parse_sized(&bytes, size) {
                    // Never larger than the file: that is an error of its own.
                    Err(ParquetError::NeedMoreData(needed)) if needed as u64 > tail => {
                        tail = needed as u64;
                    }
                    result => break result?,
                }
            }
            reader.finish()?
        }
    };
    let url = file.url();
    let directory = url.rsplit_once('/').map_or("", |(dir, _)| dir);
    Ok(facts_of(&metadata, directory, size))
}

fn facts_of(metadata: &ParquetMetaData, directory: &str, size: u64) -> FileFacts {
    let schema = metadata.file_metadata().schema_descr();
    let names: Vec<String> = schema.columns().iter().map(|c| c.path().string()).collect();
    let mut columns: Vec<ColumnFacts> = schema
        .columns()
        .iter()
        .zip(&names)
        .map(|(descr, name)| ColumnFacts {
            name: name.clone(),
            physical_type: descr.physical_type().to_string(),
            logical_type: descr.logical_type_ref().map(logical_name),
            compressed: 0,
            uncompressed: 0,
            encodings: BTreeSet::new(),
            bloom_filter: false,
            page_stats: false,
            row_group_ranges: Vec::new(),
            page_ranges: Vec::new(),
            pages: 0,
            ascending: false,
            descending: false,
            increasing: false,
        })
        .collect();
    let mut sorting = Vec::new();
    for (rg, group) in metadata.row_groups().iter().enumerate() {
        for (idx, chunk) in group.columns().iter().enumerate() {
            let column = &mut columns[idx];
            column.compressed += chunk.compressed_size().max(0) as u64;
            column.uncompressed += chunk.uncompressed_size().max(0) as u64;
            column
                .encodings
                .extend(chunk.encodings().map(|e| format!("{e:?}")));
            column.bloom_filter |= chunk.bloom_filter_offset().is_some();
            column.page_stats |= chunk.column_index_offset().is_some();
            column.pages += metadata
                .page_index_for_row_group(rg)
                .page_locations(idx)
                .map_or(0, |pages| pages.len() as u64);
            if orderable(chunk) {
                column.row_group_ranges.extend(chunk_range(chunk));
                let index = metadata
                    .page_index()
                    .and_then(|index| index.column_index(rg, idx));
                column
                    .page_ranges
                    .extend(index.into_iter().flat_map(page_ranges));
            }
        }
        sorting.push(group.sorting_columns().map(|sorted| {
            sorted
                .iter()
                .map(|s| SortEntry {
                    column: names[s.column_idx as usize].clone(),
                    direction: if s.descending { "DESC" } else { "ASC" },
                })
                .collect()
        }));
    }
    for column in &mut columns {
        let pages = &column.page_ranges;
        if pages.len() > 1 {
            column.ascending = in_order(pages, false);
            column.descending = in_order(pages, true);
            column.increasing = column.ascending && pages.windows(2).all(|w| w[1].0 > w[0].0);
        }
    }
    FileFacts {
        directory: directory.to_string(),
        size,
        rows: metadata.file_metadata().num_rows().max(0) as u64,
        row_groups: metadata.num_row_groups() as u64,
        columns,
        sorting,
    }
}

fn logical_name(logical: &LogicalType) -> String {
    let text = format!("{logical:?}");
    text.split(['{', '(', ' '])
        .next()
        .unwrap_or(&text)
        .to_string()
}

/// Whether the stored min and max compare as the column's values do. Decimals
/// do when stored as integers, but not as bytes.
fn orderable(chunk: &ColumnChunkMetaData) -> bool {
    match chunk.column_descr().converted_type() {
        ConvertedType::UINT_32 | ConvertedType::UINT_64 | ConvertedType::INTERVAL => false,
        ConvertedType::DECIMAL => chunk.column_type() != ParquetType::BYTE_ARRAY,
        _ => true,
    }
}

fn float(value: f64) -> Option<Bound> {
    (!value.is_nan()).then_some(Bound::Float(value))
}

fn chunk_range(chunk: &ColumnChunkMetaData) -> Option<Range> {
    match chunk.statistics()? {
        Statistics::Int32(s) => Some((
            Bound::Int(i64::from(*s.min_opt()?)),
            Bound::Int(i64::from(*s.max_opt()?)),
        )),
        Statistics::Int64(s) => Some((Bound::Int(*s.min_opt()?), Bound::Int(*s.max_opt()?))),
        Statistics::Float(s) => Some((
            float(f64::from(*s.min_opt()?))?,
            float(f64::from(*s.max_opt()?))?,
        )),
        Statistics::Double(s) => Some((float(*s.min_opt()?)?, float(*s.max_opt()?)?)),
        Statistics::ByteArray(s) => Some((
            Bound::Bytes(s.min_bytes_opt()?.to_vec()),
            Bound::Bytes(s.max_bytes_opt()?.to_vec()),
        )),
        _ => None,
    }
}

fn page_ranges(index: &ColumnIndexMetaData) -> Vec<Range> {
    let pages = index.num_pages() as usize;
    let mut ranges = Vec::new();
    for page in (0..pages).filter(|p| !index.is_null_page(*p)) {
        let range = match index {
            ColumnIndexMetaData::INT32(i) => i
                .min_value(page)
                .zip(i.max_value(page))
                .map(|(min, max)| (Bound::Int(i64::from(*min)), Bound::Int(i64::from(*max)))),
            ColumnIndexMetaData::INT64(i) => i
                .min_value(page)
                .zip(i.max_value(page))
                .map(|(min, max)| (Bound::Int(*min), Bound::Int(*max))),
            ColumnIndexMetaData::FLOAT(i) => i
                .min_value(page)
                .zip(i.max_value(page))
                .and_then(|(min, max)| Some((float(f64::from(*min))?, float(f64::from(*max))?))),
            ColumnIndexMetaData::DOUBLE(i) => i
                .min_value(page)
                .zip(i.max_value(page))
                .and_then(|(min, max)| Some((float(*min)?, float(*max)?))),
            ColumnIndexMetaData::BYTE_ARRAY(i) => i
                .min_value(page)
                .zip(i.max_value(page))
                .map(|(min, max)| (Bound::Bytes(min.to_vec()), Bound::Bytes(max.to_vec()))),
            _ => None,
        };
        ranges.extend(range);
    }
    ranges
}

/// Average percent of the other ranges a range overlaps: what a filter on one
/// of its values still has to read. `None` for fewer than two ranges.
pub(super) fn overlap_percent(ranges: &[&Range]) -> Option<f64> {
    if ranges.len() < 2 {
        return None;
    }
    let order = |a: &&Bound, b: &&Bound| a.partial_cmp(b).unwrap_or(Ordering::Equal);
    let mut mins: Vec<&Bound> = ranges.iter().map(|r| &r.0).collect();
    let mut maxes: Vec<&Bound> = ranges.iter().map(|r| &r.1).collect();
    mins.sort_by(order);
    maxes.sort_by(order);
    let overlapping: usize = ranges
        .iter()
        .map(|(min, max)| {
            let below = maxes.partition_point(|m| *m < min);
            let above = mins.len() - mins.partition_point(|m| *m <= max);
            // One less: a range always overlaps itself.
            ranges.len() - below - above - 1
        })
        .sum();
    let pairs = ranges.len() * (ranges.len() - 1);
    Some(overlapping as f64 * 100.0 / pairs as f64)
}

/// Whether each page starts at or after the end of the one before it, or, when
/// `descending`, ends at or before its start.
fn in_order(pages: &[Range], descending: bool) -> bool {
    pages.windows(2).all(|w| {
        if descending {
            w[1].1 <= w[0].0
        } else {
            w[1].0 >= w[0].1
        }
    })
}
