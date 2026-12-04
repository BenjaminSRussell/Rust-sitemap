//! Typed discovery rows for the Parquet / Delta handoff (#33).
//!
//! Rust port of the row-mapping half of `python/rustmapper/export_parquet.py`.
//! The Parquet and Delta writers stay in Python because they need pyarrow and
//! deltalake, so this module adds no arrow or parquet crates to the binary. It
//! owns the versioned column contract and turns `sitemap.jsonl` records into
//! typed rows that any writer can consume.
//!
//! Contract rules carried over from the Python module:
//! - `schema_version` is `EXPORT_SCHEMA_VERSION`; columns never change name,
//!   type or order without a version bump.
//! - Timestamps are whole seconds, stored as UTC.
//! - A timestamp of `0` or `null` means "not set".
//! - A malformed line fails the read with `path:line`.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde::Deserialize;
use thiserror::Error;
use url::Url;

/// Version of the discovery table contract (`COLUMNS`).
pub const EXPORT_SCHEMA_VERSION: u16 = 1;

/// Arrow-style logical types used by the contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Int16,
    Int32,
    Int64,
    Utf8,
    /// Microseconds since the epoch, UTC.
    TimestampMicrosUtc,
}

impl ColumnType {
    /// The arrow type name used in the Python contract and README table.
    pub fn arrow_name(self) -> &'static str {
        match self {
            ColumnType::Int16 => "int16",
            ColumnType::Int32 => "int32",
            ColumnType::Int64 => "int64",
            ColumnType::Utf8 => "string",
            ColumnType::TimestampMicrosUtc => "timestamp[us, UTC]",
        }
    }
}

/// One column of the documented contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnSpec {
    pub name: &'static str,
    pub ty: ColumnType,
    pub nullable: bool,
    pub description: &'static str,
}

/// The column contract, in order. Matches `COLUMNS` in `export_parquet.py`.
pub const COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        name: "schema_version",
        ty: ColumnType::Int16,
        nullable: false,
        description: "export schema version (this table's contract)",
    },
    ColumnSpec {
        name: "node_schema_version",
        ty: ColumnType::Int16,
        nullable: true,
        description: "SitemapNode schema version that produced the record",
    },
    ColumnSpec {
        name: "url",
        ty: ColumnType::Utf8,
        nullable: false,
        description: "URL as discovered",
    },
    ColumnSpec {
        name: "url_normalized",
        ty: ColumnType::Utf8,
        nullable: true,
        description: "normalized URL used for de-duplication",
    },
    ColumnSpec {
        name: "host",
        ty: ColumnType::Utf8,
        nullable: true,
        description: "lower-cased host of url",
    },
    ColumnSpec {
        name: "depth",
        ty: ColumnType::Int32,
        nullable: false,
        description: "BFS depth from the start URL",
    },
    ColumnSpec {
        name: "parent_url",
        ty: ColumnType::Utf8,
        nullable: true,
        description: "page the URL was discovered on",
    },
    ColumnSpec {
        name: "status_code",
        ty: ColumnType::Int32,
        nullable: true,
        description: "HTTP status; null when not fetched",
    },
    ColumnSpec {
        name: "content_type",
        ty: ColumnType::Utf8,
        nullable: true,
        description: "Content-Type header",
    },
    ColumnSpec {
        name: "content_length",
        ty: ColumnType::Int64,
        nullable: true,
        description: "response size in bytes",
    },
    ColumnSpec {
        name: "title",
        ty: ColumnType::Utf8,
        nullable: true,
        description: "<title>",
    },
    ColumnSpec {
        name: "link_count",
        ty: ColumnType::Int32,
        nullable: true,
        description: "links found on the page",
    },
    ColumnSpec {
        name: "response_time_ms",
        ty: ColumnType::Int64,
        nullable: true,
        description: "fetch latency",
    },
    ColumnSpec {
        name: "discovered_at",
        ty: ColumnType::TimestampMicrosUtc,
        nullable: true,
        description: "when the URL entered the frontier",
    },
    ColumnSpec {
        name: "fetched_at",
        ty: ColumnType::TimestampMicrosUtc,
        nullable: true,
        description: "when it was crawled (SitemapNode.crawled_at); null if never",
    },
    ColumnSpec {
        name: "description",
        ty: ColumnType::Utf8,
        nullable: true,
        description: "meta description",
    },
    ColumnSpec {
        name: "canonical_url",
        ty: ColumnType::Utf8,
        nullable: true,
        description: "rel=canonical",
    },
    ColumnSpec {
        name: "language",
        ty: ColumnType::Utf8,
        nullable: true,
        description: "page language",
    },
    ColumnSpec {
        name: "tech_profile",
        ty: ColumnType::Utf8,
        nullable: true,
        description: "technology classification (e.g. Shopify, Next.js)",
    },
    ColumnSpec {
        name: "privacy_signals_json",
        ty: ColumnType::Utf8,
        nullable: true,
        description: "privacy_signals object as JSON (absent with --no-emit-privacy)",
    },
    ColumnSpec {
        name: "exported_at",
        ty: ColumnType::TimestampMicrosUtc,
        nullable: false,
        description: "when this export ran",
    },
];

/// One input record: the subset of a serialized `SitemapNode` the export reads.
/// Missing keys map to `None`, as in the Python `dict.get` path.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct SitemapRecord {
    pub schema_version: Option<u16>,
    pub url: String,
    pub url_normalized: Option<String>,
    pub depth: Option<u32>,
    pub parent_url: Option<String>,
    pub status_code: Option<u16>,
    pub content_type: Option<String>,
    pub content_length: Option<u64>,
    pub title: Option<String>,
    pub link_count: Option<u32>,
    pub response_time_ms: Option<u64>,
    pub discovered_at: Option<u64>,
    pub crawled_at: Option<u64>,
    pub description: Option<String>,
    pub canonical_url: Option<String>,
    pub language: Option<String>,
    pub tech_profile: Option<String>,
    pub privacy_signals: Option<serde_json::Value>,
}

/// One row of the discovery table. Field order matches `COLUMNS`.
#[derive(Debug, Clone, PartialEq)]
pub struct DiscoveryRow {
    pub schema_version: u16,
    pub node_schema_version: Option<u16>,
    pub url: String,
    pub url_normalized: Option<String>,
    pub host: Option<String>,
    pub depth: u32,
    pub parent_url: Option<String>,
    pub status_code: Option<u16>,
    pub content_type: Option<String>,
    pub content_length: Option<u64>,
    pub title: Option<String>,
    pub link_count: Option<u32>,
    pub response_time_ms: Option<u64>,
    pub discovered_at: Option<DateTime<Utc>>,
    pub fetched_at: Option<DateTime<Utc>>,
    pub description: Option<String>,
    pub canonical_url: Option<String>,
    pub language: Option<String>,
    pub tech_profile: Option<String>,
    pub privacy_signals_json: Option<String>,
    pub exported_at: DateTime<Utc>,
}

#[derive(Debug, Error)]
pub enum DiscoveryExportError {
    #[error("no crawl output at {} (run a crawl, or pass --input)", .0.display())]
    NotFound(PathBuf),
    #[error("{}:{line}: invalid JSON ({reason})", path.display())]
    InvalidJson {
        path: PathBuf,
        line: usize,
        reason: String,
    },
    #[error("{}:{line}: {reason}", path.display())]
    InvalidRecord {
        path: PathBuf,
        line: usize,
        reason: String,
    },
    #[error("failed to read {}:{line}: {source}", path.display())]
    Io {
        path: PathBuf,
        line: usize,
        #[source]
        source: std::io::Error,
    },
}

/// Host of `url`, lower-cased, or `None` when the URL has no host.
fn host_of(url: &str) -> Option<String> {
    Url::parse(url).ok().and_then(|u| {
        u.host_str()
            .filter(|h| !h.is_empty())
            .map(|h| h.to_ascii_lowercase())
    })
}

/// Unix seconds to UTC, where `0` and `None` mean "not set".
fn ts(value: Option<u64>) -> Option<DateTime<Utc>> {
    match value {
        None | Some(0) => None,
        Some(secs) => i64::try_from(secs)
            .ok()
            .and_then(|s| DateTime::from_timestamp(s, 0)),
    }
}

/// Drops sub-second precision, as the Python export does for `exported_at`.
pub fn truncate_to_second(t: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp(t.timestamp(), 0).unwrap_or(t)
}

/// Maps one record to a row. Mirrors `record_to_row` in the Python module.
pub fn record_to_row(rec: &SitemapRecord, exported_at: DateTime<Utc>) -> DiscoveryRow {
    DiscoveryRow {
        schema_version: EXPORT_SCHEMA_VERSION,
        node_schema_version: rec.schema_version,
        url: rec.url.clone(),
        url_normalized: rec.url_normalized.clone(),
        host: host_of(&rec.url),
        depth: rec.depth.unwrap_or(0),
        parent_url: rec.parent_url.clone(),
        status_code: rec.status_code,
        content_type: rec.content_type.clone(),
        content_length: rec.content_length,
        title: rec.title.clone(),
        link_count: rec.link_count,
        response_time_ms: rec.response_time_ms,
        discovered_at: ts(rec.discovered_at),
        fetched_at: ts(rec.crawled_at),
        description: rec.description.clone(),
        canonical_url: rec.canonical_url.clone(),
        language: rec.language.clone(),
        tech_profile: rec.tech_profile.clone(),
        // serde_json's default map is a BTreeMap, so keys come out sorted like Python's sort_keys.
        privacy_signals_json: rec
            .privacy_signals
            .as_ref()
            .map(|v| serde_json::to_string(v).unwrap_or_default()),
        exported_at,
    }
}

impl DiscoveryRow {
    /// JSON object with one key per `COLUMNS` entry. Timestamps are RFC 3339 strings.
    pub fn to_json(&self) -> serde_json::Value {
        let ts = |t: &Option<DateTime<Utc>>| t.map(|t| t.to_rfc3339());
        serde_json::json!({
            "schema_version": self.schema_version,
            "node_schema_version": self.node_schema_version,
            "url": self.url,
            "url_normalized": self.url_normalized,
            "host": self.host,
            "depth": self.depth,
            "parent_url": self.parent_url,
            "status_code": self.status_code,
            "content_type": self.content_type,
            "content_length": self.content_length,
            "title": self.title,
            "link_count": self.link_count,
            "response_time_ms": self.response_time_ms,
            "discovered_at": ts(&self.discovered_at),
            "fetched_at": ts(&self.fetched_at),
            "description": self.description,
            "canonical_url": self.canonical_url,
            "language": self.language,
            "tech_profile": self.tech_profile,
            "privacy_signals_json": self.privacy_signals_json,
            "exported_at": self.exported_at.to_rfc3339(),
        })
    }
}

/// Streams rows from a `sitemap.jsonl` file one line at a time (flat memory).
/// Blank lines are skipped but still counted, so error line numbers match the file.
pub struct DiscoveryRowIter {
    path: PathBuf,
    lines: std::io::Lines<BufReader<File>>,
    line: usize,
    exported_at: DateTime<Utc>,
}

impl Iterator for DiscoveryRowIter {
    type Item = Result<DiscoveryRow, DiscoveryExportError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let line = match self.lines.next()? {
                Ok(l) => l,
                Err(source) => {
                    self.line += 1;
                    return Some(Err(DiscoveryExportError::Io {
                        path: self.path.clone(),
                        line: self.line,
                        source,
                    }));
                }
            };
            self.line += 1;
            if line.trim().is_empty() {
                continue;
            }
            return Some(self.parse(&line));
        }
    }
}

impl DiscoveryRowIter {
    fn parse(&self, line: &str) -> Result<DiscoveryRow, DiscoveryExportError> {
        let value: serde_json::Value =
            serde_json::from_str(line).map_err(|e| DiscoveryExportError::InvalidJson {
                path: self.path.clone(),
                line: self.line,
                reason: e.to_string(),
            })?;
        let invalid = |reason: String| DiscoveryExportError::InvalidRecord {
            path: self.path.clone(),
            line: self.line,
            reason,
        };
        let has_url = value
            .get("url")
            .and_then(|u| u.as_str())
            .is_some_and(|u| !u.is_empty());
        if !value.is_object() || !has_url {
            return Err(invalid(
                "expected a SitemapNode object with a url".to_string(),
            ));
        }
        let rec: SitemapRecord = serde_json::from_value(value)
            .map_err(|e| invalid(format!("invalid SitemapNode fields ({e})")))?;
        Ok(record_to_row(&rec, self.exported_at))
    }
}

/// Opens `jsonl` and returns a streaming row iterator.
/// Fails with `NotFound` when the file is missing, before any row is read.
pub fn discovery_rows(
    jsonl: &Path,
    exported_at: DateTime<Utc>,
) -> Result<DiscoveryRowIter, DiscoveryExportError> {
    if !jsonl.is_file() {
        return Err(DiscoveryExportError::NotFound(jsonl.to_path_buf()));
    }
    let file = File::open(jsonl).map_err(|source| DiscoveryExportError::Io {
        path: jsonl.to_path_buf(),
        line: 0,
        source,
    })?;
    Ok(DiscoveryRowIter {
        path: jsonl.to_path_buf(),
        lines: BufReader::new(file).lines(),
        line: 0,
        exported_at: truncate_to_second(exported_at),
    })
}

/// Reads every row into memory. Prefer [`discovery_rows`] for large crawls.
pub fn read_discovery_rows(
    jsonl: &Path,
    exported_at: DateTime<Utc>,
) -> Result<Vec<DiscoveryRow>, DiscoveryExportError> {
    discovery_rows(jsonl, exported_at)?.collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use std::collections::BTreeSet;
    use std::io::Write;

    const FIXTURE: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/python/tests/fixtures/sitemap.jsonl"
    );
    const README: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/README.md");

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 10, 7, 12, 0, 0).unwrap()
    }

    fn write_tmp(dir: &tempfile::TempDir, name: &str, body: &str) -> PathBuf {
        let p = dir.path().join(name);
        let mut f = File::create(&p).unwrap();
        f.write_all(body.as_bytes()).unwrap();
        p
    }

    #[test]
    fn schema_contract_is_versioned_and_documented() {
        let names: Vec<&str> = COLUMNS.iter().map(|c| c.name).collect();
        let unique: BTreeSet<&str> = names.iter().copied().collect();
        assert_eq!(unique.len(), names.len(), "column names must be unique");
        assert_eq!(names[0], "schema_version");
        assert_eq!(EXPORT_SCHEMA_VERSION, 1);

        let url = COLUMNS.iter().find(|c| c.name == "url").unwrap();
        assert!(!url.nullable);
        let status = COLUMNS.iter().find(|c| c.name == "status_code").unwrap();
        assert!(status.nullable);
        let fetched = COLUMNS.iter().find(|c| c.name == "fetched_at").unwrap();
        assert_eq!(fetched.ty.arrow_name(), "timestamp[us, UTC]");

        let readme = std::fs::read_to_string(README).unwrap();
        for c in COLUMNS {
            assert!(
                readme.contains(&format!("`{}`", c.name)),
                "README missing column {}",
                c.name
            );
        }
    }

    #[test]
    fn serialized_row_keys_match_the_contract() {
        let rec = SitemapRecord {
            url: "https://example.com/".into(),
            ..Default::default()
        };
        let value = record_to_row(&rec, now()).to_json();
        let keys: BTreeSet<String> = value.as_object().unwrap().keys().cloned().collect();
        let expected: BTreeSet<String> = COLUMNS.iter().map(|c| c.name.to_string()).collect();
        assert_eq!(keys, expected);
        // nullable columns may be null; required columns never are
        for c in COLUMNS.iter().filter(|c| !c.nullable) {
            assert!(
                !value[c.name].is_null(),
                "required column {} is null",
                c.name
            );
        }
    }

    #[test]
    fn mapping_handles_uncrawled_nodes() {
        let rec: SitemapRecord = serde_json::from_str(
            r#"{"url":"https://Shop.Example.com/x?y=1","depth":2,"status_code":null,
                "crawled_at":null,"discovered_at":1700000000,
                "privacy_signals":{"cookie_count":2}}"#,
        )
        .unwrap();
        let row = record_to_row(&rec, now());
        assert_eq!(row.host.as_deref(), Some("shop.example.com"));
        assert_eq!(row.fetched_at, None);
        assert_eq!(row.depth, 2);
        assert_eq!(
            row.discovered_at,
            Utc.with_ymd_and_hms(2023, 11, 14, 22, 13, 20).single()
        );
        let privacy: serde_json::Value =
            serde_json::from_str(row.privacy_signals_json.as_deref().unwrap()).unwrap();
        assert_eq!(privacy, serde_json::json!({"cookie_count": 2}));
        assert_eq!(row.schema_version, EXPORT_SCHEMA_VERSION);
    }

    #[test]
    fn zero_timestamp_means_not_set() {
        let rec = SitemapRecord {
            url: "https://a.test/".into(),
            discovered_at: Some(0),
            crawled_at: Some(0),
            ..Default::default()
        };
        let row = record_to_row(&rec, now());
        assert_eq!(row.discovered_at, None);
        assert_eq!(row.fetched_at, None);
    }

    #[test]
    fn privacy_json_keys_are_sorted_recursively() {
        let rec = SitemapRecord {
            url: "https://a.test/".into(),
            privacy_signals: Some(serde_json::json!({"z": 1, "a": {"y": true, "b": false}})),
            ..Default::default()
        };
        let json = record_to_row(&rec, now()).privacy_signals_json.unwrap();
        assert_eq!(json, r#"{"a":{"b":false,"y":true},"z":1}"#);
    }

    #[test]
    fn host_is_none_for_urls_without_a_host() {
        assert_eq!(host_of("not a url"), None);
        assert_eq!(host_of("example.com/relative"), None);
        assert_eq!(
            host_of("https://Example.COM:8080/a").as_deref(),
            Some("example.com")
        );
    }

    #[test]
    fn exported_at_is_truncated_to_whole_seconds() {
        let t = Utc.with_ymd_and_hms(2026, 10, 7, 12, 0, 0).unwrap()
            + chrono::Duration::milliseconds(750);
        assert_eq!(truncate_to_second(t).timestamp_subsec_nanos(), 0);
    }

    #[test]
    fn reads_the_shared_fixture() {
        let rows = read_discovery_rows(Path::new(FIXTURE), now()).unwrap();
        assert_eq!(rows.len(), 4);
        let home = rows
            .iter()
            .find(|r| r.url == "https://example.com/")
            .unwrap();
        assert_eq!(home.status_code, Some(200));
        assert_eq!(home.title.as_deref(), Some("Example"));
        assert_eq!(home.depth, 0);
        assert_eq!(home.host.as_deref(), Some("example.com"));
        assert_eq!(home.tech_profile.as_deref(), Some("Next.js"));
        let never = rows
            .iter()
            .find(|r| r.url == "https://example.com/never-fetched")
            .unwrap();
        assert_eq!(never.fetched_at, None);
        assert!(
            rows.iter()
                .all(|r| r.schema_version == EXPORT_SCHEMA_VERSION)
        );
    }

    #[test]
    fn blank_lines_are_skipped_but_counted() {
        let dir = tempfile::tempdir().unwrap();
        // line 1 valid, line 2 blank, line 3 malformed
        let p = write_tmp(&dir, "s.jsonl", "{\"url\":\"https://a.test/\"}\n\n{oops\n");
        let mut it = discovery_rows(&p, now()).unwrap();
        assert!(it.next().unwrap().is_ok());
        match it.next().unwrap() {
            Err(DiscoveryExportError::InvalidJson { line, .. }) => assert_eq!(line, 3),
            other => panic!("expected InvalidJson at line 3, got {other:?}"),
        }
    }

    #[test]
    fn missing_url_and_non_objects_are_rejected_with_line_numbers() {
        let dir = tempfile::tempdir().unwrap();
        for body in ["{\"url\":\"\"}\n", "{\"depth\":1}\n", "[1,2]\n"] {
            let p = write_tmp(&dir, "bad.jsonl", body);
            match read_discovery_rows(&p, now()) {
                Err(DiscoveryExportError::InvalidRecord {
                    line: 1, reason, ..
                }) => {
                    assert_eq!(reason, "expected a SitemapNode object with a url");
                }
                other => panic!("expected InvalidRecord for {body:?}, got {other:?}"),
            }
        }
    }

    #[test]
    fn wrong_field_type_is_an_invalid_record() {
        let dir = tempfile::tempdir().unwrap();
        let p = write_tmp(
            &dir,
            "t.jsonl",
            "{\"url\":\"https://a.test/\",\"depth\":\"deep\"}\n",
        );
        match read_discovery_rows(&p, now()) {
            Err(DiscoveryExportError::InvalidRecord {
                line: 1, reason, ..
            }) => {
                assert!(reason.starts_with("invalid SitemapNode fields"), "{reason}");
            }
            other => panic!("expected InvalidRecord, got {other:?}"),
        }
    }

    #[test]
    fn empty_file_yields_no_rows() {
        let dir = tempfile::tempdir().unwrap();
        let p = write_tmp(&dir, "empty.jsonl", "");
        assert!(read_discovery_rows(&p, now()).unwrap().is_empty());
    }

    #[test]
    fn missing_file_reports_no_crawl_output() {
        let dir = tempfile::tempdir().unwrap();
        let err = read_discovery_rows(&dir.path().join("nope.jsonl"), now()).unwrap_err();
        assert!(matches!(err, DiscoveryExportError::NotFound(_)));
        assert!(err.to_string().starts_with("no crawl output at "));
    }
}
