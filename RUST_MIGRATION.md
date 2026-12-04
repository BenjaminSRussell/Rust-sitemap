# Rust migration notes

## Current stack

The crawler is already Rust. Line counts from `git ls-files` at the start of this branch:

| Part | Language | Files | Lines (approx.) |
|------|----------|-------|-----------------|
| Crawler, frontier, WAL, state, seeders, metrics, CLI | Rust | `src/**` | about 17,000 (includes `Cargo.lock`) |
| Python wrapper package (`rustmapper`) | Python | `python/rustmapper/__init__.py` | 382 |
| Parquet / Delta export (#33) | Python | `python/rustmapper/export_parquet.py` | 224 |
| Python tests | Python | `python/tests/*.py` | about 240 |
| CI, packaging | YAML / TOML | `.github/workflows/ci.yml`, `pyproject.toml`, `Cargo.toml` | about 270 |

The Python package wraps the `rust_sitemap` binary, and it also exposes the native pyo3 crawler when built with maturin.

## What converts to Rust, and why

**Phase 1 (this branch): discovery row mapping.** `export_parquet.py` has two halves:

- The contract and row mapping: the versioned column list, JSONL parsing, `host` extraction, timestamp rules, and the `privacy_signals` JSON encoding. This is pure data processing on the hot path of every export, and it has no dependency on pyarrow.
- The Parquet and Delta writers, which need `pyarrow` and `deltalake`.

The first half now lives in `src/discovery_export.rs`. It is a typed port that the Python module's behavior is checked against:

- `COLUMNS` and `EXPORT_SCHEMA_VERSION` (1), same order and names as the Python contract.
- `SitemapRecord` (serde, unknown fields ignored) and `DiscoveryRow`, which carries the 21 contract columns.
- `record_to_row`, with `0` and `null` timestamps mapped to `None`, `exported_at` truncated to whole seconds, and `host` lower-cased.
- `discovery_rows`, a streaming iterator over `sitemap.jsonl` with blank lines skipped but counted. Errors carry `path:line`.

The Rust port adds no crates. `url`, `chrono`, `serde_json`, `thiserror` and `tempfile` were already in `Cargo.toml`.

**Phase 2 (planned): Parquet writer and a CLI subcommand.** This would be the Rust `export-parquet` subcommand. It needs the `parquet` and `arrow` crates, which the project has deliberately kept out of the binary so far. Adopting them adds compile time and binary size, so it is a decision for the maintainer. The Phase 1 row types are designed so a writer can consume them directly.

**Phase 3 (planned): Delta Lake.** Delta is not a good fit for pure Rust yet. The Python `deltalake` package is the practical choice for now, so this stays in Python unless a Rust Delta writer becomes stable enough to rely on.

## What stays, and why

- **`python/rustmapper/__init__.py`** stays Python. It is the public Python API and shells out to the Rust binary or calls the native pyo3 module. Porting it would not speed anything up, and it would break the existing API.
- **`python/rustmapper/export_parquet.py`** stays in Python for the writers, as described above. Its row mapping is covered by the Rust port.
- **Python tests** stay. They check the Python package and the Parquet writer end to end, which the Rust unit tests do not cover.
- **CI, packaging** (`pyproject.toml`, `.pypirc.template`) stay. They build the wheel and publish to PyPI.

## Crate choices (Phase 1)

| Need | Crate | Why |
|------|-------|-----|
| JSON parsing and the record shape | `serde`, `serde_json` | Already in use; unknown fields are ignored, as with Python `dict.get` |
| URL host | `url` | Already in use; same host rules as `urllib.parse.urlsplit().hostname` for absolute URLs |
| Timestamps | `chrono` | Already in use; `DateTime<Utc>` gives the microsecond-free UTC values the contract needs |
| Errors | `thiserror` | Already in use; messages match the Python wording |
| Test files | `tempfile` | Already a dev-dependency |

## Build and test

```bash
cargo build --release
cargo test                              # full suite; the discovery module is in the lib tests
cargo test --lib discovery_export       # just the Phase 1 module (13 tests)
```

Current result on this branch: `cargo test` passes 311 tests with 0 failures and 1 ignored (148 library tests, 160 binary tests, 1 integration test, 2 doctests). The Python tests (`pytest python/tests`) were not run here.

## Risks

- **Contract drift.** The Rust and Python column lists must stay identical. The Rust test `schema_contract_is_versioned_and_documented` checks the names against the README table, and `serialized_row_keys_match_the_contract` checks the JSON keys. Neither test reads the Python `COLUMNS` list, so a change made only in Python would not be caught here.
- **Serialized JSON differs in whitespace.** Python's `json.dumps(..., sort_keys=True)` puts spaces after `,` and `:`, while the Rust output is compact. Both parse to the same value, and no reader depends on the exact bytes, but a byte-for-byte comparison would fail.
- **Type range.** Numeric fields use the narrowest unsigned Rust type. A value the Python code would accept, such as a negative `depth`, is rejected as an invalid record in Rust.
- **Parquet not in Rust yet.** Until Phase 2, Parquet output still needs Python and pyarrow, so the Rust binary cannot produce the handoff file alone.
