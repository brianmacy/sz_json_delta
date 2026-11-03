<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/senzing-logo-dark-theme.png">
    <img src="assets/senzing-logo-light-theme.png" alt="Senzing" width="240">
  </picture>
</p>

<h1 align="center">sz_json_delta</h1>

<p align="center"><b>Delta between two snapshots of SENZING® JSON records, as a Spark job</b></p>

<img src="assets/ember-rule.svg" alt="" width="100%" height="4">

Given an OLD and a NEW directory of Senzing JSON lines (JSONL) records, `sz_json_delta` writes the records to
delete and the records to add or replace. A record's identity is its `(DATA_SOURCE, RECORD_ID)`. Whether it changed
is decided by a hash of its canonical JSON. It works for any data source and any mapper. It never calls the engine.

## Usage

```bash
sbt assembly
spark-submit --class com.senzing.jsondelta.SzJsonDelta target/scala-2.13/sz-json-delta-assembly.jar \
  --old <old_jsonl_dir> --new <new_jsonl_dir> --out <out_dir> \
  [--no-compress] [--no-key-cache] [--master <url>]
```

Requirements: Spark 4.0 (Scala 2.13) and Java 17 or 21. Inputs are read recursively and may be plain or `.zst`
(any mix). Outputs are `.zst` unless `--no-compress`.

## Output

| Path            | Content                                                                         |
| --------------- | ------------------------------------------------------------------------------- |
| `deletes/`      | `{"DATA_SOURCE":..,"RECORD_ID":..}` for every key only in OLD                   |
| `upserts/`      | the NEW line, unmodified, for every key that is new or whose record changed     |
| `_summary.json` | `old_records`, `new_records`, `adds`, `updates`, `unchanged` and `deletes`      |

**Apply `deletes/` first, then `upserts/`.** A key present on both sides is an update (`add_record` replaces the
record), never a delete plus an add.

## Semantics

- **Key:** the top-level `DATA_SOURCE` and `RECORD_ID` (strings or numbers). A `RECORD_ID` nested inside the
  record is never the key. A line without both, or a line that is not a JSON object, fails the job.
- **Changed:** the canonical JSON differs, compared as `xxhash64` plus length. Canonical means:
  - object fields sorted by name at every depth and all whitespace removed, so reformatting or reordering keys
    is **not** a change;
  - array order kept, so reordering an array **is** a change;
  - numbers compared by value without rounding (`1.50` equals `1.5`; `1` and `1.0` differ).
- **Ambiguous input fails:** a duplicate key on either side, or a repeated field name inside one JSON object,
  fails the job. A delta over an ambiguous dataset is undefined.

## Key cache

On the first run each input directory gets `<dir>/_keys/`: parquet `(ds, rid, h, len)` plus a `_SUCCESS` that is
written last and holds a fingerprint of the hash scheme and the sorted `path, size, mtime` of every data file.
Later runs reuse it while the fingerprint matches, so an unchanged OLD side is never rescanned. Adding, removing,
resizing or touching a part file invalidates it. So does a change of hash scheme. Copying a directory without
preserving mtimes invalidates it too, which costs one rescan. `--no-key-cache` neither reads nor writes it. If it
cannot be written (a read-only input) the job warns and continues. Paths starting with `_` or `.` are never read
as records.

## Build and test

```bash
sbt scalafmtCheckAll compile test   # real local-Spark tests, no mocks
sbt assembly                        # target/scala-2.13/sz-json-delta-assembly.jar
```

## License

Apache-2.0
