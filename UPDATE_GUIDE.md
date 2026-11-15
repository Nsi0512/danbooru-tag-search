# Updating, Verification, and Recovery

The normal update cadence is weekly for the wiki database and as-needed for
the posts database. Searching never starts an update: the search entry
point only reads, and it refuses to read a database while an update lock
says a publish is in progress.

## 1. Files and versions

- **Wiki / tag database**: `danbooru_wiki.db`. Holds `wiki_data` (tag name,
  category, description) plus, in the current schema, `tag_data`,
  `tag_aliases`, `tag_implications`, `wiki_links`, `wiki_source`, and
  `dataset_state`.
- **Posts database**: `danbooru_posts.db`. Holds `posts`, `post_tag_names`,
  `post_tags`, `tag_counts`, and `post_state`. Used only by the `count` and
  `related` actions.
- Every database carries a manifest (`<db>.manifest.json`) that binds an
  immutable data version to the file's SHA-256, size, and per-dataset
  coverage, and a verification receipt (`<db>.verified.json`) written when
  this copy was checked against its manifest. A database whose file changed
  after sealing is reported as unverified instead of being silently read.
- Update runs are serialized per database by `<db>.sync.update.lock`; the
  short publish window is marked by `<db>.update.lock`. A lock contains a
  PID and a start time. If a lock survives a crash, check whether that
  process still exists and what the run's checkpoint says before removing
  the lock — never just delete locks and retry in a loop.

## 2. Wiki database: initial fetch

The shared API fetcher is `sync_metadata.py`. Use a new `--work-dir` for
every fresh fetch; reuse a work directory only to resume the same run with
`--resume`. Paging uses an ID cursor; each dataset tracks its own progress,
and a dataset is only replaced after its full range has been confirmed —
a dataset that failed mid-fetch is never published as empty data.

```text
python sync_metadata.py --config search_config.json --mode full --datasets tags aliases implications --work-dir <new work dir> --result <result JSON>
python sync_metadata.py --config search_config.json --mode full --datasets wiki --work-dir <new work dir> --result <result JSON>
```

(An existing wiki database must already be present — create it first with
`build_wiki_db.py --mode full`, as in the README setup.)

Note that a `build_wiki_db.py --mode full` run has already fetched the
tags and wiki datasets under ID-based tracking, so after the README setup
only the `aliases` and `implications` datasets remain to be fetched. The
commands above are the general form for an existing database whose
datasets are not yet initialized.

The `--wiki-records <old builder's wiki_pages.jsonl>` option of
`sync_metadata.py` is a one-time helper that seeds wiki links from old
builder records. Those records carry no reliable IDs or time boundaries,
so using it does not by itself initialize ID-based wiki change tracking.

## 3. Wiki database: weekly incremental updates and monthly checks

```text
python sync_metadata.py --config search_config.json --mode incremental --datasets wiki tags aliases implications --work-dir <new work dir for this run> --result <result JSON>
```

- Each dataset resumes from its own `lastSuccessUntil`, overlapped by one
  hour, with the run's start time fixed as the upper bound. Returned rows
  are re-checked against the time filter locally.
- Aliases and implications store status changes too, not just active rows;
  only active relations are used by search.
- Wiki pages are tracked by ID and title, so renames and deletions are
  reflected. Empty bodies need care: this flow applies records with
  `empty_body='keep'`, which keeps a wiki row whose new body is empty in
  the database but replaces its stored description with the empty text —
  the previous description is **not** preserved. (`build_wiki_db.py`
  defaults to `--empty-body skip`, which removes such rows instead.)
- A failed dataset does not advance its success timestamp. Datasets that
  already succeeded in the same run are kept, and resuming a run does not
  double-apply them.
- A full fetch is still not a guaranteed simultaneous snapshot of Danbooru
  as a whole, and records that disappear from the API's view cannot always
  be detected from deltas alone.
- The official `post_count` values cannot be fully tracked through
  `updated_at` deltas. Re-fetch them on a slower cadence (for example
  monthly) with `--mode full --datasets tags`, and check the
  `officialFetchedAt` state when relying on the values.
- Monthly, also run SQLite integrity and consistency checks on the wiki
  database (`PRAGMA integrity_check`, plus a review of dataset states via
  the `status` action). Heavy rebuilds are not part of the routine: decide
  their scope when a schema change, gaps, or drift are actually found.

## 4. The existing build_wiki_db.py entry point

`build_wiki_db.py` keeps its original CLI (`--out`, `--work-dir`, `--mode`,
and the rest). Online runs go through the same ID-cursor fetcher, and
incremental runs update only the changed rows.

```text
python build_wiki_db.py --out <wiki DB> --work-dir <work dir> --mode incremental --empty-body keep --quiet
```

Progress is written to the work directory (`result.json`, with fetch
checkpoints under `shared-wiki/`). If no initial ID-based fetch exists yet,
the run stops with `initial-full-required` instead of guessing a delta
boundary from an old watermark: run a full fetch first. `--page-limit` is
still honored; the period filter is fixed to `search[updated_at]`, and any
other `--since-param` is an error.

The legacy `--offline` mode rebuilds the wiki text from a completed old
builder checkpoint without fetching. It preserves the newer metadata
tables, but because the old records have no IDs or trustworthy boundaries,
wiki change tracking is reset to uninitialized. Do not use it for routine
weekly updates.

The watermark file (`<out>.watermark.json`) records the actual database
name, row counts, category breakdown, schema version, and data version.
`completed_at` is the fetch start time (the no-gaps upper bound);
`finished_at` is when processing ended. A matching file name alone is not
treated as proof that contents were verified.

## 5. Posts database: initial build from a snapshot

The pinned snapshot source is defined in `parquet_columns.py`
(`Shio-Koube/Danbooru-2026-parquet-metadata`, pinned revision). Only six
columns are ever downloaded: `id`, `tag_string`, `updated_at`,
`is_deleted`, `is_pending`, `is_banned`. Tag attributes and deprecation
judgments come from the wiki database's tag data, never from the snapshot.

Inspect the acquisition route first:

```text
python parquet_columns.py --inspect --structural-metadata-approved --out <column plan JSON>
```

This fetches only the Parquet footer metadata over HTTP Range and computes
the byte ranges of the six needed columns. Note that the structural
metadata also contains min/max statistics for columns you will not
download; the `--structural-metadata-approved` flag records that you have
seen and accepted that. If Range requests are ignored by the server, the
tool does not fall back to downloading whole files. Review the plan and
the actual transfer size before building.

```text
python build_posts.py --plan <column plan JSON> --work-dir <build dir> --db <new candidate posts DB> --result <result JSON> --budget-root <work area> --budget-bytes 40000000000 --acquisition-approved --construction-approved
```

The approval flags are explicit opt-ins for the operator; passing them is
not a substitute for reviewing the plan. An existing posts database is
never overwritten in place; the same `--work-dir` is used to resume. Both
`--db` and `--work-dir` must be located under `--budget-root`; paths
outside it are refused with a `budget-scope` error.
Already-downloaded column files are reused after their receipts and hashes
check out. The search index is built only after all rows are imported and
the ID sets are reconciled, and an unfinished candidate is never published
as complete. At the end, the build cross-checks total file row counts, the
set of unique post IDs recomputed independently in SQLite, and SQLite
integrity. Because a distribution can list the same post ID more than
once, results distinguish `sourceRows`, `uniquePosts`, and
`duplicateSourceRows`.

There is no feature that deletes unconfirmed retained generations.
Intermediate files and old databases are removed only under your own
retention decision; the tool itself cleans up only its known temporary
column-assembly files after their output is complete.

## 6. Posts database: bounded correction against the live API

A snapshot's distribution timestamps are not a completeness boundary. The
correction pass re-checks a bounded period against the official API:

```text
python recheck_posts.py --db <posts DB> --work-dir <correction dir> --since 2026-01-01T00:00:00Z --until <fixed UTC time> --max-posts 20000 --max-requests 100 --max-bytes 100000000 --allow-unknown-baseline --result <result JSON>
```

Change history is scanned via `post_versions` (`updated_at`) and state
events via `post_events` (`event_at`); for the post IDs found, only the
current six columns are read. The pass does not pass an `updated_at`
condition to the post search API and then claim a full fetch — period and
ID bounds are also enforced locally while processing. If you ran API
preflight checks, count them in the budget with `--preflight-requests` /
`--preflight-bytes`.

- Exit 0: the specified period was fully covered. Exit 3: partial success
  (a limit was hit or some items could not be fetched). Exit 1: startup or
  contract error.
- `periodComplete` and `globalComplete` are different things. Even when a
  period is fully covered, the pass keeps `globalComplete: false` /
  `globalBoundary: null`, because the baseline's completeness is unproven.
- Resume with the same `--work-dir`, `--since`, and `--until`. Unprocessed
  IDs and fetch positions are kept; a success position is never advanced
  past unprocessed work. New limits or a new re-check period are an
  operator decision.
- A post the API does not return is never assumed to be deleted; such IDs
  are left in `unavailablePosts` with the reason the run is incomplete.
- Values read from the official API are applied with their origin marked,
  even when `updated_at` matches the snapshot (the contents can differ).
  Re-applying identical contents is not double-counted.

## 7. Full posts rebuilds: the refresh pipeline

`run_pipeline.py` together with `refresh_snapshot.py`,
`refresh_history.py`, `refresh_preserve.py`, `refresh_finalize.py`, and
`refresh_new_ids.py` is the pipeline that performed a full rebuild of the
posts database from a newer snapshot plus API change-history rounds. It is
included **only as a reference implementation** of that procedure. It is
**not supported as a runnable tool**: as shipped it does not run, even
when every prerequisite below is in place.

- The bundled modules are mutually inconsistent: `refresh_snapshot.py`
  calls `import_posts.import_selected()` and `build_posts.audit_ids()`
  with keyword arguments (`summarize`, `missing_state_database`,
  `allowed_missing_ids_db`) that the current signatures of those
  functions do not accept, so a run stops with a `TypeError`. Making the
  pipeline runnable would require code changes; that is out of scope for
  this package's supported flows.
- It expects a session working folder containing `candidate/` (the refresh
  modules run from there), `evidence/` (step results, logs, and success
  markers), `data/` (the candidate database), and `tests/`.
- It waits for prerequisite evidence files (`evidence/snapshot-result.json`,
  `evidence/history-collect-round0.json`) produced by the snapshot and
  history-collection steps before it starts its own steps.
- `refresh_budget.py` holds the pipeline's disk-budget accounting; its
  `PREVIOUS` and `LIVE` paths are operator-specific and must be adjusted to
  your own layout before a run.
- Routine updating does not use this pipeline: use the incremental wiki
  update (section 3) and the bounded posts correction (section 6) instead.

## 8. Verification, publishing, and recovery

Search and update use different connections. Search runs short read-only
(`query_only`) transactions and closes them; while an update lock is held,
search reports the database as updating rather than reading a half-written
version.

Full rebuilds publish a candidate only after it passes checks. The
previous database is retained under `retained-databases/` via a SQLite
backup before the candidate is switched in; if the switch cannot complete
within its wait window (for example because a reader still holds the file
on Windows), the old version and the candidate are both kept and the run
reports `publish-busy` instead of claiming success. Incremental updates do
not copy the whole database. A database left with an open WAL or an
uncommitted journal is never treated as sealed.

If a run's outcome is unknown, do not repeat updates or downloads blindly:
first check the existing success state, checkpoints, and backups. If the
database changed but the manifest update failed, search reports
`dataset-unverified` until the state and checkpoints are inspected and the
publish step is completed. Retention counts and free-space thresholds for
backups are an operator decision; nothing is deleted automatically.

To recover from a retained database: stop updates, verify the retained
file, copy the database and its manifest back under their original names,
re-verify the copy in place, and check the watermark against the restored
data version. When rolling back to an older schema, roll back the code and
configuration together with it.

Copying the files is not by itself enough to make the copy readable. The
verification receipt (`<db>.verified.json`) binds a database to the
absolute path, the host, and the file size and mtime at which it was
verified, so a copy — even a byte-identical one — fails that binding and
search reports `dataset-unverified`. Re-verify the copy in place with
`accept_copy`, which re-hashes the file, checks it against the manifest
that travels with it, and writes a fresh receipt for this location:

```python
python - <<'EOF'
from pathlib import Path
from localdb import accept_copy
accept_copy(Path("danbooru_wiki.db"))  # or the posts database
print("verified")
EOF
```

Run it from this folder so `localdb` is importable, with
`<db>.manifest.json` sitting next to the database. If the bytes differ
from the manifest, `accept_copy` raises `copy-mismatch` and writes
nothing. A database with a non-empty `-wal`/`-journal` side file is
refused as not sealed, so make sure it is closed cleanly first.

## 9. The DuckDB aggregate (count / related acceleration)

The `count` and `related` aggregations can also run against
`danbooru_posts.duckdb`, a derived file built from the canonical SQLite
posts database. The canonical database stays SQLite; the DuckDB file is a
rebuildable derivative, and responses keep the same shape and meaning
either way.

### Converting

After updating the posts database, run the converter when needed. The
canonical database is opened read-only; the derivative is assembled via
Parquet and only switched in after verification passes.

```text
python posts_duckdb.py
```

- The converter version is `CONVERTER_VERSION` in `posts_duckdb.py`; the
  record also stores the DuckDB version actually used.
- The converter loads the DuckDB `sqlite` extension (`INSTALL sqlite`).
  On the first run the extension is downloaded into `.duckdb_ext` inside
  the tool folder (the directory is fixed because the default `~/.duckdb`
  may not be writable), so the first conversion needs network access; in
  an offline environment, install the extension beforehand.
- Temporary files are created under `.duckdb_build` in the tool folder and
  are not left behind, whether the run succeeds or fails.

### Verification before switching

Before any switch, the converter checks that the derivative agrees with
the canonical database on: every table's row count, the in-scope post
count (excluding deleted, pending, and banned posts), and reference
aggregations (a 2-tag `count`, and the top-10 co-occurrence counts of
`related` for `cafe` and `lingerie`) — comparing canonical-side values
against derivative-side values. Fixed expected values are never used as
pass/fail criteria; differences against the current snapshot are shown as
reference only. If anything disagrees, no switch happens.

To verify the existing derivative and record without converting:

```text
python posts_duckdb.py --verify-only
```

### The conversion record and activation

`danbooru_posts.duckdb.record.json` stores the canonical database's
verified data version, the DuckDB and converter versions, per-table row
counts, the artifact's SHA-256 and size, the conversion time, and
`activated`. Search uses the derivative only when `activated` is true.

### When conversion fails

The switch proceeds in the order "inactive record → artifact → active
record". Wherever it stops, search sees a missing, inactive, or
version-mismatched record and falls back to the SQLite route. If the
failure happens before the switch, the previous artifact and record remain
in place, still consistent with each other.

On failure, nothing is switched; the reason, time, whether switching had
begun, and whether the temporary folder could be removed are written to
`danbooru_posts.duckdb.failure.json`. A leftover temporary folder is
itself treated as a failure and leaves the record inactive. Remove the
cause and run the same command again.

### Pinning to SQLite and unpinning

- Pin (never use the derivative): set `activated` to `false` in the
  conversion record, or move the record aside. Search then runs entirely
  on the SQLite route.
- Unpin (use the derivative again): rebuild and activate with
  `python posts_duckdb.py`, or restore the record you moved aside. A
  record whose `sourceDataVersion` does not match the canonical database's
  current data version is never used.

### Operation log

After a search completes, one line is appended to
`duckdb_operations.log.jsonl`: the route actually used, any fallback
reason, success or failure, the DuckDB attempt time (`attemptSeconds`) and
the whole-search time (`totalSeconds`), and the versions used. The JSON
response itself does not change.

The destination can be changed with the `DANBOORU_OPERATION_LOG`
environment variable (set it to an empty string to disable logging).

### Timeout

`timeoutSeconds` applies to DuckDB aggregation just as it does to the
SQLite route. If the deadline passes, the query returns `query-timeout`;
it is not hidden behind a fallback to SQLite.
