# Danbooru Tag Search — Local Database Tools

A set of tools that mirrors Danbooru's tag information into local databases
so that tag lookup, co-occurrence counting, and related-tag ranking can be
answered locally, without touching the network at query time.

It is built for AI agents and prompt research: an agent that needs to check
how a tag is spelled, what it means, or which tags are actually used together
on real posts gets one JSON answer from one local entry point.

> **No data is included in this repository.** This repository ships only
> the tools; every user builds their own databases. The wiki (tag
> dictionary) data is fetched from Danbooru's official API by the included
> builders. The initial posts database is built from a pinned third-party
> Parquet metadata snapshot hosted on Hugging Face
> (`Shio-Koube/Danbooru-2026-parquet-metadata`, pinned in
> `parquet_columns.py`) — a full-history initial build is not practical
> through the API. Bounded corrections afterwards do use the official API.

## What it does

- **Tag search** — find tags by name or by wiki description text
  (spelling checks, meaning checks).
- **Co-occurrence count** — count how many posts carry a given combination
  of 2–4 tags together.
- **Related tags** — rank the tags that most often appear together with a
  given tag (binary-cosine similarity over the post snapshot).

## Components

All scripts live in this folder and import each other by module name, so
keep them together.

| Files | Role |
|---|---|
| `search_wiki.py`, `search_core.py`, `localdb.py`, `tag_metadata.py` | The search entry point and the wiki/tag dictionary queries |
| `post_index.py`, `post_duckdb.py` | Post co-occurrence counting and related-tag ranking (SQLite, with an optional DuckDB aggregate) |
| `build_wiki_db.py`, `sync_metadata.py`, `wiki_update.py` | Wiki database builder and the metadata fetch/update engine |
| `parquet_columns.py`, `parquet_footer.py`, `build_posts.py`, `import_posts.py` | Posts database build from a public Parquet metadata snapshot (column-limited download) |
| `recheck_posts.py` | Bounded correction of the posts snapshot against the live Danbooru API |
| `posts_duckdb.py` | Converter that builds the optional DuckDB aggregate from the SQLite posts database |
| `run_pipeline.py`, `refresh_*.py` | Reference implementation of a full posts-database rebuild — not runnable as shipped (see UPDATE_GUIDE.md section 7) |
| `schema/` | Table definitions for both databases (reference / manual empty-database creation — see the note below) |
| `search_config.json` | Search settings: database file names, limits, and the related-tag ranking options |

If you create a database by hand from `schema/` instead of letting the
builders create it, keep the `PRAGMA user_version` line in each file
(2 for the wiki database, whose definition includes the extended metadata
tables; 1 for the posts database). The tools check this version and reject
a mismatch with `schema-mismatch`. A hand-created database is only a
starting point: it carries no manifest or verification receipt, so let the
builders populate and seal it before expecting search to read it.

## Requirements

- Python 3.10 or later.
- The search tools and the wiki builder use only the standard library.
- Optional packages (see `requirements.txt`):
  - `pyarrow` — only for building the posts database from the Parquet snapshot.
  - `duckdb` — only for the optional DuckDB aggregate (`posts_duckdb.py`
    converter and the accelerated count/related route). Without it, counting
    and ranking still work through the SQLite route.

## Setup

### 1. The wiki (tag dictionary) database

This is the light start: tag search, descriptions, aliases, implications,
and wiki links work with this database alone.

```text
python build_wiki_db.py --out danbooru_wiki.db --work-dir work/wiki --mode full --empty-body keep
python sync_metadata.py --config search_config.json --mode full --datasets aliases implications --work-dir work/meta-aliases --result work/meta-aliases-result.json
```

The first command downloads all wiki pages and the full tag list from the
Danbooru API, registers both under ID-based tracking, and creates and
seals `danbooru_wiki.db`. The second command adds the two datasets the
first one does not fetch: tag aliases and tag implications (needed by the
`resolve` and `implications` actions). Use a fresh `--work-dir` for each
fetch run; reuse the same one only together with `--resume` to continue
an interrupted run.

The builders seal each database with a manifest (`<db>.manifest.json`) and
a verification receipt; the search entry point checks them before reading.

### 2. The posts database (for counting and related tags)

Be aware before you start: this snapshot covers on the order of
**12.5 million posts**. The build downloads only the six columns it needs
(about 1.1 GB from the pinned public Parquet snapshot
`Shio-Koube/Danbooru-2026-parquet-metadata`), but the resulting SQLite file
is roughly 15 GB and the build takes a while. If you only need tag lookup,
skip this step — the wiki database alone is a complete, much lighter setup.

```text
python parquet_columns.py --inspect --structural-metadata-approved --out work/plan.json
python build_posts.py --plan work/plan.json --work-dir work/posts --db danbooru_posts.db --result work/posts-result.json --budget-root . --acquisition-approved --construction-approved
```

The `--inspect` step reads only the Parquet footer metadata and writes a
column-selection plan; review the plan (and the transfer size it implies)
before approving the actual download. `build_posts.py` never overwrites an
existing posts database, and an unfinished candidate is never published as
the finished database. Both `--db` and `--work-dir` must be located under
`--budget-root`: that folder is the build's disk-budget area, and paths
outside it are refused with a `budget-scope` error. With
`--budget-root .` the tool folder itself is the budget area, so the
finished database lands next to the scripts, where `search_config.json`
expects it.

Optionally, after the build:

```text
python posts_duckdb.py
```

builds `danbooru_posts.duckdb`, an aggregate copy that the `count` and
`related` actions use when it is present and activated. The SQLite database
remains the source of truth; see UPDATE_GUIDE.md for details. Note that
the first conversion downloads the DuckDB `sqlite` extension into
`.duckdb_ext` (`INSTALL sqlite`), so the first run needs network access;
in an offline environment the extension has to be installed beforehand.

## Searching

Version 2.1.2: combination counts now scan from the rarest tag, cutting median count time by 35-58% on reference combinations.
Version 2.1.1: description search now ranks matches with a single pass
over the wiki table. Results are unchanged; in local measurements on the
full database, description searches run roughly 25–49% faster.

The entry point is `search_wiki.py --request-json`: it reads one JSON
request from stdin and prints one JSON response.

```bash
echo '{"action":"search","mode":"tag","keywords":["long hair"]}' | python search_wiki.py --request-json
echo '{"action":"get","tag":"long_hair"}' | python search_wiki.py --request-json
echo '{"action":"count","tags":["blue_hair","long_hair"]}' | python search_wiki.py --request-json
echo '{"action":"related","tag":"cafe","limit":10}' | python search_wiki.py --request-json
```

### Resident mode (JSON Lines)

```text
python search_wiki.py --config search_config.json --request-jsonl
```

One process serves many requests in order. Standard input and output are
UTF-8 JSON Lines: one request per line, one response per line, flushed
immediately. Nothing but responses is written to stdout. Processing is
identical to the single-request mode, and all nine actions can be mixed in
one process.

- Each request is limited to 131,072 bytes (the JSON text, excluding the
  line feed and one trailing CR). An overlong line is discarded to its end,
  answered with `invalid-input`, and processing continues with the next
  line. Empty lines are ignored.
- A failed request (malformed JSON, unknown action, version mismatch,
  invalid config, and so on) returns an error response; the process keeps
  running. Only a config load failure at startup is fatal (message to
  stderr, exit code 1). EOF on stdin exits with code 0.
- The config file is reloaded for every request, so config updates take
  effect from the next request, and the versions in each response describe
  what was actually used. Databases are opened and closed per request, so
  no connection or lock is held while waiting, and a replaced database is
  read with its new data version from the next request.
- `engineRevision` is pinned to the code loaded at process start. Restart
  the resident process after replacing the code; comparing a fresh
  process's `status` `engineRevision` tells whether a restart is needed.
- Capability check: the `status` response lists `supportedTransports`;
  resident mode is available when it contains `request-jsonl` (engine
  2.1.0 and later). Older versions answer `status` without that field.

The nine actions:

| Action | Input | Returns |
|---|---|---|
| `search` | `mode` (`tag`/`desc`/`all`), `keywords`, optional `match`, `category`, `limit`, `offset` | Tags matching the name and/or description |
| `get` | `tag`, optional `offset`, `limit` | One tag's wiki entry; the description is cut at `limit` characters (default 4000) — page through the rest with `offset` set to the returned `nextDescriptionOffset` |
| `lookup` | `tags` (up to 15) | Found/not-found plus entry for each named tag |
| `resolve` | `tags`, optional `includeWiki`, `wikiLimit`, `descriptionChars`, `includeImplications` | Canonical tag names after following aliases; optionally also wiki excerpts and implications |
| `implications` | `tag` | Tags directly implied by the given tag |
| `wiki-links` | `tag` | Tags linked from the given tag's wiki page |
| `status` | — | Row count and per-dataset state of the wiki database |
| `count` | `tags` (2–4 distinct) | Number of posts carrying all of them (posts that are deleted, pending, or banned are out of scope) |
| `related` | `tag`, optional `limit`, `offset`, `includeExcluded` | Related tags ranked by binary-cosine similarity |

For `related`, the tags listed in `ranking.excludedTags` in
`search_config.json` and (with `ranking.excludeMeta`) meta-category tags are
filtered out by default; pass `"includeExcluded": true` to disable the
filtering.

Note on coverage: `search`, `get`, and `lookup` read the wiki table only,
so they cover only tags that have a wiki page. A tag can exist on Danbooru
without a wiki page and still be invisible to them. To check whether a tag
name exists at all — and to follow aliases to the canonical name — use
`resolve`, which answers from the tag and alias tables and also reports
whether the resolved tag has a wiki page (`wikiPresent`).

`resolve` can fetch more in the same call. With `"includeWiki": true` the
response gains a `wiki` block: excerpts for the first `wikiLimit` resolved
canonical tags (1–15, default 3), each cut at `descriptionChars` (default
2048); a tag without a wiki page still occupies a slot and returns
`found: false`. With `"includeImplications": true` it gains an
`implications` block with the direct implications of each resolved,
registered, non-deprecated tag. These four arguments belong to `resolve`
only — passing them to another action is an `invalid-input` error — and
they are validated even when the switches are off.

There is also a legacy positional form for quick manual checks:

```text
python search_wiki.py tag long hair
```

Database paths in `search_config.json` are resolved relative to the config
file, so the databases normally sit next to the scripts.

## Updating

See [UPDATE_GUIDE.md](UPDATE_GUIDE.md) for the incremental update
procedures for both databases, the posts correction flow, and the DuckDB
aggregate conversion.

## About the data

- All data comes from [Danbooru](https://danbooru.donmai.us) through its
  official API (plus the pinned public Parquet metadata snapshot for the
  initial posts build). Only tag and post metadata is handled — no image
  data is fetched or stored.
- Wiki page text is written by Danbooru's users. Danbooru's own terms
  describe tags and wiki pages as factual information; this project
  attributes the data to Danbooru and does not redistribute a built
  database.
- If you are a rights holder or a Danbooru contributor and want content
  removed from a database built with these tools, please open an issue in
  this repository. Removal requests are reflected through the update flow
  in line with how the source data is handled on Danbooru itself.

## License

MIT License. See [LICENSE](LICENSE) for the full text.
