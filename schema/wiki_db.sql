-- wiki_db.sql: table and index definitions for danbooru_wiki.db (no data rows)
-- The extended metadata tables below require schema version 2.
PRAGMA user_version = 2;

-- table: dataset_state
CREATE TABLE dataset_state(name TEXT PRIMARY KEY, state_json TEXT NOT NULL);

-- table: tag_aliases
CREATE TABLE tag_aliases(id INTEGER PRIMARY KEY, antecedent_name TEXT NOT NULL, consequent_name TEXT NOT NULL, status TEXT NOT NULL, updated_at TEXT NOT NULL, fetched_at TEXT NOT NULL);

-- table: tag_data
CREATE TABLE tag_data(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, category INTEGER NOT NULL, is_deprecated INTEGER NOT NULL CHECK(is_deprecated IN (0,1)), post_count INTEGER NOT NULL, updated_at TEXT NOT NULL, fetched_at TEXT NOT NULL);

-- table: tag_implications
CREATE TABLE tag_implications(id INTEGER PRIMARY KEY, antecedent_name TEXT NOT NULL, consequent_name TEXT NOT NULL, status TEXT NOT NULL, updated_at TEXT NOT NULL, fetched_at TEXT NOT NULL);

-- table: wiki_data
CREATE TABLE wiki_data(tag_name TEXT PRIMARY KEY, category INTEGER, description TEXT);

-- table: wiki_links
CREATE TABLE wiki_links(source TEXT NOT NULL,target TEXT NOT NULL,PRIMARY KEY(source,target));

-- table: wiki_source
CREATE TABLE wiki_source(id INTEGER PRIMARY KEY,title TEXT NOT NULL UNIQUE,updated_at TEXT NOT NULL,is_deleted INTEGER NOT NULL);

-- index: alias_lookup
CREATE INDEX alias_lookup ON tag_aliases(antecedent_name,status);

-- index: implication_lookup
CREATE INDEX implication_lookup ON tag_implications(antecedent_name,status);
