-- posts_db.sql: table and index definitions for danbooru_posts.db (no data rows)
PRAGMA user_version = 1;

-- table: post_state
CREATE TABLE post_state(name TEXT PRIMARY KEY,state_json TEXT NOT NULL);

-- table: post_tag_names
CREATE TABLE post_tag_names(id INTEGER PRIMARY KEY,name TEXT NOT NULL UNIQUE);

-- table: post_tags
CREATE TABLE post_tags(post_id INTEGER NOT NULL,tag_id INTEGER NOT NULL,PRIMARY KEY(post_id,tag_id)) WITHOUT ROWID;

-- table: posts
CREATE TABLE posts(id INTEGER PRIMARY KEY,updated_at TEXT NOT NULL,is_deleted INTEGER NOT NULL,is_pending INTEGER NOT NULL,is_banned INTEGER NOT NULL,content_hash TEXT NOT NULL);

-- table: tag_counts
CREATE TABLE tag_counts(tag_id INTEGER PRIMARY KEY,count INTEGER NOT NULL CHECK(count>=0));

-- index: tag_posts
CREATE INDEX tag_posts ON post_tags(tag_id,post_id);
