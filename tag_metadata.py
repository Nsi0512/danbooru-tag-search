"""Versioned tag tables and read-only metadata operations."""
from __future__ import annotations
import json
import re
import sqlite3
from localdb import LocalError, check_wiki_schema, now
from localdb import database

DDL = """
CREATE TABLE IF NOT EXISTS tag_data(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, category INTEGER NOT NULL, is_deprecated INTEGER NOT NULL CHECK(is_deprecated IN (0,1)), post_count INTEGER NOT NULL, updated_at TEXT NOT NULL, fetched_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS tag_aliases(id INTEGER PRIMARY KEY, antecedent_name TEXT NOT NULL, consequent_name TEXT NOT NULL, status TEXT NOT NULL, updated_at TEXT NOT NULL, fetched_at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS alias_lookup ON tag_aliases(antecedent_name,status);
CREATE TABLE IF NOT EXISTS tag_implications(id INTEGER PRIMARY KEY, antecedent_name TEXT NOT NULL, consequent_name TEXT NOT NULL, status TEXT NOT NULL, updated_at TEXT NOT NULL, fetched_at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS implication_lookup ON tag_implications(antecedent_name,status);
CREATE TABLE IF NOT EXISTS wiki_links(source TEXT NOT NULL,target TEXT NOT NULL,PRIMARY KEY(source,target));
CREATE TABLE IF NOT EXISTS wiki_source(id INTEGER PRIMARY KEY,title TEXT NOT NULL UNIQUE,updated_at TEXT NOT NULL,is_deleted INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS dataset_state(name TEXT PRIMARY KEY, state_json TEXT NOT NULL);
"""
TABLES = {"tags": "tag_data", "aliases": "tag_aliases", "implications": "tag_implications"}
EXTRA_TABLES = tuple(TABLES.values()) + ("wiki_links", "wiki_source", "dataset_state")

def migrate(c):
    version = check_wiki_schema(c)
    if version == 0:
        for statement in DDL.split(';'):
            if statement.strip():c.execute(statement)
        c.execute('PRAGMA user_version=2')
    return 2

def state(c, name):
    if c.execute('PRAGMA user_version').fetchone()[0] != 2:
        return {"status": "not-installed", "complete": False}
    row = c.execute('SELECT state_json FROM dataset_state WHERE name=?', [name]).fetchone()
    return json.loads(row[0]) if row else {"status": "not-fetched", "complete": False}

def write_state(c, name, value):
    c.execute('INSERT OR REPLACE INTO dataset_state VALUES (?,?)', (name,json.dumps(value,ensure_ascii=False,sort_keys=True)))

def all_states(c):
    if c.execute('PRAGMA user_version').fetchone()[0] != 2:
        return {}
    return {r[0]:json.loads(r[1]) for r in c.execute('SELECT name,state_json FROM dataset_state ORDER BY name')}

def checked_record(kind, row, fetched_at):
    if not isinstance(row, dict) or type(row.get('id')) is not int or row['id'] <= 0:
        raise LocalError('invalid-api-record','APIのIDが不正です。')
    if kind=='wiki':
        if not isinstance(row.get('title'),str) or not row['title'] or not isinstance(row.get('body'),str) or not isinstance(row.get('updated_at'),str) or type(row.get('is_deleted')) is not bool:
            raise LocalError('invalid-api-record','Wikiの必須項目が不正です。')
        return row
    fields = ['name','updated_at'] if kind=='tags' else ['antecedent_name','consequent_name','status','updated_at']
    if any(not isinstance(row.get(k),str) or not row[k] or len(row[k].encode())>65536 for k in fields):
        raise LocalError('invalid-api-record','APIの必須文字列が不正です。')
    if kind=='tags':
        if type(row.get('category')) is not int or row['category'] not in (0,1,3,4,5) or type(row.get('is_deprecated')) is not bool or type(row.get('post_count')) is not int or row['post_count']<0:
            raise LocalError('invalid-api-record','APIのタグ属性が不正です。')
        return (row['id'],row['name'],row['category'],int(row['is_deprecated']),row['post_count'],row['updated_at'],fetched_at)
    return (row['id'],row['antecedent_name'],row['consequent_name'],row['status'],row['updated_at'],fetched_at)

def upsert(c, kind, row, fetched_at):
    values = checked_record(kind,row,fetched_at)
    table=TABLES[kind]
    if kind=='tags':
        c.execute('INSERT INTO tag_data VALUES (?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET name=excluded.name,category=excluded.category,is_deprecated=excluded.is_deprecated,post_count=excluded.post_count,updated_at=excluded.updated_at,fetched_at=excluded.fetched_at',values)
        c.execute('UPDATE wiki_data SET category=? WHERE tag_name=?',(row['category'],row['name']))
    else:
        c.execute(f'INSERT INTO {table} VALUES (?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET antecedent_name=excluded.antecedent_name,consequent_name=excluded.consequent_name,status=excluded.status,updated_at=excluded.updated_at,fetched_at=excluded.fetched_at',values)

def upsert_wiki(c,row,empty_body='keep'):
    from build_wiki_db import dtext_to_plain
    checked_record('wiki',row,now())
    previous=c.execute('SELECT title FROM wiki_source WHERE id=?',[row['id']]).fetchone()
    if previous and previous[0]!=row['title']:
        c.execute('DELETE FROM wiki_data WHERE tag_name=?',[previous[0]])
        c.execute('DELETE FROM wiki_links WHERE source=?',[previous[0]])
    c.execute('INSERT INTO wiki_source VALUES (?,?,?,?) ON CONFLICT(id) DO UPDATE SET title=excluded.title,updated_at=excluded.updated_at,is_deleted=excluded.is_deleted',(row['id'],row['title'],row['updated_at'],int(row['is_deleted'])))
    c.execute('DELETE FROM wiki_links WHERE source=?',[row['title']])
    description=dtext_to_plain(row['body'])
    if row['is_deleted'] or (not description and empty_body=='skip'):
        c.execute('DELETE FROM wiki_data WHERE tag_name=?',[row['title']]);return
    category=c.execute('SELECT category FROM tag_data WHERE name=?',[row['title']]).fetchone()
    if not category:category=c.execute('SELECT category FROM wiki_data WHERE tag_name=?',[row['title']]).fetchone()
    c.execute('INSERT OR REPLACE INTO wiki_data VALUES (?,?,?)',(row['title'],category[0] if category else 0,description))
    c.executemany('INSERT OR IGNORE INTO wiki_links VALUES (?,?)',[(row['title'],x) for x in extract_links(row['body'])])

def resolve(c, tags):
    from search_core import strings
    strings(tags,'tags',15)
    alias_state,tag_state=state(c,'aliases'),state(c,'tags')
    rows=[]
    for original in tags:
        name=original.strip().lower().replace(' ','_')
        if not name or any(ch.isspace() for ch in name):
            raise LocalError('invalid-input','単一タグ名を指定してください。')
        seen=set();chain=[];problem=None
        if c.execute('PRAGMA user_version').fetchone()[0]==2:
            for _ in range(16):
                if name in seen:
                    problem='alias-cycle';break
                seen.add(name)
                matches=list(c.execute("SELECT consequent_name FROM tag_aliases WHERE antecedent_name=? AND status='active' ORDER BY id",[name]))
                targets=sorted(set(r[0] for r in matches))
                if len(targets)>1:
                    problem='alias-conflict';break
                if not targets:
                    if not alias_state.get('complete'):problem='aliases-incomplete'
                    break
                chain.append({'from':name,'to':targets[0]});name=targets[0]
            else: problem='alias-limit'
            row=c.execute('SELECT name,category,is_deprecated,post_count,updated_at,fetched_at FROM tag_data WHERE name=?',[name]).fetchone()
        else:
            problem='metadata-not-installed';row=None
        registration='registered' if row else 'not-found-in-snapshot' if tag_state.get('complete') else 'not-recorded'
        rows.append({'input':original,'normalizedTag':original.strip().lower().replace(' ','_'),
            'canonicalTag':name if problem is None else None,'lookupTag':name,'aliasChain':chain,
            'resolution':'unresolved' if problem else 'resolved','reason':problem,
            'registration':registration,'isDeprecated':bool(row[2]) if row else None,
            'category':row[1] if row else None,'officialPostCount':row[3] if row else None,
            'officialFetchedAt':row[5] if row else None,'officialFetchedAtMeaning':'collection-window-start',
            'officialFetchedThrough':tag_state.get('fetchedAt') if row else None,'liveVerified':False,
            'wikiPresent':c.execute('SELECT 1 FROM wiki_data WHERE tag_name=?',[name]).fetchone() is not None})
    return {'status':'partial' if any(r['reason'] or r['registration']=='not-recorded' for r in rows) else 'ok',
            'rows':rows,'coverage':{'tags':tag_state,'aliases':alias_state},'unsupported':['model-effect']}

def implications(c, tag):
    from search_core import strings
    strings([tag],'tag',1)
    s=state(c,'implications')
    values=[] if c.execute('PRAGMA user_version').fetchone()[0]!=2 else [r[0] for r in c.execute("SELECT DISTINCT consequent_name FROM tag_implications WHERE antecedent_name=? AND status='active' ORDER BY consequent_name LIMIT 101",[tag])]
    return {'status':'ok' if s.get('complete') else 'partial','tag':tag,'impliedTags':values[:100],
            'truncated':len(values)>100,'directOnly':True,'coverage':s,'changesPrompt':False}

def extract_links(body):
    return sorted(set(m.split('|',1)[0].strip().replace(' ','_') for m in re.findall(r'\[\[([^\[\]]+)\]\]',body or '') if m.split('|',1)[0].strip()))

def copy_extra_tables(source_path, target):
    """Full wiki rebuilds retain the known extension tables, never unknown tables."""
    from pathlib import Path
    p=Path(source_path).resolve()
    if not p.is_file():return
    with database(p.as_uri()+'?mode=ro',uri=True) as source:
        if check_wiki_schema(source)==0:return
        for statement in DDL.split(';'):
            if statement.strip():target.execute(statement)
        for table in EXTRA_TABLES:
            for rows in iter(lambda cur=source.execute('SELECT * FROM '+table):cur.fetchmany(1000),[]):
                target.executemany('INSERT INTO '+table+' VALUES ('+','.join('?' for _ in rows[0])+')',rows)
        target.execute('PRAGMA user_version=2')
