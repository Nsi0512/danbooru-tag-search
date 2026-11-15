"""PC-only posting lists, exact intersections, and binary cosine ranking."""
from __future__ import annotations
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import time
from localdb import LocalError,canonical,readonly,load_config,envelope,bounded
from search_core import strings,integer,reject_unknown

SCOPE='not-deleted-not-pending-not-banned-v1'
POST_DDL='''
CREATE TABLE posts(id INTEGER PRIMARY KEY,updated_at TEXT NOT NULL,is_deleted INTEGER NOT NULL,is_pending INTEGER NOT NULL,is_banned INTEGER NOT NULL,content_hash TEXT NOT NULL);
CREATE TABLE post_tag_names(id INTEGER PRIMARY KEY,name TEXT NOT NULL UNIQUE);
CREATE TABLE post_tags(post_id INTEGER NOT NULL,tag_id INTEGER NOT NULL,PRIMARY KEY(post_id,tag_id)) WITHOUT ROWID;
CREATE INDEX tag_posts ON post_tags(tag_id,post_id);
CREATE TABLE tag_counts(tag_id INTEGER PRIMARY KEY,count INTEGER NOT NULL CHECK(count>=0));
CREATE TABLE post_state(name TEXT PRIMARY KEY,state_json TEXT NOT NULL);
PRAGMA user_version=1;
'''
ELIGIBLE='p.is_deleted=0 AND p.is_pending=0 AND p.is_banned=0'

def initialize(c):
    tables={r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if not tables:
        c.executescript(POST_DDL)
    validate(c)

def validate(c):
    tables={r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if c.execute('PRAGMA user_version').fetchone()[0]!=1 or tables!={'posts','post_tag_names','post_tags','tag_counts','post_state'}:
        raise LocalError('schema-mismatch','投稿DBの構造が未対応です。')
    expected={
      'posts':[('id','INTEGER',1),('updated_at','TEXT',0),('is_deleted','INTEGER',0),('is_pending','INTEGER',0),('is_banned','INTEGER',0),('content_hash','TEXT',0)],
      'post_tag_names':[('id','INTEGER',1),('name','TEXT',0)],
      'post_tags':[('post_id','INTEGER',1),('tag_id','INTEGER',2)],
      'tag_counts':[('tag_id','INTEGER',1),('count','INTEGER',0)],
      'post_state':[('name','TEXT',1),('state_json','TEXT',0)]}
    for table,columns in expected.items():
        if [(r[1],r[2].upper(),r[5]) for r in c.execute('PRAGMA table_info('+table+')')]!=columns:
            raise LocalError('schema-mismatch','投稿テーブルの列・型・キーが不一致です。')

def normalized(name):
    strings([name],'tag',1)
    value=name.strip().lower().replace(' ','_')
    if not value or any(c.isspace() for c in value):raise LocalError('invalid-input','単一タグを指定してください。')
    return value

def record(row):
    from datetime import datetime,timezone
    if not isinstance(row,dict) or type(row.get('id')) is not int or row['id']<=0 or not isinstance(row.get('tag_string'),str):
        raise LocalError('invalid-post','投稿ID・タグ集合が不正です。')
    if any(type(row.get(k)) is not bool for k in ['is_deleted','is_pending','is_banned']):
        raise LocalError('invalid-post','投稿状態が不正です。')
    try:stamp=datetime.fromisoformat(row['updated_at'].replace('Z','+00:00'))
    except (KeyError,ValueError,AttributeError):raise LocalError('invalid-post','投稿の更新日時が不正です。')
    if stamp.tzinfo is None:raise LocalError('invalid-post','投稿日時にはタイムゾーンが必要です。')
    tags=sorted(set(row['tag_string'].split()))
    if len(tags)>10000 or len(row['tag_string'].encode())>1048576:raise LocalError('post-too-large','投稿タグが上限を超えています。')
    flags=tuple(int(row[k]) for k in ['is_deleted','is_pending','is_banned'])
    normalized_stamp=stamp.astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00','Z')
    h=hashlib.sha256(canonical([tags,flags,normalized_stamp]).encode()).hexdigest()
    return row['id'],normalized_stamp,stamp,flags,h,tags

def apply_batch(c,rows,*,authoritative=False):
    """Caller owns one transaction. Old postings and new postings are never published separately."""
    from datetime import datetime
    changed=[];seen=set();skipped=0
    for value in rows:
        r=record(value);pid,updated,stamp,flags,h,tags=r
        if pid in seen:raise LocalError('duplicate-post','一つのバッチで投稿IDが重複しています。')
        seen.add(pid)
        old=c.execute('SELECT updated_at,is_deleted,is_pending,is_banned,content_hash FROM posts WHERE id=?',[pid]).fetchone()
        if old:
            oldstamp=datetime.fromisoformat(old[0].replace('Z','+00:00'))
            if old[4]==h or stamp<oldstamp:skipped+=1;continue
            if stamp==oldstamp and not authoritative:raise LocalError('post-version-conflict','同じ投稿版で内容が異なります。')
        changed.append((r,old))
    names=sorted({name for (r,_old) in changed for name in r[5]})
    c.executemany('INSERT OR IGNORE INTO post_tag_names(name) VALUES (?)',[(v,) for v in names])
    ids={}
    for start in range(0,len(names),500):
        part=names[start:start+500]
        ids.update((r[1],r[0]) for r in c.execute('SELECT id,name FROM post_tag_names WHERE name IN ('+','.join('?' for _ in part)+')',part))
    delta=Counter();insertions=[]
    for r,old in changed:
        pid,updated,_stamp,flags,h,tags=r
        old_ids={r[0] for r in c.execute('SELECT tag_id FROM post_tags WHERE post_id=?',[pid])} if old else set()
        new_ids={ids[name] for name in tags}
        if old and not any(old[1:4]):delta.subtract(old_ids)
        removed=old_ids-new_ids
        if removed==old_ids and removed:c.execute('DELETE FROM post_tags WHERE post_id=?',[pid])
        elif removed:c.executemany('DELETE FROM post_tags WHERE post_id=? AND tag_id=?',[(pid,tid) for tid in removed])
        c.execute('INSERT INTO posts VALUES (?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET updated_at=excluded.updated_at,is_deleted=excluded.is_deleted,is_pending=excluded.is_pending,is_banned=excluded.is_banned,content_hash=excluded.content_hash',(pid,updated,*flags,h))
        insertions.extend((pid,tid) for tid in sorted(new_ids-old_ids))
        if not any(flags):delta.update(new_ids)
    c.executemany('INSERT INTO post_tags VALUES (?,?)',insertions)
    for tid,count in delta.items():
        if count>0:c.execute('INSERT INTO tag_counts VALUES (?,?) ON CONFLICT(tag_id) DO UPDATE SET count=tag_counts.count+excluded.count',(tid,count))
        elif count<0:
            changed_count=c.execute('UPDATE tag_counts SET count=count+? WHERE tag_id=?',(count,tid)).rowcount
            if changed_count!=1:raise LocalError('index-inconsistent','投稿索引の件数が不整合です。')
    return {'changed':len(changed),'skipped':skipped}

def lookup_id(c,name):
    row=c.execute('SELECT id FROM post_tag_names WHERE name=?',[name]).fetchone()
    return row[0] if row else None

# --- DuckDB 派生ファイル経路（使えないときは SQLite 経路で完遂する） ---

def _root():
    return Path(__file__).resolve().parent

def _iso_now():
    from datetime import datetime,timezone
    return datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00','Z')

def _log_route(action,route,reason,record,attempt_seconds,total_seconds,ok,source_version,error=None):
    """検索完遂後に1行残す。応答は変えない。失敗しても検索は止めない。"""
    try:
        from post_duckdb import log_operation
        log_operation(_root(),{'at':_iso_now(),'action':action,'route':route,
            'fallbackReason':reason,'ok':ok,'error':error,
            'attemptSeconds':round(attempt_seconds,6),'totalSeconds':round(total_seconds,6),
            'duckdbVersion':(record or {}).get('duckdbVersion'),
            'converterVersion':(record or {}).get('converterVersion'),
            'sourceDataVersion':source_version})
    except Exception:
        pass

def _query_with_deadline(con,work,deadline):
    """期限付きで DuckDB の処理を実行する。期限超過は SQLite 経路と同じ query-timeout にする。"""
    import threading
    box={}
    def run():
        try:box['value']=work()
        except BaseException as e:box['error']=e
    thread=threading.Thread(target=run,daemon=True)
    thread.start()
    thread.join(max(0.0,deadline-time.monotonic()))
    if thread.is_alive():
        try:con.interrupt()
        except Exception:pass
        thread.join(5.0)
        raise LocalError('query-timeout','検索を完了できませんでした。DB状態と期限を確認してください。')
    if 'error' in box:raise box['error']
    return box['value']

def _derivative(manifest):
    """変換記録と読み取り専用接続を得る。(record, con, reason)。"""
    try:
        import post_duckdb
    except ImportError:
        return None,None,'access-module-missing'
    record,why=post_duckdb.load_record(_root())
    if record is None:return None,None,why or 'record-unreadable'
    if manifest is None:return record,None,'source-version-unknown'
    con,why=post_duckdb.open_session(_root(),record,manifest['dataVersion'])
    if con is None:return record,None,why or 'open-failed'
    return record,con,None

def _tag_ids_by_name(c,names):
    out=set()
    names=[n for n in names if isinstance(n,str) and n]
    for start in range(0,len(names),400):
        part=names[start:start+400]
        out|={r[0] for r in c.execute('SELECT id FROM post_tag_names WHERE name IN ('
            +','.join('?' for _ in part)+')',part)}
    return out

def _excluded_ids(c,config,include_excluded,has_wiki):
    """除外対象のローカルtag_id集合。入力エラー・Wiki欠落は例外のまま通す。"""
    if include_excluded:return set()
    excluded=_tag_ids_by_name(c,config['ranking']['excludedTags'])
    if config['ranking']['excludeMeta']:
        if not has_wiki:raise LocalError('metadata-required','メタタグ除外には照合済みタグ情報DBが必要です。')
        excluded|=_tag_ids_by_name(c,[r[0] for r in c.execute('SELECT name FROM wiki.tag_data WHERE category=5')])
    return excluded

def _names_by_id(c,ids):
    out={}
    ids=list(ids)
    for start in range(0,len(ids),400):
        part=ids[start:start+400]
        out.update((r[0],r[1]) for r in c.execute('SELECT id,name FROM post_tag_names WHERE id IN ('
            +','.join('?' for _ in part)+')',part))
    return out

def _duckdb_count(ids,manifest,config):
    t0=time.perf_counter()
    record,con,why=_derivative(manifest)
    if con is None:return None,why,record,round(time.perf_counter()-t0,4)
    deadline=time.monotonic()+config['timeoutSeconds']
    sql=('SELECT count(*) FROM post_tags a JOIN posts p ON p.id=a.post_id '
         'WHERE a.tag_id=? AND p.is_deleted=0 AND p.is_pending=0 AND p.is_banned=0'
         +''.join(' AND EXISTS(SELECT 1 FROM post_tags o WHERE o.post_id=a.post_id AND o.tag_id=?)'
                  for _ in ids[1:]))
    try:
        value=_query_with_deadline(con,lambda:con.execute(sql,list(ids)).fetchone()[0],deadline)
        return int(value),None,record,round(time.perf_counter()-t0,4)
    except LocalError:
        raise
    except Exception:
        return None,'query-failed',record,round(time.perf_counter()-t0,4)
    finally:
        try:con.close()
        except Exception:pass

def _duckdb_related(c,name,tid,na,limit,offset,config,include_excluded,has_wiki,manifest):
    """候補（整数のみ）を取り、除外・採点・整列・切出しはここで行う。"""
    t0=time.perf_counter()
    record,con,why=_derivative(manifest)
    if con is None:return None,why,record,round(time.perf_counter()-t0,4)
    deadline=time.monotonic()+config['timeoutSeconds']
    try:
        from post_duckdb import eligible_count,related_candidates
        eligible=_query_with_deadline(con,lambda:eligible_count(con,tid),deadline)
        if eligible!=na:
            return None,'eligible-mismatch',record,round(time.perf_counter()-t0,4)
        candidates=_query_with_deadline(con,lambda:related_candidates(con,tid),deadline)
    except LocalError:
        raise
    except Exception:
        return None,'query-failed',record,round(time.perf_counter()-t0,4)
    finally:
        try:con.close()
        except Exception:pass

    excluded=_excluded_ids(c,config,include_excluded,has_wiki)
    rows=[r for r in candidates if r[0] not in excluded]
    rank=lambda value,count:1.0*value*value/count
    rows.sort(key=lambda r:(-rank(r[1],r[2]),-r[2],r[0]))
    need=offset+limit
    if need>=len(rows):
        window=rows
    else:
        rk,ct=rank(rows[need-1][1],rows[need-1][2]),rows[need-1][2]
        end=need
        while end<len(rows) and rank(rows[end][1],rows[end][2])==rk and rows[end][2]==ct:
            end+=1
        window=rows[:end]
    names=_names_by_id(c,[r[0] for r in window])
    named=[(names[r[0]],r[1],r[2]) for r in window if r[0] in names]
    named.sort(key=lambda r:(-rank(r[1],r[2]),-r[2],r[0]))
    page=named[offset:offset+limit]
    more=len(rows)>offset+len(page)
    return {'tag':name,'queryCount':na,
            'items':[{'tag':r[0],'cooccurrenceCount':r[1],'localPostCount':r[2],
                      'score':r[1]/math.sqrt(na*r[2])} for r in page],
            'hasMore':more,'nextOffset':offset+limit if more else None,
            'metric':'binary-cosine','tieOrder':['score-desc','localPostCount-desc','tag-asc']},None,record,round(time.perf_counter()-t0,4)

def count_combo(c,tags,manifest=None,config=None):
    started=time.perf_counter()
    state={'route':'sqlite','reason':None,'record':None,'attempt':0.0,'ok':False,'error':None}
    try:
        strings(tags,'tags',4)
        names=[normalized(v) for v in tags]
        if len(names)<2 or len(set(names))!=len(names):raise LocalError('invalid-input','異なる2〜4語を指定してください。')
        ids=[lookup_id(c,v) for v in names]
        if None in ids:return {'tags':names,'count':0,'missingTags':[n for n,i in zip(names,ids) if i is None]}
        if config is not None:
            state['route']='duckdb'
            attempt_started=time.perf_counter()
            try:
                value,why,record,seconds=_duckdb_count(ids,manifest,config)
            except BaseException:
                state['attempt']=time.perf_counter()-attempt_started
                raise
            state.update(route='duckdb' if why is None else 'sqlite',reason=why,record=record,attempt=seconds)
            if why is None:
                return {'tags':names,'count':value,'missingTags':[]}
        else:
            state['reason']='no-config'
        # Scan the smallest posting list and probe the others by (post_id,tag_id).
        # Cached counts choose the execution order only; the returned count is exact.
        sizes={tid:(c.execute('SELECT count FROM tag_counts WHERE tag_id=?',[tid]).fetchone() or [0])[0] for tid in ids}
        ordered=sorted(ids,key=lambda tid:sizes[tid])
        sql='SELECT count(*) FROM post_tags base JOIN posts p ON p.id=base.post_id WHERE base.tag_id=? AND '+ELIGIBLE
        sql+=''.join(' AND EXISTS(SELECT 1 FROM post_tags other WHERE other.post_id=base.post_id AND other.tag_id=?)' for _ in ordered[1:])
        value=c.execute(sql,ordered).fetchone()[0]
        return {'tags':names,'count':value,'missingTags':[]}
    except BaseException as e:
        state['error']=getattr(e,'code',type(e).__name__)
        raise
    finally:
        state['ok']=state['error'] is None
        _log_route('count',state['route'],state['reason'],state['record'],state['attempt'],
                   time.perf_counter()-started,state['ok'],
                   None if manifest is None else manifest.get('dataVersion'),state['error'])

def related(c,tag,limit,offset,config,include_excluded=False,has_wiki=False,manifest=None):
    started=time.perf_counter()
    state={'route':'sqlite','reason':None,'record':None,'attempt':0.0,'ok':False,'error':None}
    try:
        name=normalized(tag);tid=lookup_id(c,name)
        na=c.execute('SELECT count FROM tag_counts WHERE tag_id=?',[tid]).fetchone() if tid else None
        na=na[0] if na else 0
        if na==0:return {'tag':name,'queryCount':0,'items':[],'hasMore':False,'nextOffset':None}
        if manifest is not None:
            state['route']='duckdb'
            attempt_started=time.perf_counter()
            try:
                result,why,record,seconds=_duckdb_related(c,name,tid,na,limit,offset,config,include_excluded,has_wiki,manifest)
            except BaseException:
                state['attempt']=time.perf_counter()-attempt_started
                raise
            state.update(route='duckdb' if why is None else 'sqlite',reason=why,record=record,attempt=seconds)
            if why is None:return result
        else:
            state['reason']='no-manifest'
        exclusions=[] if include_excluded else config['ranking']['excludedTags']
        condition='co.tag_id != ?';params=[tid,tid]
        if exclusions:
            condition+=' AND names.name NOT IN ('+','.join('?' for _ in exclusions)+')';params+=exclusions
        if not include_excluded and config['ranking']['excludeMeta']:
            if not has_wiki:raise LocalError('metadata-required','メタタグ除外には照合済みタグ情報DBが必要です。')
            condition+=" AND NOT EXISTS(SELECT 1 FROM wiki.tag_data w WHERE w.name=names.name AND w.category=5)"
        sql=f'''WITH base AS (SELECT pt.post_id FROM post_tags pt JOIN posts p ON p.id=pt.post_id WHERE pt.tag_id=? AND {ELIGIBLE}),
      co AS (SELECT pt.tag_id,count(*) AS n FROM post_tags pt JOIN base ON base.post_id=pt.post_id GROUP BY pt.tag_id)
      SELECT names.name,co.n,counts.count,(1.0*co.n*co.n/counts.count) AS rank_squared
      FROM co JOIN tag_counts counts ON counts.tag_id=co.tag_id JOIN post_tag_names names ON names.id=co.tag_id
      WHERE counts.count>0 AND {condition}
      ORDER BY rank_squared DESC,counts.count DESC,names.name ASC LIMIT ? OFFSET ?'''
        values=c.execute(sql,params+[limit+1,offset]).fetchall()
        more=len(values)>limit
        return {'tag':name,'queryCount':na,'items':[{'tag':r[0],'cooccurrenceCount':r[1],'localPostCount':r[2],'score':r[1]/math.sqrt(na*r[2])} for r in values[:limit]],
            'hasMore':more,'nextOffset':offset+limit if more else None,'metric':'binary-cosine','tieOrder':['score-desc','localPostCount-desc','tag-asc']}
    except BaseException as e:
        state['error']=getattr(e,'code',type(e).__name__)
        raise
    finally:
        state['ok']=state['error'] is None
        _log_route('related',state['route'],state['reason'],state['record'],state['attempt'],
                   time.perf_counter()-started,state['ok'],
                   None if manifest is None else manifest.get('dataVersion'),state['error'])

def query_posts(request,config):
    action=request.get('action')
    if action=='count':reject_unknown(request,{'action','tags','expectedDataVersion'})
    else:reject_unknown(request,{'action','tag','limit','offset','includeExcluded','expectedDataVersion'})
    with readonly(config['postsDatabase'],config['timeoutSeconds']) as (c,manifest):
        validate(c)
        if request.get('expectedDataVersion') is not None and request['expectedDataVersion']!=manifest['dataVersion']:
            raise LocalError('version-mismatch','投稿データ版が変わりました。')
        manifests={'posts':manifest}
        if action=='count':result=count_combo(c,request.get('tags'),manifest,config)
        elif action=='related':
            limit=integer(request.get('limit',10),'limit',1,config['maxResults'])
            offset=integer(request.get('offset',0),'offset',0,100000)
            include=request.get('includeExcluded',False)
            if type(include) is not bool:raise LocalError('invalid-input','includeExcludedはbooleanです。')
            if not include and config['ranking']['excludeMeta']:
                from tag_metadata import state
                from localdb import check_wiki_schema
                with readonly(config['wikiDatabase'],config['timeoutSeconds']) as (wiki,wm):
                    if check_wiki_schema(wiki)!=2 or not state(wiki,'tags').get('complete'):raise LocalError('metadata-required','タグ属性の初回取得が未完了です。')
                    c.execute('ATTACH DATABASE ? AS wiki',[Path(config['wikiDatabase']).resolve().as_uri()+'?mode=ro'])
                    result=related(c,request.get('tag'),limit,offset,config,include,True,manifest)
                    manifests['wiki']=wm
            else:result=related(c,request.get('tag'),limit,offset,config,include,False,manifest)
            result['filterApproval']=config['ranking']['approval'];result['includeExcluded']=include
        else:raise LocalError('unsupported-operation','投稿DBで未対応の操作です。')
        result.update(status='ok',scope=SCOPE,source='local-post-snapshot',liveVerified=False,unsupported=['model-effect'])
    return bounded(envelope(config,manifests,request,result,['count','related']),config)
