#!/usr/bin/env python3
"""Import already-approved selected-column Parquet files. Never downloads anything."""
import argparse
import json
from pathlib import Path
import sqlite3
import sys
import time
from localdb import LocalError,canonical,digest,now,seal,update_lock,atomic_json
from localdb import database
from post_index import initialize,apply_batch,SCOPE,record
from parquet_columns import COLUMNS,arrow,REVISION

def collapse_snapshot_rows(rows):
    unique={}
    for row in rows:
        pid=row.get('id')
        if type(pid) is not int:raise LocalError('invalid-post','投稿IDが不正です。')
        if pid in unique:
            old,new=record(unique[pid]),record(row)
            if new[2]==old[2] and new[4]!=old[4]:raise LocalError('post-version-conflict','配布内の同一時刻の投稿内容が競合しています。')
            if new[2]<=old[2]:continue
        unique[pid]=row
    return list(unique.values())

def import_selected(source,target,*,source_revision=REVISION,progress_callback=None,publish=True):
    source=Path(source).resolve();target=Path(target).resolve()
    source_hash=digest(source)
    pq=arrow();parquet=pq.ParquetFile(source,pre_buffer=False)
    if set(parquet.schema.names)!=set(COLUMNS):raise LocalError('unexpected-column','投稿入力は許可された6列だけでなければなりません。')
    target.parent.mkdir(parents=True,exist_ok=True)
    started=time.perf_counter();changed=skipped=0
    with update_lock(target):
        with database(target,timeout=10) as c:
            initialize(c)
            c.execute('PRAGMA cache_size=-32768')
            saved=c.execute('SELECT state_json FROM post_state WHERE name=?',['input:'+source_hash]).fetchone()
            progress=json.loads(saved[0]) if saved else {'nextBatch':0,'rows':0,'complete':False}
            if not progress['complete']:
                for index,batch in enumerate(parquet.iter_batches(batch_size=1000,columns=list(COLUMNS),use_threads=False)):
                    if index<progress['nextBatch']:continue
                    rows=batch.to_pylist()
                    with c:
                        unique=collapse_snapshot_rows(rows)
                        result=apply_batch(c,unique);changed+=result['changed'];skipped+=result['skipped']+len(rows)-len(unique)
                        progress={'nextBatch':index+1,'rows':progress['rows']+len(rows),'complete':False,'sourceRevision':source_revision,'sourceSha256':source_hash}
                        c.execute('INSERT OR REPLACE INTO post_state VALUES (?,?)',['input:'+source_hash,canonical(progress)])
                    if progress_callback and index%100==0:progress_callback({'sourceRows':progress['rows'],'batch':index+1})
                progress.update(complete=True,finishedAt=now())
                with c:c.execute('INSERT OR REPLACE INTO post_state VALUES (?,?)',['input:'+source_hash,canonical(progress)])
            posts=c.execute('SELECT count(*) FROM posts').fetchone()[0]
            links=c.execute('SELECT count(*) FROM post_tags').fetchone()[0]
            eligible=c.execute('SELECT count(*) FROM posts WHERE is_deleted=0 AND is_pending=0 AND is_banned=0').fetchone()[0]
            inputs=[json.loads(r[0]) for r in c.execute("SELECT state_json FROM post_state WHERE name LIKE 'input:%'")]
        manifest=seal(target,'danbooru-posts',parts={'posts':{'status':'ready','coverage':'selected-subset','complete':False,'rows':posts,'eligibleRows':eligible,'scope':SCOPE,'globalBoundary':None}},source={'kind':'selected-parquet','revision':source_revision,'inputs':inputs}) if publish else None
    parquet.close()
    return {'ok':True,'sourceSha256':source_hash,'sourceRows':progress['rows'],'posts':posts,'eligiblePosts':eligible,'postTagLinks':links,'changed':changed,'skipped':skipped,
        'databaseBytes':target.stat().st_size,'seconds':round(time.perf_counter()-started,4),'dataVersion':manifest['dataVersion'] if manifest else None,'globalBoundary':None,'coverage':'selected-subset'}

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--source',required=True);p.add_argument('--db',required=True);p.add_argument('--result',required=True)
    args=p.parse_args(argv)
    try:
        result=import_selected(args.source,args.db);atomic_json(args.result,result);print(canonical(result));return 0
    except (LocalError,OSError,ValueError,sqlite3.Error) as e:
        result={'ok':False,'code':getattr(e,'code','import-failed'),'message':str(e)};atomic_json(args.result,result);print(canonical(result));return 1

if __name__=='__main__':sys.exit(main())
