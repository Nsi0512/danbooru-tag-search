#!/usr/bin/env python3
"""Resumable tag metadata import. Weekly invocation belongs to the operator, not search callers."""
from __future__ import annotations
import argparse
from datetime import datetime,timezone,timedelta
import json
from pathlib import Path
import sqlite3
import sys
import uuid

from localdb import LocalError, atomic_json, canonical, load_config, now, seal, update_lock, check_wiki_schema
from localdb import database, snapshot_database, publish_candidate
from tag_metadata import migrate, upsert, upsert_wiki, checked_record, write_state, all_states, state, TABLES, extract_links
from build_wiki_db import HttpClient, DEFAULT_API_BASE, FetchError

ENDPOINTS={
 'tags':('/tags.json','id,name,category,is_deprecated,post_count,updated_at'),
 'aliases':('/tag_aliases.json','id,antecedent_name,consequent_name,status,updated_at'),
 'implications':('/tag_implications.json','id,antecedent_name,consequent_name,status,updated_at'),
 'wiki':('/wiki_pages.json','id,title,body,is_deleted,updated_at'),
}

def collect(client,kind,work,mode,until,since=None,resume=False,progress=None,max_pages=20000,max_records=None,page_limit=1000):
    """An ID-cursor scan saved transactionally per page; failures never certify completeness."""
    work=Path(work);work.mkdir(parents=True,exist_ok=True)
    db=work/(kind+'.sqlite');meta=work/(kind+'.json')
    criteria={'kind':kind,'mode':mode,'until':until,'since':since}
    if meta.exists():
        info=json.loads(meta.read_text(encoding='utf-8'))
        if not resume or any(info[k]!=v for k,v in criteria.items()):
            raise LocalError('checkpoint-conflict','既存の取得記録を再利用するには同じ条件で--resumeを指定してください。')
    else:
        if db.exists():raise LocalError('checkpoint-conflict','進捗のない取得DBが存在します。')
        info={**criteria,'lastId':None,'pages':0,'rows':0,'complete':False}
        atomic_json(meta,info)
    with database(db) as c:
        c.execute('CREATE TABLE IF NOT EXISTS records(id INTEGER PRIMARY KEY,body TEXT NOT NULL)')
        c.execute('CREATE TABLE IF NOT EXISTS cursor_state(value TEXT NOT NULL)')
        saved=c.execute('SELECT value FROM cursor_state').fetchone()
        if saved:info=json.loads(saved[0])
        while not info['complete']:
            if info['pages']>=max_pages:raise LocalError('page-limit','取得ページ上限。完了にはしていません。')
            # Wiki's numbered first page is updated_at ordered, regardless of
            # search[order]=id_desc. Sequential pagination explicitly orders IDs.
            first_page='b2147483647' if kind=='wiki' else '1'
            params={'limit':page_limit,'page':'b'+str(info['lastId']) if info['lastId'] else first_page,'only':ENDPOINTS[kind][1]}
            if mode=='incremental':params['search[updated_at]']=f'{since}..{until}'
            rows=client.get_json(ENDPOINTS[kind][0],params)
            if not isinstance(rows,list):raise LocalError('invalid-api-response','APIの配列が不正です。')
            previous=info['lastId'] or 9223372036854775807
            for row in rows:
                checked_record(kind,row,until)
                if row['id']>=previous:raise LocalError('paging-mismatch','APIのIDページングが単調減少ではありません。')
                previous=row['id']
                if mode=='incremental':
                    stamp=datetime.fromisoformat(row['updated_at'].replace('Z','+00:00'))
                    if not datetime.fromisoformat(since.replace('Z','+00:00'))<=stamp<=datetime.fromisoformat(until.replace('Z','+00:00')):
                        raise LocalError('range-mismatch','APIの更新日時フィルタが適用されていません。')
            with c:
                c.executemany('INSERT OR REPLACE INTO records VALUES (?,?)',[(r['id'],canonical(r)) for r in rows])
                info.update(lastId=previous if rows else info['lastId'],pages=info['pages']+1,rows=c.execute('SELECT count(*) FROM records').fetchone()[0],complete=not rows)
                c.execute('DELETE FROM cursor_state');c.execute('INSERT INTO cursor_state VALUES (?)',[canonical(info)])
            atomic_json(meta,info)
            if progress:progress(dict(info))
            if max_records is not None and info['rows']>max_records:
                raise LocalError('change-limit','変更件数の上限を超えました。完了にはしていません。')
    return db,info

def apply_records(target,kind,source,info,empty_body='keep',source_origin=DEFAULT_API_BASE):
    if not info['complete']:raise LocalError('incomplete-input','取得未完了のデータは公開できません。')
    if info['mode']=='full' and kind in ('tags','wiki') and info['rows']==0:raise LocalError('empty-full-dataset','全件取得が0件です。既存データを置き換えません。')
    target=Path(target).resolve()
    with update_lock(target):
        destination=target
        if info['mode']=='full':
            destination=target.with_name(target.name+'.candidate-'+uuid.uuid4().hex)
            snapshot_database(target,destination)
        with database(destination,timeout=10) as c,database(Path(source).resolve().as_uri()+'?mode=ro',uri=True) as src:
            c.execute('BEGIN IMMEDIATE')
            migrate(c)
            previous=state(c,kind)
            if info['mode']=='full':
                if kind=='wiki':
                    c.execute('DELETE FROM wiki_data');c.execute('DELETE FROM wiki_links');c.execute('DELETE FROM wiki_source')
                else:c.execute('DELETE FROM '+TABLES[kind])
            for record in src.execute('SELECT body FROM records ORDER BY id'):
                if kind=='wiki':upsert_wiki(c,json.loads(record[0]),empty_body)
                else:upsert(c,kind,json.loads(record[0]),info['until'])
            coverage={"status":"ready","origin":source_origin,"complete":info['mode']=='full' or previous.get('complete',False),
                "lastSuccessUntil":info['until'],"fetchedAt":now(),"rows":c.execute('SELECT count(*) FROM '+('wiki_data' if kind=='wiki' else TABLES[kind])).fetchone()[0],
                "coverage":"visible-api-records-not-atomic-snapshot","lastFullScan":info['until'] if info['mode']=='full' else previous.get('lastFullScan'),
                "officialCountsFullRefreshAt":info['until'] if kind=='tags' and info['mode']=='full' else previous.get('officialCountsFullRefreshAt')}
            write_state(c,kind,coverage)
            if kind=='wiki':write_state(c,'wiki_links',{**coverage,'rows':c.execute('SELECT count(*) FROM wiki_links').fetchone()[0]})
            c.commit();parts=all_states(c)
        if destination!=target:publish_candidate(destination,target)
        manifest=seal(target,'danbooru-wiki',parts=parts,source={'kind':'danbooru-api','origin':source_origin})
        refresh_watermark(target,manifest)
        return manifest

def refresh_watermark(target,manifest):
    target=Path(target)
    with database(target.as_uri()+'?mode=ro',uri=True) as c:
        rows=c.execute('SELECT count(*) FROM wiki_data').fetchone()[0]
        categories={str(r[0]):r[1] for r in c.execute('SELECT category,count(*) FROM wiki_data GROUP BY category')}
        wiki=state(c,'wiki')
    atomic_json(str(target)+'.watermark.json',{'version':1,'database':target.name,'rows':rows,'categories':categories,
        'schemaVersion':manifest['schemaVersion'],'dataVersion':manifest['dataVersion'],
        'completed_at':wiki.get('lastSuccessUntil'),'finished_at':now(),'boundaryMeaning':'wiki-scan-start-if-initialized'})

def import_wiki_links(target,source_jsonl):
    """Read existing builder records as data. No additional Wiki fetch or executable content."""
    count=0
    with update_lock(target):
        with database(target,timeout=10) as c:
            c.execute('BEGIN IMMEDIATE');migrate(c);c.execute('DELETE FROM wiki_links')
            with Path(source_jsonl).open(encoding='utf-8') as f:
                for line in f:
                    row=json.loads(line)
                    if not isinstance(row.get('title'),str) or not isinstance(row.get('body'),str):raise LocalError('invalid-wiki-record','Wiki原文のtitle/bodyがありません。')
                    if c.execute('SELECT 1 FROM wiki_data WHERE tag_name=?',[row['title']]).fetchone():
                        c.executemany('INSERT OR IGNORE INTO wiki_links VALUES (?,?)',[(row['title'],t) for t in extract_links(row['body'])]);count+=1
            write_state(c,'wiki_links',{'status':'ready','complete':False,'coverage':'existing-builder-records','rows':c.execute('SELECT count(*) FROM wiki_links').fetchone()[0],'fetchedAt':now(),'sourceTime':None})
            c.commit();parts=all_states(c)
        seal(target,'danbooru-wiki',parts=parts,source={'kind':'danbooru-api'})
    return count

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config');p.add_argument('--work-dir',required=True)
    p.add_argument('--mode',choices=['full','incremental'],default='incremental')
    p.add_argument('--datasets',nargs='+',choices=list(ENDPOINTS),default=['tags','aliases','implications'])
    p.add_argument('--resume',action='store_true');p.add_argument('--wiki-records')
    p.add_argument('--result',required=True);p.add_argument('--max-pages',type=int,default=20000)
    args=p.parse_args(argv)
    work=Path(args.work_dir).resolve();work.mkdir(parents=True,exist_ok=True)
    run_file=work/'run.json'
    try:
        config=load_config(args.config);target=Path(config['wikiDatabase'])
        if not target.is_file():raise LocalError('database-missing','既存Wiki DBが必要です。')
        with update_lock(str(target)+'.sync'):
            if run_file.exists():
                run=json.loads(run_file.read_text(encoding='utf-8'))
                if not args.resume or run['mode']!=args.mode or run['datasets']!=args.datasets or run['target']!=str(target):raise LocalError('checkpoint-conflict','新規更新は新しいwork-dir、途中再開は--resumeを使います。')
            else:
                run={'id':uuid.uuid4().hex,'mode':args.mode,'datasets':args.datasets,'target':str(target),'until':now(),'applied':[],'since':{}}
                with database(target.as_uri()+'?mode=ro',uri=True) as c:
                    for kind in args.datasets:
                        old=state(c,kind)
                        if args.mode=='incremental' and not old.get('complete'):raise LocalError('initial-full-required','未取得のデータセットには初回fullが必要です。')
                        last=old.get('lastSuccessUntil')
                        run['since'][kind]=(datetime.fromisoformat(last.replace('Z','+00:00'))-timedelta(hours=1)).isoformat() if last else None
                atomic_json(run_file,run)
            client=HttpClient(DEFAULT_API_BASE,'danbooru-tag-search/2.0',timeout=30,min_interval=.35,max_retries=3)
            for kind in args.datasets:
                if kind in run['applied']:continue
                source,info=collect(client,kind,work,args.mode,run['until'],run['since'][kind],resume=args.resume,progress=lambda v:print(canonical({'dataset':v['kind'],'pages':v['pages'],'rows':v['rows'],'complete':v['complete']}),flush=True),max_pages=args.max_pages)
                manifest=apply_records(target,kind,source,info)
                run['applied'].append(kind);atomic_json(run_file,run)
            if args.wiki_records and not run.get('wikiLinksApplied'):
                import_wiki_links(target,args.wiki_records);run['wikiLinksApplied']=True;atomic_json(run_file,run)
            run['completedAt']=now();atomic_json(run_file,run)
            atomic_json(args.result,{'ok':True,**run,'requests':client.request_count})
        return 0
    except (LocalError,FetchError,sqlite3.Error,OSError,ValueError) as e:
        atomic_json(args.result,{'ok':False,'code':getattr(e,'code','update-failed'),'message':str(e),'workDir':str(work),'at':now()})
        print(canonical({'status':'error','code':getattr(e,'code','update-failed'),'message':str(e)}),file=sys.stderr)
        return 1

if __name__=='__main__':sys.exit(main())
