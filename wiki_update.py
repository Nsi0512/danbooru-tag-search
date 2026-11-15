"""Modern ID-cursor wiki updates behind the existing builder command."""
from datetime import datetime, timedelta
import json
from pathlib import Path
import sqlite3
import uuid
from localdb import LocalError, atomic_json, now, read_manifest, update_lock
from localdb import database
from tag_metadata import state, migrate

def run_wiki_update(args, client, reporter, now_fn):
    # Imported at call time to avoid the HttpClient/build_wiki_db import cycle.
    from sync_metadata import collect, apply_records
    if args.since_param!='search[updated_at]':
        raise LocalError('unsupported-option','共通更新の期間フィルタはsearch[updated_at]に固定されています。')
    target=Path(args.out).resolve()
    if not target.is_file():
        if args.mode!='full':raise LocalError('database-missing','差分更新には既存DBが必要です。')
        target.parent.mkdir(parents=True,exist_ok=True)
        with database(target) as c:
            c.execute('CREATE TABLE wiki_data(tag_name TEXT PRIMARY KEY,category INTEGER,description TEXT)')
    work=Path(args.work_dir).resolve()/'shared-wiki'
    work.mkdir(parents=True,exist_ok=True)
    active=work/'active.json'
    with update_lock(str(target)+'.sync'):
        run=json.loads(active.read_text(encoding='utf-8')) if active.exists() else None
        if run and not run.get('complete') and (run['target']!=str(target) or run['mode']!=args.mode):
            raise LocalError('checkpoint-conflict','未完了の取得記録があります。同じ条件で再開してください。')
        if not run or run.get('complete'):
            with database(target.as_uri()+'?mode=ro',uri=True) as c:
                old=state(c,'wiki');tag_state=state(c,'tags')
            if args.mode=='incremental' and not old.get('complete'):
                raise LocalError('initial-full-required','IDと更新境界を持つ初回Wiki fullが必要です。旧watermarkから境界を推測しません。')
            stamp=now_fn().isoformat().replace('+00:00','Z')
            run={'id':uuid.uuid4().hex,'target':str(target),'mode':args.mode,'until':stamp,'complete':False,'applied':[],
                 'needTags':not tag_state.get('complete'),'since':(datetime.fromisoformat(old['lastSuccessUntil'].replace('Z','+00:00'))-timedelta(hours=1)).isoformat() if old.get('lastSuccessUntil') else None}
            atomic_json(active,run)
        run_dir=work/run['id']
        for kind in (['tags'] if run['needTags'] else [])+['wiki']:
            if kind in run['applied']:continue
            mode='full' if kind=='tags' else args.mode
            source,info=collect(client,kind,run_dir,mode,run['until'],run['since'] if mode=='incremental' else None,
                resume=(run_dir/(kind+'.json')).exists(),max_pages=args.max_pages,page_limit=args.page_limit,
                max_records=args.max_changes if mode=='incremental' else None,
                progress=lambda v:reporter.progress(f"[{v['kind']}] {v['rows']} rows / {v['pages']} pages"))
            apply_records(target,kind,source,info,empty_body=args.empty_body,source_origin=client.base_url)
            run['applied'].append(kind);atomic_json(active,run)
        with database(target.as_uri()+'?mode=ro',uri=True) as c:
            rows=c.execute('SELECT count(*) FROM wiki_data').fetchone()[0]
            cats={str(r[0]):r[1] for r in c.execute('SELECT category,count(*) FROM wiki_data GROUP BY category')}
            schema=c.execute('PRAGMA user_version').fetchone()[0]
        watermark=Path(args.watermark) if args.watermark else Path(str(target)+'.watermark.json')
        manifest=read_manifest(target)
        atomic_json(watermark,{'version':1,'mode':args.mode,'database':target.name,'rows':rows,'categories':cats,
            'schemaVersion':schema,'completed_at':run['until'],'finished_at':now(),'boundaryMeaning':'scan-start-upper-bound',
            'dataVersion':manifest['dataVersion']})
        run['complete']=True;run['finishedAt']=now();atomic_json(active,run)
        atomic_json(Path(args.work_dir)/'result.json',{'ok':True,**run,'rows':rows,'dataVersion':manifest['dataVersion']})
        reporter.info(f'更新完了: {rows}件。版: {manifest["dataVersion"]}')
    return 0
