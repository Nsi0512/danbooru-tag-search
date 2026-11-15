#!/usr/bin/env python3
"""Explicitly approved column-only snapshot build. Does not schedule updates."""
import argparse
import json
from pathlib import Path
import sqlite3
import sys
import time
import uuid
from localdb import LocalError,atomic_json,canonical,now,seal,update_lock,digest
from localdb import database
from parquet_columns import acquire_group,validate_plan,REVISION,arrow
from import_posts import import_selected
from post_index import SCOPE,initialize

def audit_ids(plan,work,target,reuse_sample=None):
    """Independently stream all source IDs; distribution rows may repeat posts."""
    pq=arrow();audit=work/'source-id-audit.sqlite';source_rows=0
    with database(audit,uri=True) as c:
        c.execute('CREATE TABLE IF NOT EXISTS ids(id INTEGER PRIMARY KEY)')
        c.execute('CREATE TABLE IF NOT EXISTS groups_done(name TEXT PRIMARY KEY,rows INTEGER NOT NULL)')
        for fi,f in enumerate(plan['files']):
            for gi,g in enumerate(f['groups']):
                key=f'{fi}:{gi}'
                saved=c.execute('SELECT rows FROM groups_done WHERE name=?',[key]).fetchone()
                if saved:
                    if saved[0]!=g['rows']:raise LocalError('audit-mismatch','照合用の保存行数が変わっています。')
                    source_rows+=saved[0];continue
                selected=work/f'file-{fi:02d}-group-{gi}'/(f['name']+f'.group-{gi}.selected.parquet')
                if fi==0 and gi==1 and reuse_sample:selected=Path(reuse_sample).resolve()
                p=pq.ParquetFile(selected,pre_buffer=False);n=0
                try:
                    for batch in p.iter_batches(batch_size=10000,columns=['id'],use_threads=False):
                        ids=batch.column(0).to_pylist();n+=len(ids)
                        with c:c.executemany('INSERT OR IGNORE INTO ids VALUES (?)',[(i,) for i in ids])
                finally:p.close()
                if n!=g['rows']:raise LocalError('audit-mismatch','配布行数と列選択ファイルの行数が不一致です。')
                with c:c.execute('INSERT INTO groups_done VALUES (?,?)',[key,n])
                source_rows+=n
        unique=c.execute('SELECT count(*) FROM ids').fetchone()[0]
        c.execute('ATTACH DATABASE ? AS result',[target.as_uri()+'?mode=ro'])
        missing=c.execute('SELECT id FROM ids EXCEPT SELECT id FROM result.posts LIMIT 1').fetchone()
        extra=c.execute('SELECT id FROM result.posts EXCEPT SELECT id FROM ids LIMIT 1').fetchone()
        if missing or extra:raise LocalError('id-coverage-mismatch','取得元と投稿DBのID集合が一致しません。')
    return {'sourceRows':source_rows,'uniquePosts':unique,'duplicateSourceRows':source_rows-unique,'idSetsEqual':True}

def classify_acquired(selected,revision,file_name,group,rows):
    """既存の列選択ファイルを「検証済み」「未検証」「食い違い」に分ける。

    検証済みは再取得しない（キャッシュ）。未検証は receipt がない・読めない・
    内容hashが合わない残骸で、作り直してよい。食い違いは receipt は読めるが
    現在の取得計画と別のものを指しており、自動で消してはいけない。
    """
    selected=Path(selected)
    if not selected.is_file():return 'absent'
    try:receipt=json.loads(Path(str(selected)+'.receipt.json').read_text(encoding='utf-8'))
    except (OSError,ValueError):return 'unverified'
    if not isinstance(receipt,dict):return 'unverified'
    if receipt.get('revision')!=revision or receipt.get('file')!=file_name or receipt.get('group')!=group or receipt.get('rows')!=rows:
        return 'conflict'
    if receipt.get('selectedSha256')!=digest(selected):return 'unverified'
    return 'verified'

def database_identity(path):
    """対象DBのファイル同一性（OSのデバイス番号とiノード番号）。無ければ None。"""
    try:s=Path(path).stat()
    except OSError:return None
    return {'device':int(getattr(s,'st_dev',0)),'inode':int(getattr(s,'st_ino',0))}

def build_marker(target):
    """DBへ刻んだ構築印（読み取り専用で読む）。無ければ None。"""
    try:
        c=sqlite3.connect(Path(target).as_uri()+'?mode=ro',uri=True,timeout=5)
        try:
            c.execute('PRAGMA query_only=ON')
            row=c.execute("SELECT state_json FROM post_state WHERE name='build-target'").fetchone()
        finally:c.close()
        value=json.loads(row[0]) if row else None
    except (sqlite3.Error,TypeError,ValueError):return None
    return value if isinstance(value,dict) else None

def target_is_recorded(recorded,target):
    """--db のDBが build-state の対象と同一かを、書き換えずに判定する。

    DBへ刻んだ構築印を主たる根拠にし、両側でデバイス番号とiノード番号が取れて
    いる場合は一致も要求する（同じパスで別ファイルへ差し替えられた場合を弾く）。
    """
    marker=build_marker(target)
    if marker is None or marker.get('buildId')!=recorded.get('buildId'):return False
    current=database_identity(target)
    if current and current['device'] and current['inode']:
        if recorded.get('device') and recorded.get('inode'):
            if (recorded['device'],recorded['inode'])!=(current['device'],current['inode']):return False
    return True

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    for name in ['plan','work-dir','db','result','budget-root']:p.add_argument('--'+name,required=True)
    p.add_argument('--budget-bytes',type=int,default=40000000000)
    p.add_argument('--acquisition-approved',action='store_true');p.add_argument('--construction-approved',action='store_true')
    p.add_argument('--reuse-sample')
    args=p.parse_args(argv)
    try:
        if not args.acquisition_approved or not args.construction_approved:raise LocalError('approval-required','取得と全体構築の本人確認が必要です。')
        plan=json.loads(Path(args.plan).read_text(encoding='utf-8'));validate_plan(plan)
        work=Path(args.work_dir).resolve();work.mkdir(parents=True,exist_ok=True)
        target=Path(args.db).resolve();budget_root=Path(args.budget_root).resolve()
        if not target.is_relative_to(budget_root) or not work.is_relative_to(budget_root):raise LocalError('budget-scope','予算対象外の保存先です。')
        def check_budget(_value=None):
            used=sum(f.stat().st_size for f in budget_root.rglob('*') if f.is_file())
            if used>args.budget_bytes-2000000000:raise LocalError('disk-budget','作業領域の上限に近づいたため停止しました。')
            return used
        statefile=work/'build-state.json'
        if target.exists() and not statefile.exists():raise LocalError('target-exists','全体構築は新しい候補DBへ行います。既存DBを上書きしません。')
        state=json.loads(statefile.read_text()) if statefile.exists() else {'revision':REVISION,'groups':[],'startedAt':now(),'columnBytesDownloaded':0,
            'target':{'path':str(target),'buildId':uuid.uuid4().hex,'device':None,'inode':None}}
        if state['revision']!=REVISION:raise LocalError('version-mismatch','構築中の取得元が異なります。')
        if state.get('publishedTo'):raise LocalError('already-published','この構築結果は正本へ公開済みです。再構築には別の作業先を使ってください。')
        # 対象DBの同一性は、索引の削除や取込より前に照合する（別のDBを壊さないため）。
        recorded=state.get('target')
        if not isinstance(recorded,dict) or not isinstance(recorded.get('path'),str):
            raise LocalError('target-unrecorded','この作業先の build-state.json に対象DBの記録がありません。--db を変えたまま再開すると別のDBを書き換えるため停止しました。--db を元のパスへ戻すか、別の --work-dir を指定してください。')
        if recorded['path']!=str(target):
            raise LocalError('target-mismatch','この作業先は別の投稿DB向けです（記録: '+recorded['path']+' / 指定: '+str(target)+'）。DBに触れる前に停止しました。--db を記録側へ戻すか、別の --work-dir を指定してください。')
        if target.exists() and not target_is_recorded(recorded,target):
            raise LocalError('target-mismatch','--db の投稿DBが、この作業先が構築中のDBと同一だと確認できません。DBに触れる前に停止しました。空のDBが残っている場合は削除するか、別の --work-dir を指定してください。')
        with update_lock(str(target)+'.sync'):
            atomic_json(statefile,state)
            if len(state['groups'])<sum(len(f['groups']) for f in plan['files']):
                with update_lock(target),database(target) as c:
                    initialize(c)
                    # 構築印を先に刻む。以後このDBは「この作業先が作ったもの」と判定できる。
                    c.execute('INSERT OR REPLACE INTO post_state VALUES (?,?)',['build-target',canonical({'buildId':state['target']['buildId'],'path':str(target)})])
                    c.execute('DROP INDEX IF EXISTS tag_posts')
                state['target'].update(database_identity(target) or {})
                state['deferredSearchIndex']=True;atomic_json(statefile,state)
            for fi,f in enumerate(plan['files']):
                for gi,g in enumerate(f['groups']):
                    key=f'{fi}:{gi}'
                    if key in state['groups']:continue
                    check_budget()
                    folder=work/f'file-{fi:02d}-group-{gi}'
                    selected=folder/(f['name']+f'.group-{gi}.selected.parquet')
                    if fi==0 and gi==1 and args.reuse_sample:
                        selected=Path(args.reuse_sample).resolve()
                    verdict=classify_acquired(selected,REVISION,f['name'],gi,g['rows'])
                    if verdict=='conflict':
                        raise LocalError('receipt-mismatch','既存の列選択ファイルが取得計画と食い違います（'+str(folder)+'）。receipt は読めますが別の取得単位を指しているため、自動では消しません。中身を確認し、このフォルダを退避するか別の --work-dir を指定してください。')
                    if verdict!='verified':
                        if verdict=='unverified':print('未検証の残骸を作り直します: '+str(folder),file=sys.stderr,flush=True)
                        selected,receipt=acquire_group(plan,fi,gi,folder,discard_incomplete=True)
                        state['columnBytesDownloaded']+=receipt['transferredBytes'];atomic_json(statefile,state)
                    result=import_selected(selected,target,progress_callback=check_budget,publish=False)
                    if result['sourceRows']!=g['rows']:raise LocalError('row-count-mismatch','行グループの取込件数が一致しません。')
                    state['groups'].append(key);state['lastResult']=result;atomic_json(statefile,state)
                    print(canonical({'group':key,'completedGroups':len(state['groups']),'posts':result['posts'],'databaseBytes':result['databaseBytes'],'importSeconds':result['seconds']}),flush=True)
            expected=sum(f['rows'] for f in plan['files'])
            audit=audit_ids(plan,work,target,args.reuse_sample)
            if audit['sourceRows']!=expected:raise LocalError('row-count-mismatch','全取得行数が配布行数と一致しません。')
            with update_lock(target):
                with database(target) as c:
                    started_index=time.perf_counter()
                    c.execute('CREATE INDEX IF NOT EXISTS tag_posts ON post_tags(tag_id,post_id)');c.commit()
                    state['finalIndexSeconds']=round(time.perf_counter()-started_index,4)
                    count=c.execute('SELECT count(*) FROM posts').fetchone()[0]
                    if count!=audit['uniquePosts']:raise LocalError('row-count-mismatch','一意投稿数が独立したID集合の照合と一致しません。')
                    eligible=c.execute('SELECT count(*) FROM posts WHERE is_deleted=0 AND is_pending=0 AND is_banned=0').fetchone()[0]
                    if c.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise LocalError('integrity-failed','投稿DBの整合性検査に失敗しました。')
                    source={'revision':REVISION,'groups':len(state['groups']),'rows':count,'globalBoundary':None,**audit}
                    c.execute('INSERT OR REPLACE INTO post_state VALUES (?,?)',['snapshot',canonical(source)]);c.commit()
                manifest=seal(target,'danbooru-posts',parts={'posts':{'status':'ready','coverage':'complete-published-snapshot','complete':True,'globalComplete':False,'globalBoundary':None,'rows':count,'eligibleRows':eligible,'scope':SCOPE,**audit}},source={'kind':'selected-parquet','revision':REVISION,'originalBytes':plan['originalBytes'],'columnBytes':plan['estimatedColumnBytes']})
            state.update(ok=True,finishedAt=now(),dataVersion=manifest['dataVersion'],databaseBytes=target.stat().st_size,globalBoundary=None,workspaceBytes=check_budget(),**audit)
            atomic_json(statefile,state);atomic_json(args.result,state)
        return 0
    except (LocalError,OSError,ValueError,sqlite3.Error) as e:
        r={'ok':False,'code':getattr(e,'code','build-failed'),'message':str(e),'at':now()};atomic_json(args.result,r);print(canonical(r),file=sys.stderr);return 1

if __name__=='__main__':sys.exit(main())
