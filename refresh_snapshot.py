#!/usr/bin/env python3
"""Acquire approved six columns from the pinned newer snapshot and build a candidate."""
import ctypes,hashlib,io,json,os,sqlite3,struct,time,sys
from datetime import datetime,timezone
from pathlib import Path
from localdb import LocalError,atomic_json,canonical,digest,now,update_lock,database,seal
from parquet_columns import RangeReader,COLUMNS,arrow
from post_index import initialize,SCOPE
from import_posts import import_selected
from build_posts import audit_ids
from refresh_budget import ROOT,ensure_space
REV='ebb02a630201c7b51487e45fb90b3fcf4cbedc20'
URL=f'https://huggingface.co/datasets/nyanko-devs/danbooru2026/resolve/{REV}/metadata/posts-snapshot.parquet'
NAME='posts-snapshot.parquet'

def sparse_file(path):
    f=path.open('w+b')
    if os.name=='nt':
        import msvcrt
        from ctypes import wintypes
        api=ctypes.WinDLL('kernel32',use_last_error=True).DeviceIoControl
        api.argtypes=[wintypes.HANDLE,wintypes.DWORD,wintypes.LPVOID,wintypes.DWORD,wintypes.LPVOID,wintypes.DWORD,ctypes.POINTER(wintypes.DWORD),wintypes.LPVOID]
        api.restype=wintypes.BOOL;returned=wintypes.DWORD()
        if not api(msvcrt.get_osfhandle(f.fileno()),0x900C4,None,0,None,0,ctypes.byref(returned),None):
            f.close();raise LocalError('sparse-unavailable','Cannot create bounded sparse staging file')
    return f

def acquire(plan,gi,work,state,statefile):
    import pyarrow as pa
    pq=arrow();g=plan['groups'][gi];folder=work/f'file-00-group-{gi}';folder.mkdir(parents=True,exist_ok=True)
    selected=folder/(NAME+f'.group-{gi}.selected.parquet');receipt=Path(str(selected)+'.receipt.json')
    if selected.exists() and receipt.exists():
        r=json.loads(receipt.read_text())
        if r['revision']!=REV or r['rows']!=g['rows'] or r['selectedSha256']!=digest(selected):raise LocalError('receipt-mismatch','Selected-column cache differs')
        return selected
    sparse=folder/'selected-ranges.sparse';cp=folder/'ranges.json'
    progress=json.loads(cp.read_text()) if cp.exists() else {'chunks':[],'revision':REV,'group':gi}
    if progress['revision']!=REV or progress['group']!=gi:raise LocalError('checkpoint-conflict','Range source changed')
    if not sparse.exists():
        if progress['chunks']:raise LocalError('checkpoint-conflict','Range cache is missing')
        ensure_space(plan['originalBytes']+g['bytes']*2)
        with sparse_file(sparse) as output:
            output.write(b'PAR1');output.seek(plan['footerStart']);output.write(bytes.fromhex(plan['footerHex'])+bytes.fromhex(plan['tailHex']))
    reader=RangeReader(URL,plan['originalBytes'])
    with sparse.open('r+b') as output:
        for ci,chunk in enumerate(g['chunks']):
            if chunk['column'] not in COLUMNS:raise LocalError('unexpected-column','Unapproved column')
            for offset in range(0,chunk['bytes'],8*1024*1024):
                key=f'{ci}:{offset}';length=min(8*1024*1024,chunk['bytes']-offset)
                cached=next((x for x in progress['chunks'] if x['key']==key),None)
                if cached:
                    output.seek(chunk['start']+offset)
                    if hashlib.sha256(output.read(length)).hexdigest()!=cached['sha256']:raise LocalError('cache-mismatch','Range cache checksum mismatch')
                    continue
                for attempt in range(4):
                    if state['transferReserved']+length>1350000000:raise LocalError('transfer-budget','Snapshot transfer reservation exceeded 1.35GB')
                    api_state=ROOT/'api-work/run.json'
                    api_bytes=json.loads(api_state.read_text()).get('bytes',0) if api_state.exists() else 0
                    if api_bytes+state['transferReserved']+length+10000000>5400000000:raise LocalError('transfer-budget','Combined transfer budget reached')
                    state['transferReserved']+=length;state['rangeRequests']+=1;atomic_json(statefile,state)
                    try:raw=reader.read(chunk['start']+offset,length);break
                    except (OSError,TimeoutError):
                        if attempt==3:raise
                        time.sleep(min(15,2**attempt))
                output.seek(chunk['start']+offset);output.write(raw);output.flush();os.fsync(output.fileno())
                progress['chunks'].append({'key':key,'sha256':hashlib.sha256(raw).hexdigest()});atomic_json(cp,progress)
    partial=folder/'converted.partial.parquet'
    p=pq.ParquetFile(sparse,pre_buffer=False);writer=None;count=0
    try:
        for batch in p.iter_batches(batch_size=10000,row_groups=[gi],columns=list(COLUMNS),use_threads=False):
            values=[]
            for name in COLUMNS:
                a=batch.column(batch.schema.get_field_index(name))
                if name=='updated_at':
                    unit=a.type.unit
                    scale={'s':1,'ms':1000,'us':1000000,'ns':1000000000}.get(unit)
                    if not scale:raise LocalError('timestamp-unit','Unknown timestamp unit')
                    raw_times=a.cast(pa.int64()).to_pylist()
                    if any(v is None for v in raw_times):raise LocalError('invalid-post','Null post timestamp')
                    a=pa.array([datetime.fromtimestamp(v/scale,timezone.utc).isoformat(timespec='microseconds').replace('+00:00','Z') for v in raw_times])
                values.append(a)
            converted=pa.record_batch(values,names=list(COLUMNS))
            if writer is None:writer=pq.ParquetWriter(partial,converted.schema,compression='zstd')
            writer.write_batch(converted);count+=len(converted)
    finally:
        if writer:writer.close()
        p.close()
    if count!=g['rows']:raise LocalError('row-count-mismatch','Selected row-group count mismatch')
    os.replace(partial,selected)
    atomic_json(receipt,{'revision':REV,'group':gi,'rows':count,'selectedSha256':digest(selected),'columns':list(COLUMNS),'unselectedColumnDataDownloaded':False,'footerStatisticsRetained':False})
    # Known temporary byte assembly, never a source/backup database.
    if sparse.parent!=folder or not folder.is_relative_to(work):raise LocalError('path-mismatch','Unsafe staging cleanup path')
    sparse.unlink();return selected

def main():
    plan=json.loads((ROOT/'nyanko-plan.json').read_text());summary=json.loads((ROOT/'nyanko-inspection.json').read_text())
    if plan['url']!=URL or plan['revision']!=REV or plan['originalBytes']!=4088245636:raise LocalError('source-mismatch','Unapproved source')
    if hashlib.sha256(bytes.fromhex(plan['footerHex'])).hexdigest()!=plan['footerSha256']:raise LocalError('plan-mismatch','Footer changed')
    work=ROOT/'snapshot-work';work.mkdir(exist_ok=True);target=ROOT/'data/candidate-posts.db';statefile=work/'build-state.json'
    if target.exists() and not statefile.exists():raise LocalError('target-exists','Unknown existing candidate')
    state=json.loads(statefile.read_text()) if statefile.exists() else {'revision':REV,'groups':[],'transferReserved':0,'rangeRequests':0,'startedAt':now()}
    if state['revision']!=REV:raise LocalError('version-mismatch','Snapshot checkpoint revision differs')
    with update_lock(str(target)+'.sync'):
        atomic_json(statefile,state)
        if len(state['groups'])<len(plan['groups']):
            with update_lock(target),database(target) as c:initialize(c);c.execute('DROP INDEX IF EXISTS tag_posts')
        for gi,g in enumerate(plan['groups']):
            if gi in state['groups']:continue
            ensure_space();selected=acquire(plan,gi,work,state,statefile)
            result=import_selected(selected,target,source_revision=REV,publish=False,summarize=False,missing_state_database=work/'source-gaps.sqlite',progress_callback=lambda _:ensure_space())
            if result['sourceRows']!=g['rows']:raise LocalError('row-count-mismatch','Import row count differs')
            state['groups'].append(gi);state['lastResult']=result;atomic_json(statefile,state)
            print(canonical({'phase':'snapshot','groups':len(state['groups']),'totalGroups':len(plan['groups']),'sourceRows':sum(plan['groups'][i]['rows'] for i in state['groups']),'databaseBytes':target.stat().st_size,'groupSeconds':result['seconds']}),flush=True)
        expected={'files':[{'name':NAME,'rows':plan['rows'],'groups':plan['groups']}]}
        audit=audit_ids(expected,work,target,allowed_missing_ids_db=work/'source-gaps.sqlite')
        with update_lock(target):
            ensure_space(int(target.stat().st_size*.5))
            with database(target) as c:
                start=time.perf_counter();c.execute('CREATE INDEX IF NOT EXISTS tag_posts ON post_tags(tag_id,post_id)');c.commit();state['indexSeconds']=time.perf_counter()-start
                if c.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise LocalError('integrity-failed','Candidate SQLite check failed')
                count=c.execute('SELECT count(*) FROM posts').fetchone()[0]
                if count+audit['unresolvedSourceIds']!=audit['uniquePosts'] or audit['sourceRows']!=plan['rows']:raise LocalError('row-count-mismatch','Independent source ID audit failed')
                eligible=c.execute('SELECT count(*) FROM posts WHERE is_deleted=0 AND is_pending=0 AND is_banned=0').fetchone()[0]
                profile=c.execute('SELECT min(id),max(id),datetime(min(julianday(updated_at))),datetime(max(julianday(updated_at))),sum(julianday(updated_at) IS NULL) FROM posts').fetchone()
                c.execute('INSERT OR REPLACE INTO post_state VALUES (?,?)',['snapshot',canonical({'revision':REV,**audit,'profile':list(profile),'globalBoundary':None})]);c.commit()
            manifest=seal(target,'danbooru-posts',parts={'posts':{'status':'partial' if audit['quarantinedSourceIds'] else 'ready','coverage':'snapshot-with-explicit-state-quarantine','complete':audit['quarantinedSourceIds']==0,'globalComplete':False,'globalBoundary':None,'rows':count,'eligibleRows':eligible,'scope':SCOPE,**audit}},source={'kind':'selected-parquet','repository':plan['repository'],'revision':REV,'snapshotProfile':summary,'selectedColumns':list(COLUMNS),'structuralMetadataExceptionApproved':True,'footerStatisticsRetained':False})
        state.update(ok=True,finishedAt=now(),dataVersion=manifest['dataVersion'],databaseBytes=target.stat().st_size,workspaceBytes=ensure_space(),**audit)
        atomic_json(statefile,state);atomic_json(ROOT/'evidence/snapshot-result.json',state)
    return 0

if __name__=='__main__':
    try:sys.exit(main())
    except Exception as e:
        atomic_json(ROOT/'evidence/snapshot-result.json',{'ok':False,'code':getattr(e,'code','build-failed'),'message':str(e),'at':now()});raise
