"""Directly cover new numeric IDs before narrowing event scans to older posts."""
import json,sqlite3,sys
from datetime import timedelta
from pathlib import Path
from localdb import atomic_json,now,canonical,database,update_lock,LocalError
from refresh_budget import ROOT,ensure_space
from refresh_history import WORK,LEDGER,RUNFILE,LIMITS,RefreshClient,load_run,enqueue,stamp,checked_ids

def queue_range(c,start,end,batch_size=10000):
    if type(start) is not int or type(end) is not int or start<1 or end<start:raise ValueError('Invalid direct ID range')
    for key,value in [('directNewIdRangeStartRound0',start),('directNewIdRangeEndRound0',end)]:
        old=c.execute('SELECT value FROM metrics WHERE key=?',[key]).fetchone()
        if old and old[0]!=value:raise LocalError('checkpoint-conflict','Direct ID range changed')
    with c:
        c.executemany('INSERT OR IGNORE INTO metrics VALUES (?,?)',[('directNewIdRangeStartRound0',start),('directNewIdRangeEndRound0',end)])
    saved=c.execute("SELECT value FROM metrics WHERE key='directNewIdRangeProgressRound0'").fetchone()
    cursor=saved[0]+1 if saved else start
    while cursor<=end:
        stop=min(end+1,cursor+batch_size)
        with c:
            c.executemany('INSERT OR IGNORE INTO ids(id,required_round) VALUES (?,0)',((i,) for i in range(cursor,stop)))
            c.execute('INSERT OR REPLACE INTO metrics VALUES (?,?)',('directNewIdRangeProgressRound0',stop-1))
        cursor=stop
    count=c.execute('SELECT count(*) FROM ids WHERE id BETWEEN ? AND ?',(start,end)).fetchone()[0]
    if count!=end-start+1:raise LocalError('id-coverage-mismatch','Direct range has missing target IDs')
    return count

def main():
    plan_file=ROOT/'evidence/direct-new-id-plan.json';result_file=ROOT/'evidence/direct-new-id-result.json'
    if result_file.exists():raise RuntimeError('Direct coverage result exists; inspect before retrying')
    with update_lock(WORK/'client'):
        run=load_run();client=RefreshClient(run,LIMITS,lambda:atomic_json(RUNFILE,run))
        with database(LEDGER) as c:
            state=c.execute('SELECT start,stop,collect_complete,apply_complete FROM rounds WHERE round=0').fetchone()
            if not state or state[2] or state[3] or c.execute('SELECT 1 FROM rounds WHERE round>0').fetchone():raise RuntimeError('Direct coverage requires unfinished initial collection')
            if plan_file.exists():plan=json.loads(plan_file.read_text())
            else:
                baseline=json.loads((ROOT/'baseline.json').read_text())
                cutoff=baseline['oldManifest']['source']['snapshotProfile']['maxPostId']
                head=client.get('/posts.json',{'tags':'status:any','limit':1,'only':'id,updated_at'})
                if len(head)!=1 or set(head[0])!={'id','updated_at'} or type(head[0]['id']) is not int or head[0]['id']<=cutoff:raise RuntimeError('Invalid visible post head')
                stamp(head[0]['updated_at'])
                end=max(head[0]['id'],c.execute('SELECT max(id) FROM ids').fetchone()[0] or 0)
                plan={'start':cutoff+1,'end':end,'eventPostIdUpperBound':cutoff,'visibleHeadId':head[0]['id'],'observedAt':now(),
                      'reason':'Every potential new ID is explicitly refetched; state-event scans can exclude this directly covered range',
                      'unavailableMeaning':'A requested ID without a visible response may be unused or inaccessible; it is not inferred deleted'}
                atomic_json(plan_file,plan)
            hi=state[1];lo=(stamp(hi)-timedelta(days=1)).isoformat().replace('+00:00','Z')
            base={'search[event_at]':lo+'..'+hi,'page':1,'only':'post_id,event_at,model_type,model_id'}
            unfiltered=client.get('/post_events.json',{**base,'limit':20})
            checked_ids(unfiltered,lo,hi,'events')
            filtered=client.get('/post_events.json',{**base,'limit':1000,'search[post_id]':f"1..{plan['eventPostIdUpperBound']}"})
            old_ids,_=checked_ids(filtered,lo,hi,'events')
            if not filtered or any(i>plan['eventPostIdUpperBound'] for i in old_ids) or not any(r['post_id']>plan['eventPostIdUpperBound'] for r in unfiltered):
                raise RuntimeError('Cannot demonstrate that the event ID filter narrows the request correctly')
            with c:enqueue(c,old_ids,0)
            outside=c.execute('SELECT count(*) FROM ids WHERE id<? OR id>?',(plan['start'],plan['end'])).fetchone()[0]
            if outside+plan['end']-plan['start']+1>LIMITS['posts']:raise RuntimeError('Direct coverage exceeds the post-read guard; reassess before continuing')
            covered=queue_range(c,plan['start'],plan['end'])
            unique=c.execute('SELECT count(*) FROM ids').fetchone()[0]
            if unique>LIMITS['posts']:raise RuntimeError('Direct coverage exceeds the post-read guard; reassess before continuing')
            with c:
                c.execute('INSERT OR REPLACE INTO metrics VALUES (?,?)',('eventPostIdUpperBoundRound0',plan['eventPostIdUpperBound']))
                c.execute('INSERT OR IGNORE INTO windows(key,round,kind,start,stop) VALUES (?,?,?,?,?)',('events-above-direct-range-round0',0,'events-above-direct-range',state[0],state[1]))
            run.update(uniqueIds=unique,directNewIdCoveragePlan=plan);atomic_json(RUNFILE,run)
            result={'ok':True,'at':now(),'directRangeTargetIds':covered,'uniqueRecheckIds':unique,'filterProbeRows':len(filtered),
                    'eventPostIdUpperBound':plan['eventPostIdUpperBound'],'plan':plan,'workspaceBytes':ensure_space()}
        atomic_json(result_file,result);print(canonical(result))
    return 0

if __name__=='__main__':sys.exit(main())
