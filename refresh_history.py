#!/usr/bin/env python3
"""Bounded, resumable change-ID collection and exact six-column refetch.

This proves completion of visible API scans, not an atomic global Danbooru snapshot.
"""
import argparse,gzip,io,json,os,sqlite3,sys,time,urllib.error,urllib.parse,urllib.request,uuid
from datetime import datetime,timedelta,timezone
from pathlib import Path
from localdb import LocalError,atomic_json,canonical,database,now,update_lock,read_manifest,seal
from recheck_posts import Client,BudgetStop,stamp,FIELDS,ORIGIN,RETRY_AFTER_LIMIT,parse_retry_after
from post_index import apply_batch,validate
from refresh_budget import ROOT,ensure_space
WORK=ROOT/'api-work';LEDGER=WORK/'ids.sqlite';RUNFILE=WORK/'run.json'
LIMITS={'requests':40000,'bytes':4200000000,'posts':4000000}

class RefreshClient(Client):
    def get(self,path,params):
        snapshot=ROOT/'snapshot-work/build-state.json'
        reserved=json.loads(snapshot.read_text()).get('transferReserved',0) if snapshot.exists() else 0
        self.limits['bytes']=min(4200000000,5400000000-reserved-10000000)
        self.run.setdefault('gzipRequestedSince',now())
        for attempt in range(3):
            if self.run['requests']>=self.limits['requests'] or self.run['bytes']>=self.limits['bytes']:raise BudgetStop('request-or-byte-limit')
            wait=.35-(time.monotonic()-self.last)
            if wait>0:self.sleep(wait)
            self.run['requests']+=1;self.checkpoint();self.last=time.monotonic()
            request=urllib.request.Request(ORIGIN+path+'?'+urllib.parse.urlencode(params),headers={'User-Agent':'danbooru-tag-search/2.0','Accept':'application/json','Accept-Encoding':'gzip'})
            try:
                with self.opener(request,timeout=30) as response:
                    allowance=min(4*1024*1024,self.limits['bytes']-self.run['bytes'])
                    raw=response.read(allowance);self.run['bytes']+=len(raw)
                    try:
                        if len(raw)==allowance:raise BudgetStop('response-or-byte-limit')
                        encoding=response.headers.get('Content-Encoding','identity').lower()
                        if encoding=='gzip':
                            with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:body=stream.read(4*1024*1024)
                            if len(body)>=4*1024*1024:raise BudgetStop('decoded-response-limit')
                            self.run['gzipResponses']=self.run.get('gzipResponses',0)+1
                            self.run['gzipResponseBodyBytes']=self.run.get('gzipResponseBodyBytes',0)+len(raw)
                            self.run['gzipResponseDecodedBytes']=self.run.get('gzipResponseDecodedBytes',0)+len(body)
                        elif encoding in ('','identity'):body=raw
                        else:raise LocalError('unexpected-encoding','Unexpected API content encoding')
                    finally:self.checkpoint()
                    value=json.loads(body)
                    if not isinstance(value,list):raise LocalError('invalid-api-response','API response must be an array')
                    return value
            except urllib.error.HTTPError as e:
                if e.code not in (429,500,502,503,504) or attempt==2:raise
                after=parse_retry_after(e.headers.get('Retry-After',''))
                if after is None:
                    self.sleep(2**attempt)
                elif after>RETRY_AFTER_LIMIT:
                    raise LocalError('retry-after-limit','サーバ指定の待機 {:g} 秒が上限 {:g} 秒を超えたため打ち切りました（HTTP {}）。次の定期実行で再試行します。'.format(after,RETRY_AFTER_LIMIT,e.code))
                else:
                    self.sleep(after)
            except (urllib.error.URLError,TimeoutError):
                if attempt==2:raise
                self.sleep(2**attempt)

def utc(dt):return dt.astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00','Z')

def initialize(c):
 c.executescript('''
 CREATE TABLE IF NOT EXISTS ids(id INTEGER PRIMARY KEY,required_round INTEGER NOT NULL,done_round INTEGER NOT NULL DEFAULT -1,status TEXT NOT NULL DEFAULT 'pending',fetched_at TEXT);
 CREATE INDEX IF NOT EXISTS ids_pending ON ids(id) WHERE done_round<required_round;
 CREATE TABLE IF NOT EXISTS metrics(key TEXT PRIMARY KEY,value INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS numeric_gaps(id INTEGER PRIMARY KEY);
 CREATE TABLE IF NOT EXISTS windows(key TEXT PRIMARY KEY,round INTEGER NOT NULL,kind TEXT NOT NULL,start TEXT NOT NULL,stop TEXT NOT NULL,cursor INTEGER,span INTEGER NOT NULL DEFAULT 1000000,status TEXT NOT NULL DEFAULT 'pending',pages INTEGER NOT NULL DEFAULT 0,rows INTEGER NOT NULL DEFAULT 0,parent TEXT);
 CREATE TABLE IF NOT EXISTS rounds(round INTEGER PRIMARY KEY,start TEXT NOT NULL,stop TEXT NOT NULL,collect_complete INTEGER NOT NULL DEFAULT 0,apply_complete INTEGER NOT NULL DEFAULT 0);
 ''')

def queue_old_numeric_gaps(c,source_ids,upper,expected_unique):
 keys=['oldNumericGapScanUpperBound','oldNumericGapSourceMissingIds','oldNumericGapNewRecheckIds','oldNumericGapScanComplete']
 known=dict(c.execute('SELECT key,value FROM metrics'))
 if known.get('oldNumericGapScanComplete'):
  if known['oldNumericGapScanUpperBound']!=upper:raise LocalError('checkpoint-conflict','Numeric gap boundary changed')
  return {k:known[k] for k in keys}
 if type(upper) is not int or upper<1:raise LocalError('invalid-input','Invalid numeric gap boundary')
 missing=[];next_id=1
 with database(Path(source_ids).resolve().as_uri()+'?mode=ro',uri=True) as source:
  if source.execute('SELECT count(*) FROM ids').fetchone()[0]!=expected_unique:raise LocalError('id-coverage-mismatch','Source ID audit changed')
  for (pid,) in source.execute('SELECT id FROM ids WHERE id<=? ORDER BY id',[upper]):
   if type(pid) is not int or pid<next_id:raise LocalError('id-coverage-mismatch','Invalid source ID ordering')
   if len(missing)+pid-next_id>LIMITS['posts']:raise BudgetStop('numeric-gap-limit')
   missing.extend(range(next_id,pid));next_id=pid+1
  if len(missing)+max(0,upper-next_id+1)>LIMITS['posts']:raise BudgetStop('numeric-gap-limit')
  missing.extend(range(next_id,upper+1))
 if len(missing)>LIMITS['posts']:raise BudgetStop('numeric-gap-limit')
 before=c.execute('SELECT count(*) FROM ids').fetchone()[0]
 with c:
  c.executemany('INSERT OR IGNORE INTO numeric_gaps VALUES (?)',((i,) for i in missing))
  # Already checked IDs retain their state. Unavailable IDs are retried by round1.
  c.executemany('INSERT OR IGNORE INTO ids(id,required_round) VALUES (?,1)',((i,) for i in missing))
  after=c.execute('SELECT count(*) FROM ids').fetchone()[0]
  if after>LIMITS['posts']:raise BudgetStop('unique-id-limit')
  summary=dict(zip(keys,[upper,len(missing),after-before,1]))
  c.executemany('INSERT OR REPLACE INTO metrics VALUES (?,?)',summary.items())
 return summary

def load_run():
 WORK.mkdir(exist_ok=True)
 if RUNFILE.exists():
  run=json.loads(RUNFILE.read_text())
  for filename,flag in [('connection-benchmark.json','connectionBenchmarkAccounted'),('gzip-probe.json','gzipProbeAccounted'),('history-position-probe.json','historyPositionProbeAccounted')]:
   experiment=ROOT/'evidence'/filename
   if experiment.exists() and not run.get(flag):
    measured=json.loads(experiment.read_text())
    run['requests']+=measured['requests'];run['bytes']+=measured['bodyBytes']
    run[flag]=True;atomic_json(RUNFILE,run)
  return run
 baseline=json.loads((ROOT/'baseline.json').read_text())
 run={'startedAt':now(),'requests':baseline['officialRequests'],'bytes':baseline['officialBodyBytes'],'postsFetched':0,'postsChanged':0,'postReadsReserved':0,'phase':'initializing','limits':LIMITS,'globalComplete':False,'globalBoundary':None}
 atomic_json(RUNFILE,run);return run

def enqueue(c,ids,round_number):
 values=sorted(set(ids))
 if any(type(i) is not int or i<=0 for i in values):raise LocalError('invalid-api-response','Invalid post ID')
 c.executemany('INSERT INTO ids(id,required_round) VALUES (?,?) ON CONFLICT(id) DO UPDATE SET required_round=max(ids.required_round,excluded.required_round)',[(i,round_number) for i in values])

def prepare_round(c,round_number,since,until):
 a,b=stamp(since),stamp(until)
 if a>=b:raise LocalError('invalid-input','Invalid correction time window')
 old=c.execute('SELECT start,stop FROM rounds WHERE round=?',[round_number]).fetchone()
 if old:
  if tuple(old)!=(since,until):raise LocalError('checkpoint-conflict','Correction round boundaries changed')
  return
 with c:
  c.execute('INSERT INTO rounds(round,start,stop) VALUES (?,?,?)',(round_number,since,until))
  c.execute('INSERT INTO windows(key,round,kind,start,stop) VALUES (?,?,?,?,?)',(f'v-{round_number}',round_number,'versions',since,until))
  end=b
  while end>a:
   start=max(a,end-timedelta(days=1))
   c.execute('INSERT INTO windows(key,round,kind,start,stop) VALUES (?,?,?,?,?)',(uuid.uuid4().hex,round_number,'events',utc(start),utc(end)))
   end=start

def checked_ids(rows,lo,hi,kind,previous=None,floor=None):
 ids=[];current=previous
 allowed={'id','post_id','updated_at'} if kind=='versions' else {'post_id','event_at','model_type','model_id'}
 for row in rows:
  if not isinstance(row,dict) or set(row)-allowed:raise LocalError('unexpected-field','API returned unrequested fields')
  key='updated_at' if kind=='versions' else 'event_at'
  if not stamp(lo)<=stamp(row.get(key))<=stamp(hi):raise LocalError('range-mismatch','API timestamp filter did not hold')
  if type(row.get('post_id')) is not int or row['post_id']<=0:raise LocalError('invalid-api-response','Invalid post ID')
  if kind=='versions':
   if type(row.get('id')) is not int or row['id']<=0 or (current is not None and row['id']>=current) or (floor is not None and row['id']<floor):raise LocalError('paging-mismatch','Version ID cursor/range is not monotonic')
   current=row['id']
  ids.append(row['post_id'])
 return ids,current

def uncovered_version_ids(rows,snapshot):
 """Tags at or beyond the version time are already represented; states use events."""
 if snapshot is None:return [r['post_id'] for r in rows],0
 ids=sorted({r['post_id'] for r in rows});covered={}
 for start in range(0,len(ids),200):
  batch=ids[start:start+200]
  covered.update((pid,stamp(updated)) for pid,updated in snapshot.execute('SELECT id,updated_at FROM posts WHERE id IN ('+','.join('?' for _ in batch)+')',batch))
 remaining=[r['post_id'] for r in rows if r['post_id'] not in covered or covered[r['post_id']]<stamp(r['updated_at'])]
 return remaining,len(rows)-len(remaining)

def collect(c,client,run,round_number,covered_snapshot=None):
 def save():atomic_json(RUNFILE,run)
 policy=c.execute("SELECT value FROM metrics WHERE key='eventPostIdUpperBoundRound0'").fetchone() if round_number==0 else None
 event_upper=policy[0] if policy else None
 direct=c.execute("SELECT value FROM metrics WHERE key='directNewIdRangeEndRound0'").fetchone() if policy else None
 direct_end=direct[0] if direct else None
 while True:
  row=c.execute("SELECT * FROM windows WHERE round=? AND status='pending' ORDER BY CASE kind WHEN 'versions' THEN 0 ELSE 1 END,stop DESC LIMIT 1",[round_number]).fetchone()
  if row is None:break
  key,rnd,kind,lo,hi,cursor,span,status,pages,nrows,parent=row
  if kind=='versions':
   if cursor is None:
    response=client.get('/post_versions.json',{'limit':1,'page':1,'only':'id,post_id,updated_at'})
    if response and (len(response)!=1 or set(response[0])-{'id','post_id','updated_at'} or type(response[0].get('id')) is not int or response[0]['id']<=0):raise LocalError('invalid-api-response','Invalid version head')
    last=response[0]['id'] if response else None
    in_window=response if response and stamp(lo)<=stamp(response[0]['updated_at'])<=stamp(hi) else []
    ids,covered=uncovered_version_ids(in_window,covered_snapshot)
    with c:
     enqueue(c,ids,rnd)
     c.execute('UPDATE windows SET cursor=?,status=?,pages=pages+1,rows=rows+? WHERE key=?',(last+1 if last else 1,'pending' if response else 'done',len(response),key))
    continue
   floor=max(1,cursor-span)
   params={'search[updated_at]':lo+'..'+hi,'search[id]':f'{floor}..{cursor-1}','limit':1000,'page':'b'+str(cursor),'only':'id,post_id,updated_at'}
   try:response=client.get('/post_versions.json',params)
   except urllib.error.HTTPError as e:
    if e.code in (500,502,503,504) and span>10000:
     with c:c.execute('UPDATE windows SET span=? WHERE key=?',[span//10,key])
     continue
    raise
   ids,last=checked_ids(response,lo,hi,kind,cursor,floor)
   ids,covered=uncovered_version_ids(response,covered_snapshot)
   next_cursor=last if response else floor
   with c:
    enqueue(c,ids,rnd)
    c.execute('INSERT INTO metrics VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=metrics.value+excluded.value',('versionRowsCoveredBySnapshot',covered))
    c.execute('UPDATE windows SET cursor=?,status=?,pages=pages+1,rows=rows+? WHERE key=?',(next_cursor,'done' if not response and floor==1 else 'pending',len(response),key))
  else:
   params={'search[event_at]':lo+'..'+hi,'limit':1000,'page':1,'only':'post_id,event_at,model_type,model_id'}
   if kind=='events-above-direct-range':
    if direct_end is None:raise LocalError('checkpoint-conflict','Missing direct range for upper event scan')
    params['search[post_id]']=f'{direct_end+1}..'
   elif kind=='events':
    if event_upper is not None:params['search[post_id]']=f'1..{event_upper}'
   else:raise LocalError('checkpoint-conflict','Unknown event scan kind')
   response=client.get('/post_events.json',params)
   ids,_=checked_ids(response,lo,hi,kind)
   if kind=='events' and event_upper is not None and any(i>event_upper for i in ids):raise LocalError('range-mismatch','Post-event ID range filter did not hold')
   if kind=='events-above-direct-range' and any(i<=direct_end for i in ids):raise LocalError('range-mismatch','Upper post-event ID filter did not hold')
   with c:
    enqueue(c,ids,rnd)
    if len(response)>=1000:
     a,b=stamp(lo),stamp(hi);mid=a+(b-a)/2
     if mid<=a or mid>=b:raise LocalError('event-density-unverifiable','More than 999 events at one timestamp; no unique event cursor is available')
     c.execute("UPDATE windows SET status='split',pages=pages+1,rows=rows+? WHERE key=?",(len(response),key))
     for left,right in [(lo,utc(mid)),(utc(mid),hi)]:c.execute('INSERT INTO windows(key,round,kind,start,stop,parent) VALUES (?,?,?,?,?,?)',(uuid.uuid4().hex,rnd,kind,left,right,key))
    else:c.execute("UPDATE windows SET status='done',pages=pages+1,rows=rows+? WHERE key=?",(len(response),key))
  if run['requests']%10==0:
   total=c.execute('SELECT count(*) FROM ids').fetchone()[0]
   if total>LIMITS['posts']:raise BudgetStop('unique-id-limit')
   run.update(phase='collecting',round=round_number,uniqueIds=total,pendingWindows=c.execute("SELECT count(*) FROM windows WHERE round=? AND status='pending'",[round_number]).fetchone()[0]);save()
   print(canonical({k:run[k] for k in ['phase','round','requests','bytes','uniqueIds','pendingWindows']}),flush=True)
   ensure_space()
 with c:c.execute('UPDATE rounds SET collect_complete=1 WHERE round=?',[round_number])
 run.update(phase='collected',round=round_number,uniqueIds=c.execute('SELECT count(*) FROM ids').fetchone()[0],collectedAt=now());save()

def apply_pending(target,client,run,round_number):
 def save():atomic_json(RUNFILE,run)
 target=Path(target).resolve()
 with update_lock(str(target)+'.sync'),update_lock(target),database(target,uri=True) as c:
  validate(c);c.execute('ATTACH DATABASE ? AS ledger',[str(LEDGER)])
  c.execute('PRAGMA cache_size=-65536')
  if round_number>0:
   with c:c.execute("UPDATE ledger.ids SET required_round=? WHERE status='unavailable' AND required_round<?",(round_number,round_number))
  while True:
   pending=c.execute('SELECT id,required_round FROM ledger.ids WHERE done_round<required_round ORDER BY id LIMIT 200').fetchall()
   if not pending:break
   if run['postsFetched']>=LIMITS['posts']:raise BudgetStop('post-read-limit')
   ids=[r[0] for r in pending]
   if run.get('postReadsReserved',0)+len(ids)>LIMITS['posts']:raise BudgetStop('post-read-limit')
   run['postReadsReserved']=run.get('postReadsReserved',0)+len(ids);save()
   values=client.get('/posts.json',{'tags':'status:any id:'+','.join(map(str,ids)),'limit':len(ids),'only':FIELDS})
   if any(not isinstance(v,dict) or set(v)!=set(FIELDS.split(',')) for v in values):raise LocalError('unexpected-field','Post API returned unexpected/missing fields')
   got=[v['id'] for v in values]
   if len(set(got))!=len(got) or any(i not in ids for i in got):raise LocalError('response-mismatch','Post request/response IDs differ')
   at=now()
   with c:
    result=apply_batch(c,values,authoritative=True)
    for metric,value in [('postsFetched',len(values)),('postsChanged',result['changed'])]:
     c.execute('INSERT INTO ledger.metrics VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=metrics.value+excluded.value',(metric,value))
    c.executemany('UPDATE ledger.ids SET done_round=?,status=?,fetched_at=? WHERE id=?',[(rn,'done' if i in got else 'unavailable',at,i) for i,rn in pending])
    c.execute('INSERT OR REPLACE INTO post_state VALUES (?,?)',['refresh-progress',canonical({'round':round_number,'lastBatchAt':at,'requests':run['requests'],'globalBoundary':None})])
   run.update(dict(c.execute('SELECT key,value FROM ledger.metrics')));run.update(phase='applying',round=round_number);save()
   if run['requests']%10==0:
    remaining=c.execute('SELECT count(*) FROM ledger.ids WHERE done_round<required_round').fetchone()[0]
    print(canonical({'phase':'applying','round':round_number,'requests':run['requests'],'bytes':run['bytes'],'postsFetched':run['postsFetched'],'postsChanged':run['postsChanged'],'pendingIds':remaining}),flush=True);ensure_space()
  with c:c.execute('UPDATE ledger.rounds SET apply_complete=1 WHERE round=?',[round_number])
  run.update(phase='applied',round=round_number,unavailablePosts=c.execute("SELECT count(*) FROM ledger.ids WHERE status='unavailable'").fetchone()[0],appliedAt=now());save()
 # Deliberately leave candidate unsealed until the final coverage manifest is ready.
 return run

def hold_after_acquisition(run):
 request=ROOT/'evidence/acquisition-hold-request.json'
 if not request.exists() or json.loads(request.read_text(encoding='utf-8-sig')).get('hold') is False:return
 with database(LEDGER.as_uri()+'?mode=ro',uri=True) as c:
  rounds=c.execute('SELECT round,start,stop,collect_complete,apply_complete FROM rounds ORDER BY round').fetchall()
  pending=c.execute('SELECT count(*) FROM ids WHERE done_round<required_round').fetchone()[0]
  gap_done=c.execute("SELECT value FROM metrics WHERE key='oldNumericGapScanComplete'").fetchone()
  if [r[0] for r in rounds]!=[0,1] or not all(r[3] and r[4] for r in rounds) or pending or not gap_done or gap_done[0]!=1:
   raise LocalError('acquisition-incomplete','Cannot hold as complete before all query rounds and gap checks finish')
  unique=c.execute('SELECT count(*) FROM ids').fetchone()[0]
  unavailable=c.execute("SELECT count(*) FROM ids WHERE status='unavailable'").fetchone()[0]
 receipt={'phase':'acquisition-complete-held','heldAt':now(),'pid':os.getpid(),'queryRounds':rounds,
          'pendingIds':pending,'uniqueTargetIds':unique,'unavailableIds':unavailable,
          'historyScannedThrough':rounds[-1][2],'postsFetched':run['postsFetched'],'postsChanged':run['postsChanged'],
          'requests':run['requests'],'apiBodyAndReservedBytes':run['bytes'],
          'candidateDatabaseBytes':(ROOT/'data/candidate-posts.db').stat().st_size,
          'finalValidationDone':False,'published':False,'reason':'User requested a report and hold after every acquisition and recheck is finished'}
 atomic_json(ROOT/'evidence/acquisition-held.json',receipt)
 pipeline=ROOT/'pipeline.json'
 if pipeline.exists():
  state=json.loads(pipeline.read_text())
  if state.get('childPid')==os.getpid():
   state.update(phase='acquisition-complete-held',heldByUser=True,acquisitionComplete=True,heldAt=receipt['heldAt']);atomic_json(pipeline,state)
 print(canonical(receipt),flush=True)
 # No API or database connections/locks remain open while waiting for release.
 while True:
  if request.exists() and json.loads(request.read_text(encoding='utf-8-sig')).get('hold') is False:break
  time.sleep(1)
 receipt['releasedAt']=now();atomic_json(ROOT/'evidence/acquisition-held.json',receipt)

def main():
 p=argparse.ArgumentParser();p.add_argument('mode',choices=['collect','apply']);p.add_argument('--round',type=int,required=True);p.add_argument('--since');p.add_argument('--until');p.add_argument('--db');args=p.parse_args()
 run=load_run()
 with update_lock(WORK/'client'):
  run['limits']=dict(LIMITS)
  client=RefreshClient(run,LIMITS,lambda:atomic_json(RUNFILE,run))
  if args.mode=='collect':
   if not args.since or not args.until:raise LocalError('invalid-input','Collection requires fixed time boundaries')
   with database(LEDGER) as c:
    initialize(c);prepare_round(c,args.round,args.since,args.until)
    if args.round==1:
     bound=c.execute("SELECT value FROM metrics WHERE key='eventPostIdUpperBoundRound0'").fetchone()
     snapshot_info=json.loads((ROOT/'evidence/snapshot-result.json').read_text())
     if not bound or not snapshot_info.get('ok'):raise LocalError('incomplete-input','Numeric gap coverage needs the validated source and ID boundary')
     run['oldNumericGapCoverage']=queue_old_numeric_gaps(c,ROOT/'snapshot-work/source-id-audit.sqlite',bound[0],snapshot_info['uniquePosts'])
     atomic_json(RUNFILE,run)
    candidate=ROOT/'data/candidate-posts.db';snapshot_result=ROOT/'evidence/snapshot-result.json'
    if args.round==0 and snapshot_result.exists() and json.loads(snapshot_result.read_text()).get('ok'):
     from localdb import verified_identity
     snapshot_manifest=verified_identity(candidate)
     expected=json.loads(snapshot_result.read_text())['dataVersion']
     if snapshot_manifest['dataVersion']!=expected:raise LocalError('version-mismatch','Filtering requires the sealed base snapshot')
     with database(candidate.as_uri()+'?mode=ro',uri=True) as source:collect(c,client,run,args.round,source)
    else:collect(c,client,run,args.round)
  else:
   with database(LEDGER) as c:
    row=c.execute('SELECT collect_complete FROM rounds WHERE round=?',[args.round]).fetchone()
    if not row or not row[0]:raise LocalError('incomplete-input','Cannot apply an uncollected round')
   apply_pending(args.db,client,run,args.round)
  atomic_json(ROOT/f'evidence/history-{args.mode}-round{args.round}.json',{'ok':True,**run})
 if args.mode=='apply' and args.round==1:hold_after_acquisition(run)
 return 0

if __name__=='__main__':
 try:sys.exit(main())
 except Exception as e:
  atomic_json(ROOT/'evidence/history-error.json',{'ok':False,'code':getattr(e,'code','history-failed'),'message':str(e),'at':now()});raise
