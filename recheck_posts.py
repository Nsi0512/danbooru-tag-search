#!/usr/bin/env python3
"""Bounded, resumable correction of a snapshot. Never claims a proven initial boundary."""
from datetime import datetime,timezone
import argparse
import email.utils
import json
import math
from pathlib import Path
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from localdb import LocalError,now,canonical,atomic_json,read_manifest,seal,update_lock
from localdb import database
from post_index import apply_batch,validate

ORIGIN='https://danbooru.donmai.us'
FIELDS='id,tag_string,updated_at,is_deleted,is_pending,is_banned'
# サーバが指定した Retry-After の待機上限（秒）。超えたら待たずに打ち切る。
# 判定は呼出し元（Client.get）が行う。build_wiki_db.RETRY_AFTER_LIMIT と同じ値・
# 同じ意味で、片方だけ変えない（同梱テストが一致を検査する）。
RETRY_AFTER_LIMIT=1800.0

class BudgetStop(Exception):pass

def parse_retry_after(value,*,reference=None):
    """Retry-After ヘッダ（秒数形式 or HTTP日付形式）を待機秒にする。読めなければ None。

    ヘッダの解釈だけを行い、上限（RETRY_AFTER_LIMIT）の適用は呼出し元が行う。
    """
    if value is None:return None
    text=str(value).strip()
    if not text:return None
    try:seconds=float(text)
    except ValueError:seconds=None
    if seconds is not None:return max(0.0,seconds) if math.isfinite(seconds) else None
    try:moment=email.utils.parsedate_to_datetime(text)
    except (TypeError,ValueError):return None
    if moment is None:return None
    if moment.tzinfo is None:moment=moment.replace(tzinfo=timezone.utc)
    return max(0.0,moment.timestamp()-(time.time() if reference is None else reference))

class Client:
    def __init__(self,run,limits,checkpoint,opener=None,sleep=time.sleep):
        self.run=run;self.limits=limits;self.checkpoint=checkpoint;self.opener=opener or urllib.request.urlopen;self.sleep=sleep;self.last=0
    def get(self,path,params):
        for attempt in range(3):
            if self.run['requests']>=self.limits['requests'] or self.run['bytes']>=self.limits['bytes']:raise BudgetStop('request-or-byte-limit')
            wait=.35-(time.monotonic()-self.last)
            if wait>0:self.sleep(wait)
            self.run['requests']+=1;self.checkpoint();self.last=time.monotonic()
            req=urllib.request.Request(ORIGIN+path+'?'+urllib.parse.urlencode(params),headers={'User-Agent':'danbooru-tag-search/2.0','Accept':'application/json','Accept-Encoding':'identity'})
            try:
                with self.opener(req,timeout=30) as response:
                    allowance=min(4*1024*1024,self.limits['bytes']-self.run['bytes'])
                    raw=response.read(allowance);self.run['bytes']+=len(raw);self.checkpoint()
                    if len(raw)==allowance:raise BudgetStop('response-or-byte-limit')
                    value=json.loads(raw)
                    if not isinstance(value,list):raise LocalError('invalid-api-response','API応答は配列である必要があります。')
                    return value
            except urllib.error.HTTPError as e:
                if e.code not in (429,500,502,503,504) or attempt==2:raise
                after=parse_retry_after(e.headers.get('Retry-After',''))
                if after is None:
                    self.sleep(2**attempt)
                elif after>RETRY_AFTER_LIMIT:
                    # 上限を超える待機はしない。この取得をエラーで終え、次の定期実行に任せる。
                    raise LocalError('retry-after-limit','サーバ指定の待機 {:g} 秒が上限 {:g} 秒を超えたため打ち切りました（HTTP {}）。次の定期実行で再試行します。'.format(after,RETRY_AFTER_LIMIT,e.code))
                else:
                    self.sleep(after)
            except (urllib.error.URLError,TimeoutError):
                if attempt==2:raise
                self.sleep(2**attempt)

def stamp(value):
    try:
        t=datetime.fromisoformat(value.replace('Z','+00:00'))
        if t.tzinfo is None:raise ValueError()
        return t
    except (ValueError,AttributeError):raise LocalError('timestamp-invalid','タイムゾーン付きの日時が必要です。')

def fetch_ids(client,feed,since,until):
    if feed['kind']=='versions':
        params={'search[updated_at]':since+'..'+until,'only':'id,post_id,updated_at','limit':1000,'page':'b'+str(feed['cursor']) if feed['cursor'] else '1'}
        rows=client.get('/post_versions.json',params);key='updated_at'
        previous=feed['cursor'] or 9223372036854775807
        for row in rows:
            if type(row.get('id')) is not int or row['id']>=previous:raise LocalError('paging-mismatch','変更履歴のID順が不正です。')
            previous=row['id']
        cursor=previous if rows else feed['cursor']
    else:
        params={'search[event_at]':since+'..'+until,'only':'post_id,event_at,model_type,model_id','limit':1000,'page':feed['page']}
        rows=client.get('/post_events.json',params);key='event_at';cursor=None
    for row in rows:
        if type(row.get('post_id')) is not int or row['post_id']<=0 or not stamp(since)<=stamp(row.get(key))<=stamp(until):
            raise LocalError('range-mismatch','APIの期間指定または投稿IDを検証できません。')
    return sorted(set(r['post_id'] for r in rows)),cursor,not rows

def correct(target,work,since,until,limits,*,preflight_requests=0,preflight_bytes=0,client_factory=Client):
    target=Path(target).resolve();work=Path(work).resolve();work.mkdir(parents=True,exist_ok=True)
    if stamp(since)>=stamp(until):raise LocalError('invalid-input','開始日時は終了日時より前にしてください。')
    checkpoint=work/'run.json'
    if checkpoint.exists():
        run=json.loads(checkpoint.read_text(encoding='utf-8'))
        if run['since']!=since or run['until']!=until or run['target']!=str(target):raise LocalError('checkpoint-conflict','再開条件が一致しません。')
    else:
        run={'target':str(target),'since':since,'until':until,'requests':preflight_requests,'bytes':preflight_bytes,'reservedPreflightBytes':preflight_bytes,'postsFetched':0,'postsChanged':0,'unavailablePosts':0,'unavailableIds':[],
             'feeds':[{'kind':'versions','cursor':None,'page':1,'complete':False},{'kind':'events','cursor':None,'page':1,'complete':False}],
             'nextFeed':0,'pending':[],'periodComplete':False,'globalComplete':False,'globalBoundary':None}
    def save():atomic_json(checkpoint,run)
    if 'unavailableIds' not in run and run.get('unavailablePosts'):
        raise LocalError('checkpoint-conflict','旧記録には未取得IDが残っていません。期間の再照合方針を確認してください。')
    run.setdefault('unavailableIds',[])
    if all(f['complete'] for f in run['feeds']) and not run['pending'] and run['unavailableIds']:
        run['pending']=list(run['unavailableIds'])
    reason=None;save()
    with update_lock(str(target)+'.sync'),update_lock(target):
        old_manifest=read_manifest(target)
        with database(target,timeout=10) as c:
            validate(c)
            client=client_factory(run,limits,save)
            try:
                while not all(f['complete'] for f in run['feeds']) or run['pending']:
                    if run['postsFetched']>=limits['posts']:raise BudgetStop('post-limit')
                    if run['pending']:
                        amount=min(100,len(run['pending']),limits['posts']-run['postsFetched'])
                        ids=run['pending'][:amount]
                        values=client.get('/posts.json',{'tags':'status:any id:'+','.join(map(str,ids)),'limit':amount,'only':FIELDS})
                        got=[r.get('id') for r in values]
                        if len(set(got))!=len(got) or any(i not in ids for i in got):raise LocalError('response-mismatch','要求した投稿IDと応答が一致しません。')
                        with c:r=apply_batch(c,values,authoritative=True)
                        run['postsFetched']+=len(values);run['postsChanged']+=r['changed']
                        run['unavailableIds']=sorted((set(run['unavailableIds'])|set(ids))-set(got))
                        run['unavailablePosts']=len(run['unavailableIds'])
                        run['pending']=run['pending'][amount:];save()
                        continue
                    index=run['nextFeed'];feed=run['feeds'][index];run['nextFeed']=1-index
                    if feed['complete']:continue
                    ids,cursor,done=fetch_ids(client,feed,since,until)
                    feed.update(cursor=cursor,page=feed['page']+1,complete=done)
                    run['pending']=ids;save()
                run['periodComplete']=run['unavailablePosts']==0
                if run['unavailablePosts']:reason='unavailable-posts'
            except BudgetStop as e:reason=str(e)
            except (LocalError,urllib.error.URLError,ValueError,sqlite3.Error) as e:reason=getattr(e,'code','request-failed');run['error']=str(e)
            run.update(incompleteReason=reason,finishedAt=now(),limits=limits)
            with c:c.execute('INSERT OR REPLACE INTO post_state VALUES (?,?)',['correction:'+since+'..'+until,canonical(run)])
            total=c.execute('SELECT count(*) FROM posts').fetchone()[0]
            eligible=c.execute('SELECT count(*) FROM posts WHERE is_deleted=0 AND is_pending=0 AND is_banned=0').fetchone()[0]
        parts=old_manifest['parts']
        # The initial source-ID equality refers to the snapshot before correction;
        # newly fetched posts may legitimately extend that ID set.
        audit_keys=['sourceRows','uniquePosts','duplicateSourceRows','idSetsEqual']
        snapshot_audit={key:parts['posts'].pop(key) for key in audit_keys if key in parts['posts']}
        if snapshot_audit:
            parts['posts']['snapshotAudit']={**snapshot_audit,'checkedAt':old_manifest['publishedAt']}
        parts['posts'].update(coverage='snapshot-plus-bounded-correction',rows=total,eligibleRows=eligible,globalComplete=False)
        parts['correction']={'status':'complete-period' if run['periodComplete'] else 'partial','since':since,'until':until,
            'postsFetched':run['postsFetched'],'unavailablePosts':run['unavailablePosts'],'incompleteReason':reason,'globalComplete':False,'globalBoundary':None,
            'scope':'visible-change-history-and-events; permanently-inaccessible-records-not-proven'}
        manifest=seal(target,'danbooru-posts',parts=parts,source={**old_manifest['source'],'correctionOrigin':ORIGIN})
        run['dataVersion']=manifest['dataVersion'];save()
    return run

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    for key in ['db','work-dir','since','until','result']:p.add_argument('--'+key,required=True)
    p.add_argument('--max-posts',type=int,default=20000);p.add_argument('--max-requests',type=int,default=100);p.add_argument('--max-bytes',type=int,default=100000000)
    p.add_argument('--preflight-requests',type=int,default=0);p.add_argument('--preflight-bytes',type=int,default=0);p.add_argument('--allow-unknown-baseline',action='store_true')
    args=p.parse_args(argv)
    try:
        if not args.allow_unknown_baseline:raise LocalError('boundary-approval-required','境界不明の補正期間について本人確認が必要です。')
        if min(args.max_posts,args.max_requests,args.max_bytes)<1 or not 0<=args.preflight_requests<=args.max_requests:raise LocalError('invalid-input','取得上限が不正です。')
        if not 0<=args.preflight_bytes<args.max_bytes:raise LocalError('invalid-input','事前検査の予約量が不正です。')
        r=correct(args.db,args.work_dir,args.since,args.until,{'posts':args.max_posts,'requests':args.max_requests,'bytes':args.max_bytes},preflight_requests=args.preflight_requests,preflight_bytes=args.preflight_bytes)
        atomic_json(args.result,r);print(canonical({k:r[k] for k in ['periodComplete','globalComplete','postsFetched','postsChanged','requests','bytes','incompleteReason','dataVersion']}))
        return 0 if r['periodComplete'] else 3
    except (LocalError,OSError,ValueError) as e:
        atomic_json(args.result,{'ok':False,'code':getattr(e,'code','recheck-failed'),'message':str(e)});return 1

if __name__=='__main__':sys.exit(main())
