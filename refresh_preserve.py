#!/usr/bin/env python3
"""Preserve known newer local records and queue ambiguous status differences."""
import json,sqlite3,sys
from pathlib import Path
from localdb import database,verified_identity,atomic_json,canonical,now,update_lock
from post_index import apply_batch,validate
from refresh_budget import ROOT,LIVE,ensure_space
from refresh_history import LEDGER,initialize as initialize_ledger,enqueue

def merge(target,previous,ledger,gaps=None):
 target,previous,ledger=map(lambda p:Path(p).resolve(),[target,previous,ledger])
 with update_lock(str(target)+'.sync'),update_lock(target),database(target,uri=True) as c:
  validate(c);c.execute('ATTACH DATABASE ? AS previous',[previous.as_uri()+'?mode=ro']);c.execute('ATTACH DATABASE ? AS ledger',[str(ledger)])
  gaps=Path(gaps) if gaps else None
  if gaps and gaps.exists():
   c.execute('ATTACH DATABASE ? AS source_gaps',[str(gaps)])
   with c:c.execute('INSERT INTO ledger.ids(id,required_round) SELECT id,0 FROM source_gaps.gaps WHERE true ON CONFLICT(id) DO UPDATE SET required_round=max(ids.required_round,0)')
  # Store only IDs in a temporary table; do not materialize the old DB in memory.
  c.execute('CREATE TEMP TABLE candidates(id INTEGER PRIMARY KEY)')
  c.execute('INSERT INTO candidates SELECT o.id FROM previous.posts o LEFT JOIN main.posts n ON n.id=o.id WHERE n.id IS NULL OR julianday(o.updated_at)>julianday(n.updated_at)')
  count=c.execute('SELECT count(*) FROM candidates').fetchone()[0];changed=0;cursor=0
  while True:
   ids=[r[0] for r in c.execute('SELECT id FROM candidates WHERE id>? ORDER BY id LIMIT 200',[cursor])]
   if not ids:break
   values=[]
   for pid in ids:
    p=c.execute('SELECT updated_at,is_deleted,is_pending,is_banned FROM previous.posts WHERE id=?',[pid]).fetchone()
    tags=' '.join(r[0] for r in c.execute('SELECT n.name FROM previous.post_tags pt JOIN previous.post_tag_names n ON n.id=pt.tag_id WHERE pt.post_id=? ORDER BY n.name',[pid]))
    values.append(dict(id=pid,updated_at=p[0],is_deleted=bool(p[1]),is_pending=bool(p[2]),is_banned=bool(p[3]),tag_string=tags))
   with c:
    result=apply_batch(c,values,authoritative=True);changed+=result['changed']
    c.executemany('INSERT INTO ledger.ids(id,required_round) VALUES (?,0) ON CONFLICT(id) DO UPDATE SET required_round=max(ids.required_round,0)',[(i,) for i in ids])
   cursor=ids[-1];ensure_space()
  with c:
   # A timestamp alone cannot decide which equal-time status is current.
   c.execute('INSERT INTO ledger.ids(id,required_round) SELECT o.id,0 FROM previous.posts o JOIN main.posts n ON n.id=o.id WHERE julianday(o.updated_at)=julianday(n.updated_at) AND (o.is_deleted!=n.is_deleted OR o.is_pending!=n.is_pending OR o.is_banned!=n.is_banned) ON CONFLICT(id) DO NOTHING')
   c.execute('INSERT OR REPLACE INTO post_state VALUES (?,?)',['previous-local-preservation',canonical({'at':now(),'candidates':count,'changed':changed,'previous':str(previous)})])
  pending=c.execute('SELECT count(*) FROM ledger.ids WHERE done_round<required_round').fetchone()[0]
 return {'ok':True,'newerOrMissingCandidates':count,'preservedRecords':changed,'pendingIdsAfterMerge':pending,'finishedAt':now()}

def main():
 previous=LIVE/'danbooru_posts.db';baseline=json.loads((ROOT/'baseline.json').read_text())
 if verified_identity(previous)['dataVersion']!=baseline['oldManifest']['dataVersion']:raise RuntimeError('Canonical post DB changed; reconcile before merging')
 if not json.loads((ROOT/'evidence/snapshot-result.json').read_text()).get('ok'):raise RuntimeError('Snapshot build incomplete')
 if not json.loads((ROOT/'evidence/history-collect-round0.json').read_text()).get('ok'):raise RuntimeError('ID collection incomplete')
 result=merge(ROOT/'data/candidate-posts.db',previous,LEDGER,ROOT/'snapshot-work/source-gaps.sqlite');atomic_json(ROOT/'evidence/previous-merge-result.json',result);print(canonical(result))
if __name__=='__main__':sys.exit(main())
