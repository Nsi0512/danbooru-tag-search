#!/usr/bin/env python3
"""Finalize the private refreshed database after both visible-history rounds."""
import json,sqlite3,time,sys
from pathlib import Path
from localdb import database,update_lock,atomic_json,canonical,now,seal,read_manifest
from post_index import validate,SCOPE
from refresh_budget import ROOT,ensure_space
from refresh_history import LEDGER,RUNFILE

def main():
 hold_request=ROOT/'evidence/acquisition-hold-request.json'
 if hold_request.exists() and json.loads(hold_request.read_text(encoding='utf-8-sig')).get('hold') is not False:
  raise RuntimeError('User requested a hold after acquisition; final validation requires release of that hold')
 target=ROOT/'data/candidate-posts.db';run=json.loads(RUNFILE.read_text());previous=read_manifest(target)
 with update_lock(str(target)+'.sync'),update_lock(target),database(target,uri=True) as c:
  validate(c);c.execute('PRAGMA cache_size=-262144');c.execute('ATTACH DATABASE ? AS ledger',[str(LEDGER)])
  rounds=[dict(round=r[0],since=r[1],until=r[2],collectionComplete=bool(r[3]),refetchComplete=bool(r[4])) for r in c.execute('SELECT * FROM ledger.rounds ORDER BY round')]
  if len(rounds)!=2 or not all(r['collectionComplete'] and r['refetchComplete'] for r in rounds):raise RuntimeError('Required refresh rounds have not completed')
  pending=c.execute('SELECT count(*) FROM ledger.ids WHERE done_round<required_round').fetchone()[0]
  unavailable=c.execute("SELECT count(*) FROM ledger.ids WHERE status='unavailable'").fetchone()[0]
  if pending:raise RuntimeError('Refetch IDs remain pending')
  c.execute('ATTACH DATABASE ? AS source_ids',[(ROOT/'snapshot-work/source-id-audit.sqlite').as_uri()+'?mode=ro'])
  source_missing=c.execute('SELECT count(*) FROM (SELECT id FROM source_ids.ids EXCEPT SELECT id FROM main.posts)').fetchone()[0]
  unexplained=c.execute("SELECT id FROM source_ids.ids EXCEPT SELECT id FROM main.posts EXCEPT SELECT id FROM ledger.ids WHERE status='unavailable' LIMIT 1").fetchone()
  if unexplained:raise RuntimeError('A source post ID is neither imported nor explicitly unavailable')
  if c.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise RuntimeError('SQLite integrity failed')
  # Check references for the records actually revisited by this refresh.
  orphan=c.execute("SELECT 1 FROM ledger.ids d CROSS JOIN post_tags t ON t.post_id=d.id LEFT JOIN post_tag_names n ON n.id=t.tag_id WHERE d.status='done' AND n.id IS NULL LIMIT 1").fetchone()
  if orphan:raise RuntimeError('Updated posting references are inconsistent')
  chosen=[r[0] for r in c.execute('SELECT tag_id FROM tag_counts ORDER BY count DESC LIMIT 5')]
  chosen+= [r[0] for r in c.execute('SELECT tag_id FROM tag_counts WHERE tag_id%10007=0 ORDER BY tag_id LIMIT 15')]
  checks=[]
  for tag in sorted(set(chosen)):
   cached=c.execute('SELECT count FROM tag_counts WHERE tag_id=?',[tag]).fetchone()[0]
   actual=c.execute('SELECT count(*) FROM post_tags t JOIN posts p ON p.id=t.post_id WHERE t.tag_id=? AND p.is_deleted=0 AND p.is_pending=0 AND p.is_banned=0',[tag]).fetchone()[0]
   if actual!=cached:raise RuntimeError('Tag-count cache mismatch')
   checks.append({'tagId':tag,'cached':cached,'actual':actual})
  rows=c.execute('SELECT count(*) FROM posts').fetchone()[0]
  eligible=c.execute('SELECT count(*) FROM posts WHERE is_deleted=0 AND is_pending=0 AND is_banned=0').fetchone()[0]
  bounds=c.execute('SELECT min(id),max(id),datetime(min(julianday(updated_at))),datetime(max(julianday(updated_at))) FROM posts').fetchone()
  metrics=dict(c.execute('SELECT key,value FROM ledger.metrics'))
  unique=c.execute('SELECT count(*) FROM ledger.ids').fetchone()[0]
  direct=run.get('directNewIdCoveragePlan')
  if direct:
   if direct['start']!=metrics.get('directNewIdRangeStartRound0') or direct['end']!=metrics.get('directNewIdRangeEndRound0') or direct['eventPostIdUpperBound']!=metrics.get('eventPostIdUpperBoundRound0'):raise RuntimeError('Direct coverage plan/ledger mismatch')
   direct_done=c.execute('SELECT count(*) FROM ledger.ids WHERE id BETWEEN ? AND ? AND done_round>=required_round',(direct['start'],direct['end'])).fetchone()[0]
   if direct_done!=direct['end']-direct['start']+1:raise RuntimeError('Direct new-ID range has unprocessed targets')
  gap_rows=c.execute("SELECT count(*),coalesce(sum(i.status='done'),0),coalesce(sum(i.status='unavailable'),0) FROM ledger.numeric_gaps g JOIN ledger.ids i ON i.id=g.id").fetchone()
  numeric_gaps={'sourceMissingNumericIds':gap_rows[0],'visibleApiResponses':gap_rows[1],'unavailableIds':gap_rows[2]}
  if gap_rows[0]!=metrics.get('oldNumericGapSourceMissingIds') or gap_rows[1]+gap_rows[2]!=gap_rows[0]:raise RuntimeError('Numeric gap target accounting is incomplete')
  audit={'rounds':rounds,'pendingIds':pending,'unavailablePosts':unavailable,'historyScannedThrough':rounds[-1]['until'],'uniqueRecheckIds':unique,
   'requests':run['requests'],'apiBodyBytes':run['bytes'],**metrics,
   'transferAccounting':{k:run.get(k) for k in ['interruptedResponseReservation','gzipRequestedSince','gzipResponses','gzipResponseBodyBytes','gzipResponseDecodedBytes','connectionBenchmarkAccounted','gzipProbeAccounted','historyPositionProbeAccounted','priorInterruptedCorrectionAccounting']},
   'missingSourceIds':source_missing,'sourceIdCoverageAccountedFor':True,'globalComplete':False,'globalBoundary':None,
   'directNewIdCoveragePlan':direct,
   'oldNumericGapCoverage':numeric_gaps,
   'unavailableMeaning':'requested IDs without visible API responses; directly enumerated ranges may include unused IDs',
   'scope':'visible versions; time-partitioned events outside the directly refetched new-ID range, unfiltered tail events, and numeric IDs absent from the source; no atomic global snapshot or complete initial boundary is proven'}
  with c:c.execute('INSERT OR REPLACE INTO post_state VALUES (?,?)',['latest-refresh',canonical(audit)])
 with update_lock(target):
  parts=previous['parts'];p=parts['posts'];keys=['sourceRows','uniquePosts','duplicateSourceRows','idSetsEqual','quarantinedSourceIds','unresolvedSourceIds','sourceIdsAccountedFor']
  initial={k:p.pop(k) for k in keys if k in p}
  if initial:p['snapshotAudit']={**initial,'checkedAt':previous['publishedAt'],'snapshotDataVersion':previous['dataVersion']}
  p.update(rows=rows,eligibleRows=eligible,coverage='newer-snapshot-plus-visible-history-refresh',status='ready' if source_missing==0 else 'partial-source-unavailable',complete=source_missing==0,missingSourceIds=source_missing,globalComplete=False,globalBoundary=None)
  parts['correction']={'status':'complete-visible-scans' if unavailable==0 else 'complete-visible-scans-with-unavailable-ids',**audit}
  prior_version=json.loads((ROOT/'baseline.json').read_text())['oldManifest']['dataVersion']
  manifest=seal(target,'danbooru-posts',parts=parts,source={**previous['source'],'correctionOrigin':'https://danbooru.donmai.us','previousLocalDataPreserved':True,'previousLocalDataVersion':prior_version})
 result={'ok':True,'finishedAt':now(),'dataVersion':manifest['dataVersion'],'databaseBytes':target.stat().st_size,'postRows':rows,'eligiblePostRows':eligible,
  'minId':bounds[0],'maxId':bounds[1],'minUpdatedAtUtc':bounds[2],'maxUpdatedAtUtc':bounds[3],'changedReferencesChecked':True,'countCacheSamples':checks,'correction':audit,'combinedWorkspaceBytes':ensure_space()}
 atomic_json(ROOT/'evidence/final-candidate-result.json',result);print(canonical({k:v for k,v in result.items() if k not in ['countCacheSamples','correction']}))
 return 0
if __name__=='__main__':sys.exit(main())
