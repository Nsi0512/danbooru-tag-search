#!/usr/bin/env python3
"""Current-task orchestration only. No scheduling and no automatic publication."""
import json,subprocess,sys,time
from pathlib import Path
from datetime import datetime,timedelta,timezone
sys.path.insert(0,str(Path(__file__).resolve().parent/'candidate'))
from localdb import atomic_json,now,canonical
ROOT=Path(__file__).resolve().parent
state={'phase':'waiting-for-snapshot-and-id-collection','startedAt':now()}
statefile=ROOT/'pipeline.json'

def save():atomic_json(statefile,state)

def wait_ok(path):
 while not path.exists():time.sleep(5)
 value=json.loads(path.read_text())
 if not value.get('ok'):raise RuntimeError('Prerequisite failed: '+str(path))
 return value

def step(name,args):
 markers={'preserve-previous':'previous-merge-result.json','apply-round0':'history-apply-round0.json','collect-round1':'history-collect-round1.json','apply-round1':'history-apply-round1.json','finalize-candidate':'final-candidate-result.json'}
 marker=ROOT/'evidence'/markers[name] if name in markers else None
 if marker and marker.exists() and json.loads(marker.read_text()).get('ok'):
  print(canonical({'reusedSuccessfulStep':name}),flush=True);return
 state.update(phase=name,stepStartedAt=now());save();print(canonical(state),flush=True)
 with (ROOT/f'evidence/{name}-stdout.log').open('w',encoding='utf-8') as out,(ROOT/f'evidence/{name}-stderr.log').open('w',encoding='utf-8') as err:
  process=subprocess.Popen([sys.executable,'-u',*args],cwd=ROOT/'candidate',stdout=out,stderr=err)
  state['childPid']=process.pid;save();rc=process.wait()
 if rc:raise RuntimeError(f'{name} failed with exit {rc}')
 state['childPid']=None;save()

try:
 save();wait_ok(ROOT/'evidence/snapshot-result.json');wait_ok(ROOT/'evidence/history-collect-round0.json')
 step('preserve-previous',['refresh_preserve.py'])
 step('apply-round0',['refresh_history.py','apply','--round','0','--db',str(ROOT/'data/candidate-posts.db')])
 initial=json.loads((ROOT/'evidence/history-collect0-process.json').read_text())
 if (ROOT/'evidence/tail-window.json').exists():
  tail=json.loads((ROOT/'evidence/tail-window.json').read_text());since,until=tail['since'],tail['until']
 else:
  since=(datetime.fromisoformat(initial['until'].replace('Z','+00:00'))-timedelta(hours=1)).isoformat().replace('+00:00','Z')
  until=now();atomic_json(ROOT/'evidence/tail-window.json',{'since':since,'until':until,'reason':'catch changes during the initial build/refetch, with one-hour overlap'})
 step('collect-round1',['refresh_history.py','collect','--round','1','--since',since,'--until',until])
 step('apply-round1',['refresh_history.py','apply','--round','1','--db',str(ROOT/'data/candidate-posts.db')])
 step('finalize-candidate',['refresh_finalize.py'])
 step('candidate-tests',['-m','unittest','discover','-s','tests','-v'])
 state.update(ok=True,phase='ready-for-publication-review',finishedAt=now());save();print(canonical(state),flush=True)
except Exception as e:
 state.update(ok=False,error=str(e),stoppedAt=now());save();print(canonical(state),flush=True);raise
