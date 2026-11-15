"""Shared limits for this explicitly authorized overnight refresh."""
from pathlib import Path
from localdb import LocalError
ROOT=Path(__file__).resolve().parent
# Operator-specific locations used only by the refresh pipeline's disk-budget
# accounting: PREVIOUS is the folder holding the previous build tree, LIVE is
# the folder holding the live databases. Adjust them to your own layout.
PREVIOUS=ROOT/'previous'
LIVE=ROOT
MAX_WORK_BYTES=40000000000

def used_bytes():
    paths=[ROOT,PREVIOUS]
    total=sum(f.stat().st_size for root in paths for f in root.rglob('*') if f.is_file())
    total+=sum(p.stat().st_size for p in [LIVE/'danbooru_posts.db',LIVE/'danbooru_wiki.db',LIVE/'retained-databases/danbooru_posts.before-20261115-refresh.db'] if p.exists())
    return total

def ensure_space(extra=0):
    used=used_bytes()
    if used+extra>MAX_WORK_BYTES:raise LocalError('disk-budget',f'Combined work budget would exceed 40GB: {used}+{extra}')
    return used
