"""検索経路から DuckDB 派生ファイルへ読み取り専用でアクセスする。

ここで扱うのは整数の集計結果だけ。score の計算・並び替え・ページ切出しは呼び出し側（post_index）が行う。
派生側の障害は例外にせず理由を返し、呼び出し側が SQLite 経路へ落とせるようにする。
"""
from __future__ import annotations

import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

ARTIFACT_NAME = 'danbooru_posts.duckdb'
GENERATION_PATTERN = re.compile(r'danbooru_posts\.[0-9a-f]{32}\.duckdb')
RECORD_SUFFIX = '.record.json'
EXT_DIR_NAME = '.duckdb_ext'
FORMAT_VERSION = 1
LOG_NAME = 'duckdb_operations.log.jsonl'
LOG_ENV = 'DANBOORU_OPERATION_LOG'
ACCESS_VERSION = '1.0.0'


def now():
    return datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


def artifact_path(root, record=None):
    """記録が指す成果物のパス。世代別名と従来の固定名だけを許可し、それ以外は None。

    記録に成果物名が無い場合は従来の固定名として扱う（移行期の互換）。
    """
    name = (record or {}).get('artifact') or ARTIFACT_NAME
    if name == ARTIFACT_NAME:
        return Path(root) / ARTIFACT_NAME
    if isinstance(name, str) and GENERATION_PATTERN.fullmatch(name):
        return Path(root) / name
    return None


def record_path(root):
    return Path(root) / (ARTIFACT_NAME + RECORD_SUFFIX)


def log_path(root):
    """運用記録の出力先。環境変数 DANBOORU_OPERATION_LOG で切り替える（空文字なら記録しない）。"""
    override = os.environ.get(LOG_ENV)
    if override is not None:
        return Path(override) if override else None
    return Path(root) / LOG_NAME


def load_record(root):
    """変換記録を読む。壊れていれば (None, 理由)。"""
    try:
        doc = json.loads(record_path(root).read_text(encoding='utf-8'))
    except (OSError, ValueError, UnicodeError):
        return None, 'record-unreadable'
    if not isinstance(doc, dict):
        return None, 'record-unreadable'
    if doc.get('formatVersion') != FORMAT_VERSION:
        return None, 'record-format'
    if doc.get('activated') is not True:
        return None, 'not-activated'
    return doc, None


def open_session(root, record, source_version):
    """条件がすべて揃ったときだけ読み取り専用の接続を返す。"""
    if record.get('sourceDataVersion') != source_version:
        return None, 'source-version-mismatch'
    try:
        import duckdb
    except ImportError:
        return None, 'duckdb-missing'
    if record.get('duckdbVersion') != duckdb.__version__:
        return None, 'duckdb-version-mismatch'
    path = artifact_path(root, record)
    if path is None:
        return None, 'artifact-name-invalid'
    try:
        if not path.is_file():
            return None, 'artifact-missing'
        if record.get('artifactBytes') != path.stat().st_size:
            return None, 'artifact-size-mismatch'
        con = duckdb.connect(str(path), read_only=True,
                             config={'extension_directory': str(Path(root) / EXT_DIR_NAME)})
    except Exception:
        return None, 'open-failed'
    return con, None


def count_all(con, tag_ids):
    """指定タグをすべて持つ対象投稿の件数（整数）。

    件数の少ないタグから数える。並べ替えは tag_counts の控えで決めるだけで、
    返す件数は対象投稿そのものを数えた正確な値。
    """
    sizes = {}
    for tid in tag_ids:
        row = con.execute('SELECT count FROM tag_counts WHERE tag_id=?', [tid]).fetchone()
        sizes[tid] = row[0] if row else 0
    ordered = sorted(tag_ids, key=lambda tid: sizes[tid])
    common = ('SELECT pt.post_id FROM post_tags pt JOIN posts p ON p.id=pt.post_id '
              'WHERE pt.tag_id=? AND p.is_deleted=0 AND p.is_pending=0 AND p.is_banned=0')
    for _ in ordered[1:]:
        common = (f'SELECT p2.post_id FROM post_tags p2 SEMI JOIN ({common}) prior '
                  'USING(post_id) WHERE p2.tag_id=?')
    return con.execute(f'SELECT count(*) FROM ({common}) matched', ordered).fetchone()[0]


def related_candidates(con, anchor_id):
    """アンカーの共起候補を (tag_id, 共起件数, 相手の投稿数) の整数3つで返す。"""
    rows = con.execute(
        '''WITH base AS (
             SELECT post_id FROM post_tags
             WHERE tag_id=?
               AND post_id IN (SELECT id FROM posts
                               WHERE is_deleted=0 AND is_pending=0 AND is_banned=0)),
           co AS (SELECT tag_id, count(*) AS n FROM post_tags JOIN base USING (post_id) GROUP BY tag_id)
           SELECT co.tag_id, co.n, tc.count
           FROM co JOIN tag_counts tc ON tc.tag_id = co.tag_id
           WHERE tc.count > 0 AND co.tag_id <> ?''', [anchor_id, anchor_id]).fetchall()
    return [(int(r[0]), int(r[1]), int(r[2])) for r in rows]


def eligible_count(con, tag_id):
    """アンカーの対象投稿数（整数）。"""
    return con.execute(
        'SELECT count(*) FROM post_tags pt JOIN posts p ON p.id=pt.post_id '
        'WHERE pt.tag_id=? AND p.is_deleted=0 AND p.is_pending=0 AND p.is_banned=0',
        [tag_id]).fetchone()[0]


def test_runner_active():
    """同梱テスト（python -m unittest）の実行中かどうか。"""
    if 'unittest.__main__' in sys.modules:
        return True
    argv0 = (sys.argv[0] or '').replace('\\', '/')
    return '-m unittest' in argv0 or argv0.endswith('/unittest/__main__.py')


def log_operation(root, entry):
    """運用記録に1行追記する。失敗しても検索は止めない。

    同梱テストの実行中は、明示の出力先指定がない限り本番ログへ書かない。
    """
    path = log_path(root)
    if path is None:
        return
    if os.environ.get(LOG_ENV) is None and test_runner_active():
        return
    try:
        line = json.dumps(entry, ensure_ascii=False, sort_keys=True)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('a', encoding='utf-8') as f:
            f.write(line + '\n')
    except OSError:
        pass
