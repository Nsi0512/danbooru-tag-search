#!/usr/bin/env python3
"""投稿DB（SQLite 正本）から検索用 DuckDB 派生ファイルを作る変換ツール。

正本は読み取り専用で開き、Parquet を経て DuckDB ファイルを組む。
検査を通ったときだけ本ファイルへ差し替え、変換記録を書いて有効化する。

  python posts_duckdb.py                 変換・検査・有効化
  python posts_duckdb.py --verify-only   既存の派生と記録を検査するだけ
  python posts_duckdb.py --no-activate   組むが有効化しない（検査用）

変換だけを単独で再実行できる（正本の再公開は行わない）。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

CONVERTER_VERSION = '1.1.0'
FORMAT_VERSION = 1
DUCKDB_FILENAME = 'danbooru_posts.duckdb'
GENERATION_PATTERN = re.compile(r'danbooru_posts\.[0-9a-f]{32}\.duckdb')
RECORD_SUFFIX = '.record.json'
RETAINED_SUFFIX = '.retained.json'
FAILURE_SUFFIX = '.failure.json'
LOCK_SUFFIX = '.convert.lock'
EXT_DIR_NAME = '.duckdb_ext'
LOCK_HEADER = b'# danbooru_posts.duckdb conversion lock (JSONL; one record per run)\n'

TABLES = {
    'post_tags': 'post_id BIGINT, tag_id BIGINT',
    'posts': 'id BIGINT, is_deleted INTEGER, is_pending INTEGER, is_banned INTEGER',
    'tag_counts': 'tag_id BIGINT, count BIGINT',
    'post_tag_names': 'id BIGINT, name VARCHAR',
}
EXTRACT = {
    'post_tags': "SELECT post_id, tag_id FROM sqlite_scan('{src}', 'post_tags')",
    'posts': "SELECT id, is_deleted, is_pending, is_banned FROM sqlite_scan('{src}', 'posts')",
    'tag_counts': "SELECT tag_id, count FROM sqlite_scan('{src}', 'tag_counts')",
    'post_tag_names': "SELECT id, name FROM sqlite_scan('{src}', 'post_tag_names')",
}
ELIGIBLE = 'is_deleted=0 AND is_pending=0 AND is_banned=0'

EXPECTED_COUNTS = {
    'blue_hair+long_hair': 671710,
    '1girl+solo+long_hair': 3510809,
}
RELATED_ANCHORS = ['cafe', 'lingerie']


class ConvertError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def now():
    return datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


def sha256_file(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda: f.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def paths(root, config):
    root = Path(root).resolve()
    db = Path(config['postsDatabase']).resolve()
    return {
        'root': root,
        'source': db,
        'duckdb': root / DUCKDB_FILENAME,
        'record': root / (DUCKDB_FILENAME + RECORD_SUFFIX),
        'retained': root / (DUCKDB_FILENAME + RETAINED_SUFFIX),
        'failure': root / (DUCKDB_FILENAME + FAILURE_SUFFIX),
        'lock': root / (DUCKDB_FILENAME + LOCK_SUFFIX),
        'ext': root / EXT_DIR_NAME,
    }


def generation_name(artifact_sha256):
    """成果物の世代別名。内容ハッシュの先頭32桁で決まる。"""
    return f'danbooru_posts.{artifact_sha256[:32]}.duckdb'


def resolve_artifact(root, record):
    """記録が指す成果物のパス。世代別名と従来の固定名だけを許可し、それ以外は None。"""
    name = (record or {}).get('artifact') or DUCKDB_FILENAME
    if name == DUCKDB_FILENAME:
        return Path(root) / DUCKDB_FILENAME
    if isinstance(name, str) and GENERATION_PATTERN.fullmatch(name):
        return Path(root) / name
    return None


def cleanup_generations(root, keep_names):
    """現行・前世代の記録が指すもの以外の成果物ファイルを消す（固定名の旧実体も対象）。"""
    for entry in Path(root).iterdir():
        if entry.name in keep_names:
            continue
        if GENERATION_PATTERN.fullmatch(entry.name) or entry.name == DUCKDB_FILENAME:
            try:
                entry.unlink()
            except OSError:
                pass


def duckdb_module():
    try:
        import duckdb
    except ImportError as e:
        raise ConvertError('duckdb-missing', 'DuckDB が導入されていません。') from e
    return duckdb


def read_record(path):
    try:
        raw = Path(path).read_text(encoding='utf-8')
        doc = json.loads(raw)
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) else None


def record_valid(record, source_version, duckdb_version, artifact):
    """記録が今の正本・DuckDB・成果物と整合するか（安価な検査だけ）。"""
    if not isinstance(record, dict):
        return False, 'record-missing'
    if record.get('formatVersion') != FORMAT_VERSION:
        return False, 'record-format'
    if record.get('activated') is not True:
        return False, 'not-activated'
    if record.get('sourceDataVersion') != source_version:
        return False, 'source-version-mismatch'
    if record.get('duckdbVersion') != duckdb_version:
        return False, 'duckdb-version-mismatch'
    if not Path(artifact).is_file():
        return False, 'artifact-missing'
    if record.get('artifactBytes') != Path(artifact).stat().st_size:
        return False, 'artifact-size-mismatch'
    return True, None


def connect_readonly(artifact, ext):
    duckdb = duckdb_module()
    return duckdb.connect(str(artifact), read_only=True,
                          config={'extension_directory': str(ext)})


REQUIRED = {'post_tags', 'posts', 'tag_counts', 'post_tag_names'}


def check_tables(con):
    rows = con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='main'").fetchall()
    names = {r[0] for r in rows}
    missing = REQUIRED - names
    if missing:
        raise ConvertError('table-missing', '必要な表がありません: ' + ','.join(sorted(missing)))


def sqlite_side(source):
    """正本側の基準値。読み取り専用で開く。"""
    import sqlite3
    c = sqlite3.connect(Path(source).as_uri() + '?mode=ro', uri=True)
    c.execute('PRAGMA query_only=ON')
    c.row_factory = sqlite3.Row
    out = {}
    out['rows'] = {t: c.execute(f'SELECT count(*) FROM {t}').fetchone()[0] for t in REQUIRED}
    out['eligible'] = c.execute(f'SELECT count(*) FROM posts WHERE {ELIGIBLE}').fetchone()[0]
    ids = {}
    for name in ('blue_hair', 'long_hair', '1girl', 'solo', 'cafe', 'lingerie'):
        r = c.execute('SELECT id FROM post_tag_names WHERE name=?', [name]).fetchone()
        ids[name] = r[0] if r else None
    out['ids'] = ids
    out['counts'] = {
        'blue_hair+long_hair': c.execute(
            'SELECT count(*) FROM post_tags a JOIN post_tags b ON b.post_id=a.post_id AND b.tag_id=? '
            'JOIN posts p ON p.id=a.post_id WHERE a.tag_id=? AND p.is_deleted=0 AND p.is_pending=0 AND p.is_banned=0',
            [ids['long_hair'], ids['blue_hair']]).fetchone()[0],
        '1girl+solo+long_hair': c.execute(
            'SELECT count(*) FROM post_tags a '
            'JOIN post_tags b ON b.post_id=a.post_id AND b.tag_id=? '
            'JOIN post_tags c2 ON c2.post_id=a.post_id AND c2.tag_id=? '
            'JOIN posts p ON p.id=a.post_id '
            'WHERE a.tag_id=? AND p.is_deleted=0 AND p.is_pending=0 AND p.is_banned=0',
            [ids['solo'], ids['1girl'], ids['long_hair']]).fetchone()[0],
    }
    out['related'] = {}
    for anchor in RELATED_ANCHORS:
        tid = ids[anchor]
        out['related'][anchor] = c.execute(
            '''WITH base AS (SELECT pt.post_id FROM post_tags pt JOIN posts p ON p.id=pt.post_id
                              WHERE pt.tag_id=? AND p.is_deleted=0 AND p.is_pending=0 AND p.is_banned=0),
                     co AS (SELECT pt.tag_id, count(*) AS n FROM post_tags pt JOIN base ON base.post_id=pt.post_id GROUP BY pt.tag_id)
                SELECT names.name, co.n, counts.count
                FROM co JOIN tag_counts counts ON counts.tag_id=co.tag_id
                        JOIN post_tag_names names ON names.id=co.tag_id
                WHERE counts.count>0 AND co.tag_id!=?''', [tid, tid]).fetchall()
    c.close()
    return out


def wiki_meta_names(config):
    import sqlite3
    p = Path(config['wikiDatabase']).resolve()
    c = sqlite3.connect(p.as_uri() + '?mode=ro', uri=True)
    c.execute('PRAGMA query_only=ON')
    names = {r[0] for r in c.execute('SELECT name FROM tag_data WHERE category=5')}
    c.close()
    return names


def filter_top(rows, exclusions, meta_names, limit=10):
    """(name, n, count) の候補に除外を当て、rank_squared 順に上位を返す（SQLite 経路と同じ規則）。"""
    out = []
    for name, n, cnt in rows:
        if name in exclusions or name in meta_names:
            continue
        out.append((name, n, cnt))
    out.sort(key=lambda r: (-(1.0 * r[1] * r[1] / r[2]), -r[2], r[0]))
    return out[:limit]


def duck_side(con, ids, exclusions, meta_names):
    out = {}
    out['rows'] = {t: con.execute(f'SELECT count(*) FROM {t}').fetchone()[0] for t in REQUIRED}
    out['eligible'] = con.execute(f'SELECT count(*) FROM posts WHERE {ELIGIBLE}').fetchone()[0]
    out['counts'] = {
        'blue_hair+long_hair': con.execute(
            'SELECT count(*) FROM post_tags a JOIN post_tags b ON b.post_id=a.post_id AND b.tag_id=? '
            'JOIN posts p ON p.id=a.post_id WHERE a.tag_id=? AND p.is_deleted=0 AND p.is_pending=0 AND p.is_banned=0',
            [ids['long_hair'], ids['blue_hair']]).fetchone()[0],
        '1girl+solo+long_hair': con.execute(
            'SELECT count(*) FROM post_tags a '
            'JOIN post_tags b ON b.post_id=a.post_id AND b.tag_id=? '
            'JOIN post_tags c2 ON c2.post_id=a.post_id AND c2.tag_id=? '
            'JOIN posts p ON p.id=a.post_id '
            'WHERE a.tag_id=? AND p.is_deleted=0 AND p.is_pending=0 AND p.is_banned=0',
            [ids['solo'], ids['1girl'], ids['long_hair']]).fetchone()[0],
    }
    out['related'] = {}
    for anchor in RELATED_ANCHORS:
        tid = ids[anchor]
        rows = con.execute(
            '''WITH base AS (SELECT post_id FROM post_tags WHERE tag_id=?
                             AND post_id IN (SELECT id FROM posts WHERE is_deleted=0 AND is_pending=0 AND is_banned=0)),
                    co AS (SELECT tag_id, count(*) AS n FROM post_tags JOIN base USING (post_id) GROUP BY tag_id)
               SELECT nm.name, co.n, tc.count
               FROM co JOIN tag_counts tc ON tc.tag_id=co.tag_id
                       JOIN post_tag_names nm ON nm.id=co.tag_id
               WHERE tc.count>0 AND co.tag_id<>?''', [tid, tid]).fetchall()
        out['related'][anchor] = rows
    return out


def compare(src, duck, exclusions, meta_names):
    problems = []
    for t in REQUIRED:
        if src['rows'][t] != duck['rows'][t]:
            problems.append(f'rows {t}: source={src["rows"][t]} duckdb={duck["rows"][t]}')
    if src['eligible'] != duck['eligible']:
        problems.append(f'eligible: source={src["eligible"]} duckdb={duck["eligible"]}')
    # 合否は「正本側の値 == 派生側の値」だけで判定する。固定件数は合否に使わない。
    for key in src['counts']:
        if src['counts'][key] != duck['counts'][key]:
            problems.append(f'count {key}: source={src["counts"][key]} duckdb={duck["counts"][key]}')
    for anchor in RELATED_ANCHORS:
        s_top = filter_top(src['related'][anchor], exclusions, meta_names, 10)
        d_top = filter_top(duck['related'][anchor], exclusions, meta_names, 10)
        if [(n, v) for n, v, _ in s_top] != [(n, v) for n, v, _ in d_top]:
            problems.append(f'related {anchor} top10 mismatch: source={[(n, v) for n, v, _ in s_top]} '
                            f'duckdb={[(n, v) for n, v, _ in d_top]}')
    return problems


def reference_warnings(src, duck):
    """現行スナップショットの基準値との差を参考表示する。合否には使わない。"""
    warnings = []
    for key, expected in EXPECTED_COUNTS.items():
        for side_name, side in (('source', src), ('duckdb', duck)):
            got = side['counts'][key]
            if got != expected:
                warnings.append(f'参考: count {key}（{side_name}）は現行スナップショットの基準値 '
                                f'{expected:,} と異なる（{got:,}）')
    return warnings


def _write_json_atomic(path, value):
    """完全に書いてから置換する（途中の記録が残らない）。"""
    path = Path(path)
    tmp = path.with_name(path.name + f'.tmp-{os.getpid()}')
    with tmp.open('w', encoding='utf-8', newline='\n') as f:
        f.write(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def _remove_tree(path, strict=True):
    """一時フォルダを削除し、残っていないことを確認する。"""
    shutil.rmtree(path, ignore_errors=True)
    if Path(path).exists():
        if strict:
            raise ConvertError('temp-leftover', f'一時フォルダを削除できません: {path}')
        return False
    return True


def sql_string(value):
    """SQL文字列リテラルへ埋め込める形にする（引用符だけ二重化）。

    SQLite側のsqlite_scanと同じ水準。DuckDBの標準文字列はバックスラッシュを
    解釈しないため、Windowsパスはそのままでよい。
    """
    return str(value).replace("'", "''")


def _lock_handle(handle):
    """OSの排他ロックを試す。取得できたら True。"""
    try:
        handle.seek(0)
        if os.name == 'nt':
            import msvcrt
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    return True


def _unlock_handle(handle):
    try:
        handle.seek(0)
        if os.name == 'nt':
            import msvcrt
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    except OSError:
        pass


def lock_records(handle):
    """ロックファイルに残っている実行記録（古い順）。"""
    try:
        handle.seek(0)
        raw = handle.read().decode('utf-8', 'replace')
    except OSError:
        return []
    out = []
    for line in raw.splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict):
            out.append(value)
    return out


def acquire_lock(path):
    """変換の排他ロックを取る。取れなければ ConvertError で即座に止まる。

    ロックファイル自体は残すが、ロックはOSがプロセス終了時に解放する。そのため
    「残骸ロック」は、開き直して排他が取れるかどうかで判定できる（取れた＝先行の
    変換は存在しない）。PIDの生存確認はしない（PID再利用と、Windowsでのos.killの
    危険を避ける）。ファイルに残る記録は診断用で、判定には使わない。
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(path, 'a+b')
    try:
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(LOCK_HEADER)
            handle.flush()
        previous = lock_records(handle)
        if not _lock_handle(handle):
            raise ConvertError('conversion-running',
                               '別の変換が実行中です（' + str(path) + '）。先行の変換の終了を待ってから'
                               '再実行してください。作業ファイルは消していません。')
        record = {'pid': os.getpid(), 'startedAt': now()}
        handle.seek(0, os.SEEK_END)
        handle.write((json.dumps(record, ensure_ascii=False) + '\n').encode('utf-8'))
        handle.flush()
        os.fsync(handle.fileno())
        return handle, previous
    except BaseException:
        handle.close()
        raise


def convert(root, config, activate=True, log=print):
    p = paths(root, config)
    handle, previous = acquire_lock(p['lock'])
    try:
        if previous:
            last = previous[-1]
            log(f'残っていた変換ロックを引き継ぎました（前回 pid={last.get("pid")} / '
                f'{last.get("startedAt")}）。先行プロセスは終了しています。')
        return _convert(root, config, p, activate=activate, log=log)
    finally:
        _unlock_handle(handle)
        handle.close()


def _convert(root, config, p, activate=True, log=print):
    duckdb = duckdb_module()
    source = p['source']
    if not source.is_file():
        raise ConvertError('database-missing', '正本の投稿DBがありません。')

    # 正本の照合済みデータ版
    import localdb
    manifest = localdb.verified_identity(source)
    source_version = manifest['dataVersion']

    p['ext'].mkdir(parents=True, exist_ok=True)
    tmp_dir = p['root'] / '.duckdb_build'
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir, ignore_errors=True)
    tmp_dir.mkdir(parents=True)
    tmp_artifact = tmp_dir / DUCKDB_FILENAME
    started = time.perf_counter()
    t = {}

    log(f'正本: {source}')
    log(f'データ版: {source_version}')
    log(f'DuckDB: {duckdb.__version__} / 変換ツール: {CONVERTER_VERSION}')
    log(f'一時領域: {tmp_dir}')

    placed_path = None
    try:
        con = None
        try:
            con = duckdb.connect(str(tmp_artifact), config={'extension_directory': str(p['ext']),
                                                           'temp_directory': str(tmp_dir / 'spill')})
            t0 = time.perf_counter()
            con.execute('INSTALL sqlite')
            con.execute('LOAD sqlite')
            t['extensions'] = round(time.perf_counter() - t0, 2)

            t0 = time.perf_counter()
            for name, ddl in TABLES.items():
                con.execute(f'CREATE OR REPLACE TABLE {name}({ddl})')
                parquet = tmp_dir / f'{name}.parquet'
                con.execute(f"COPY ({EXTRACT[name].format(src=sql_string(source))}) "
                            f"TO '{sql_string(parquet)}' (FORMAT PARQUET, COMPRESSION zstd)")
                con.execute(f"INSERT INTO {name} SELECT * FROM read_parquet('{sql_string(parquet)}')")
                log(f'  {name}: {con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]:,} 行')
            con.execute('CHECKPOINT')
            t['build'] = round(time.perf_counter() - t0, 2)

            t0 = time.perf_counter()
            check_tables(con)
            ids = {}
            for nm in ('blue_hair', 'long_hair', '1girl', 'solo', 'cafe', 'lingerie'):
                row = con.execute('SELECT id FROM post_tag_names WHERE name=?', [nm]).fetchone()
                ids[nm] = row[0] if row else None
            exclusions = list(config['ranking']['excludedTags'])
            meta_names = wiki_meta_names(config)
            src = sqlite_side(source)
            duck = duck_side(con, ids, exclusions, meta_names)
            problems = compare(src, duck, exclusions, meta_names)
            warnings = reference_warnings(src, duck)
            t['verify'] = round(time.perf_counter() - t0, 2)
            if problems:
                raise ConvertError('verify-failed', '検査に失敗しました: ' + ' / '.join(problems[:5]))
            log('  検査: 行数・対象件数・基準集計・related 上位10件 が正本側と一致')
            for w in warnings:
                log('  ' + w)
        finally:
            # 成功・失敗どちらの経路でも接続を閉じる
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass

        t0 = time.perf_counter()
        artifact_sha = sha256_file(tmp_artifact)
        bytes_ = tmp_artifact.stat().st_size
        t['hash'] = round(time.perf_counter() - t0, 2)

        gen_name = generation_name(artifact_sha)
        gen_path = p['root'] / gen_name
        record = {
            'formatVersion': FORMAT_VERSION,
            'datasetId': manifest.get('datasetId'),
            'sourceDataVersion': source_version,
            'duckdbVersion': duckdb.__version__,
            'converterVersion': CONVERTER_VERSION,
            'rows': duck['rows'],
            'eligiblePosts': duck['eligible'],
            'artifact': gen_name,
            'artifactBytes': bytes_,
            'artifactSha256': artifact_sha,
            'convertedAt': now(),
            'activated': bool(activate),
        }

        # 成果物は世代別名で先に配置し、記録の切替は最後に原子的に行う。
        # 切替の前に止まっても、現行の記録と成果物の対は無傷で残る。
        t0 = time.perf_counter()
        if gen_path.is_file() and sha256_file(gen_path) == artifact_sha:
            # 同じ内容の世代が既にある場合は置き換えない（一時側を捨てる）
            tmp_artifact.unlink()
        else:
            os.replace(tmp_artifact, gen_path)
            placed_path = gen_path
        if activate:
            # 有効化の直前に、正本が変換開始時点から変わっていないか再確認する
            manifest_now = localdb.verified_identity(source)
            if manifest_now['dataVersion'] != source_version:
                raise ConvertError('source-changed',
                                   '変換中に正本が更新されました。有効化せずに中止します。')
            previous = read_record(p['record'])
            if previous is not None:
                _write_json_atomic(p['retained'], previous)
            _write_json_atomic(p['record'], {**record, 'activated': True, 'state': 'active'})
            keep = {gen_name}
            retained = read_record(p['retained'])
            if retained and retained.get('artifact'):
                keep.add(retained['artifact'])
            cleanup_generations(p['root'], keep)
        t['activate'] = round(time.perf_counter() - t0, 2)

        if p['failure'].exists():
            p['failure'].unlink()
        _remove_tree(tmp_dir)
        t['total'] = round(time.perf_counter() - started, 2)
        log(f'有効化: {"済み" if activate else "無効（--no-activate）"}')
        log(f'成果物: {gen_path} {bytes_:,} bytes sha256={artifact_sha}')
        log('時間: ' + ', '.join(f'{k}={v}s' for k, v in t.items()))
        return {'record': record, 'recordPath': str(p['record']), 'timings': t,
                'artifactPath': str(gen_path), 'duckdbFile': duckdb.__file__,
                'warnings': warnings}
    except BaseException as e:
        if placed_path is not None:
            # 配置したが記録から参照されていない世代ファイルは片付ける。
            # 現行の記録と成果物の対には触れていない。
            try:
                cur = read_record(p['record'])
                if not cur or cur.get('artifact') != placed_path.name:
                    placed_path.unlink(missing_ok=True)
            except Exception:
                pass
        temp_removed = _remove_tree(tmp_dir, strict=False)
        failure = {'failedAt': now(), 'converterVersion': CONVERTER_VERSION,
                   'duckdbVersion': getattr(duckdb, '__version__', None),
                   'sourceDataVersion': source_version,
                   'code': getattr(e, 'code', 'conversion-failed'),
                   'message': str(e)[:2000],
                   'switchStarted': False,
                   'tempRemoved': temp_removed}
        try:
            p['failure'].write_text(json.dumps(failure, ensure_ascii=False, indent=2) + '\n',
                                    encoding='utf-8')
        except OSError:
            pass
        raise


def verify_only(root, config, log=print):
    duckdb = duckdb_module()
    p = paths(root, config)
    import localdb
    manifest = localdb.verified_identity(p['source'])
    record = read_record(p['record'])
    artifact = resolve_artifact(p['root'], record)
    if artifact is None:
        raise ConvertError('record-invalid', '変換記録が使えません: artifact-name-invalid')
    ok, why = record_valid(record, manifest['dataVersion'], duckdb.__version__, artifact)
    if not ok:
        raise ConvertError('record-invalid', f'変換記録が使えません: {why}')
    con = connect_readonly(artifact, p['ext'])
    try:
        check_tables(con)
    finally:
        con.close()
    actual = sha256_file(artifact)
    if actual != record['artifactSha256']:
        raise ConvertError('artifact-hash-mismatch', '成果物のハッシュが記録と違います。')
    log(f'検査OK: データ版 {record["sourceDataVersion"]} / DuckDB {record["duckdbVersion"]} / '
        f'成果物 {record["artifactBytes"]:,} bytes')
    return {'record': record, 'sha256': actual}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--config', default=str(Path(__file__).resolve().parent / 'search_config.json'))
    ap.add_argument('--root', default=str(Path(__file__).resolve().parent))
    ap.add_argument('--verify-only', action='store_true', help='既存の派生と記録を検査するだけ')
    ap.add_argument('--no-activate', action='store_true', help='組むが有効化しない')
    args = ap.parse_args(argv)
    sys.stdout.reconfigure(encoding='utf-8', newline='\n')
    import localdb
    config = localdb.load_config(args.config)
    try:
        if args.verify_only:
            result = verify_only(args.root, config)
        else:
            result = convert(args.root, config, activate=not args.no_activate)
    except (ConvertError, localdb.LocalError) as e:
        print(json.dumps({'ok': False, 'code': getattr(e, 'code', 'error'), 'message': str(e)},
                         ensure_ascii=False))
        return 1
    print(json.dumps({'ok': True, **{k: v for k, v in result.items() if k != 'record'}},
                     ensure_ascii=False))
    return 0


if __name__ == '__main__':
    sys.exit(main())
