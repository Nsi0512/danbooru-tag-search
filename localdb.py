"""Storage/version contracts. Search connections are strictly read-only."""
from __future__ import annotations
import contextlib
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
import functools
import platform
import uuid
from datetime import datetime, timezone

ENGINE_VERSION = "2.0.0"
RESPONSE_VERSION = 1
CATEGORIES = (0, 1, 3, 4, 5)
WIKI_COLUMNS = [("tag_name", "TEXT", 1), ("category", "INTEGER", 0), ("description", "TEXT", 0)]
BASE_CONFIG = {
    "wikiDatabase": "danbooru_wiki.db", "postsDatabase": "danbooru_posts.db",
    "pythonExecutable": "python", "timeoutSeconds": 20, "maxResults": 50,
    "maxOutputBytes": 65536, "maxDescriptionChars": 8000, "staleDays": 14,
    "ranking": {"version": 1, "metric": "binary-cosine", "excludedTags": [],
                "excludeMeta": True, "approval": "pending-review"},
}

class LocalError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code

@contextlib.contextmanager
def database(*args,**kwargs):
    """sqlite3.Connection's own context manager commits but does not close."""
    connection=sqlite3.connect(*args,**kwargs)
    try:
        with connection:
            yield connection
    finally:
        connection.close()

def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

@functools.lru_cache(maxsize=1)
def engine_revision():
    root=Path(__file__).resolve().parent
    h=hashlib.sha256()
    for name in ['localdb.py','search_core.py','search_wiki.py','tag_metadata.py','post_index.py','post_duckdb.py']:
        h.update(name.encode());h.update((root/name).read_bytes())
    return h.hexdigest()

def digest(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()

def snapshot_database(source, destination):
    """Take a consistent SQLite backup even when a reader still has source open."""
    source, destination = Path(source).resolve(), Path(destination).resolve()
    with database(source.as_uri()+'?mode=ro',uri=True) as src, database(destination) as dst:
        src.backup(dst)

def publish_candidate(candidate, target, *, timeout=10):
    """Caller holds update_lock. Validate, retain the previous DB, then replace."""
    candidate, target = Path(candidate).resolve(), Path(target).resolve()
    require_closed_journal(candidate)
    with database(candidate.as_uri()+'?mode=ro',uri=True) as c:
        check_wiki_schema(c)
        if c.execute('PRAGMA quick_check').fetchone()[0]!='ok':
            raise LocalError('integrity-failed','候補DBの整合検査に失敗しました。')
    retained=None
    if target.exists():
        folder=target.parent/'retained-databases';folder.mkdir(exist_ok=True)
        retained=folder/(target.stem+'.'+uuid.uuid4().hex+'.db')
        snapshot_database(target,retained)
        old=read_manifest(target) if manifest_path(target).exists() else {}
        seal(retained,old.get('datasetId','danbooru-wiki'),parts=old.get('parts',{}),source={'kind':'retained-before-full-rebuild','original':str(target),'previousSource':old.get('source',{})})
    deadline=time.monotonic()+timeout
    while True:
        try:
            os.replace(candidate,target)
            return str(retained) if retained else None
        except PermissionError as e:
            if time.monotonic()>=deadline:
                raise LocalError('publish-busy','読取りの終了を待ちましたが切替できません。旧版と候補を保持しました。') from e
            time.sleep(.2)

def atomic_json(path, value):
    path = Path(path)
    temp = path.with_name(path.name + f".tmp-{os.getpid()}")
    with temp.open("w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(value, ensure_ascii=False, indent=2) + "\n")
        f.flush()
        os.fsync(f.fileno())
    deadline=time.monotonic()+5
    while True:
        try:
            os.replace(temp,path)
            break
        except PermissionError:
            # Windows readers may briefly hold the destination without delete sharing.
            if time.monotonic()>=deadline:raise
            time.sleep(.05)

def load_config(config_path=None):
    file = Path(config_path).resolve() if config_path else Path(__file__).resolve().parent / "search_config.json"
    config = json.loads(json.dumps(BASE_CONFIG))
    if file.exists():
        try:
            supplied = json.loads(file.read_text(encoding="utf-8-sig"))
        except (OSError, ValueError) as e:
            raise LocalError("config-invalid", "検索設定を読み取れません。") from e
        if not isinstance(supplied, dict) or set(supplied) - set(BASE_CONFIG):
            raise LocalError("config-invalid", "未知の設定キーがあります。")
        config.update(supplied)
    elif config_path:
        raise LocalError("config-missing", "指定された検索設定がありません。")
    for key, low, high in [("timeoutSeconds", 1, 300), ("maxResults", 1, 100), ("maxOutputBytes", 1024, 1048576), ("maxDescriptionChars", 1, 32000), ("staleDays", 1, 3650)]:
        if type(config[key]) is not int or not low <= config[key] <= high:
            raise LocalError("config-invalid", f"{key}が範囲外です。")
    for key in ["wikiDatabase", "postsDatabase"]:
        if not isinstance(config[key], str) or not config[key]:
            raise LocalError("config-invalid", f"{key}はパスです。")
        p = Path(config[key])
        config[key] = str((file.parent / p).resolve() if not p.is_absolute() else p.resolve())
    if not isinstance(config['pythonExecutable'],str) or not config['pythonExecutable'].strip():
        raise LocalError('config-invalid','pythonExecutableは空でない実行パスです。')
    r = config["ranking"]
    if not isinstance(r, dict) or set(r) != set(BASE_CONFIG["ranking"]) or r["metric"] != "binary-cosine" or type(r["version"]) is not int or r["version"] < 1 or type(r["excludeMeta"]) is not bool or r["approval"] not in ["pending-review", "approved"] or not isinstance(r["excludedTags"], list) or any(not isinstance(x, str) or not x for x in r["excludedTags"]):
        raise LocalError("config-invalid", "ランキング設定が不正です。")
    config["rankingVersion"] = hashlib.sha256(canonical(r).encode()).hexdigest()
    return config

def stat_id(path):
    s = Path(path).stat()
    return {"size": s.st_size, "mtimeNs": s.st_mtime_ns}

def manifest_path(path):
    return Path(str(path) + ".manifest.json")

def receipt_path(path):
    return Path(str(path) + ".verified.json")

def receipt_binding(path):
    return {'path':str(Path(path).resolve()),'host':hashlib.sha256(platform.node().encode()).hexdigest()}

def require_closed_journal(path):
    for suffix in ('-wal','-journal'):
        side=Path(str(path)+suffix)
        if side.exists() and side.stat().st_size:
            raise LocalError('database-not-sealed','未確定または未checkpointのジャーナルがあります。')

def read_manifest(path):
    try:
        m = json.loads(manifest_path(path).read_text(encoding="utf-8"))
        if not isinstance(m,dict) or m.get("formatVersion") != 1 or not isinstance(m.get('sha256'),str) or len(m['sha256'])!=64 or m.get('dataVersion')!='sha256:'+m['sha256'] or type(m.get('bytes')) is not int or not isinstance(m.get('parts'),dict) or any(not isinstance(v,dict) for v in m['parts'].values()) or not isinstance(m.get('datasetId'),str):
            raise ValueError()
        return m
    except (ValueError, OSError, TypeError) as e:
        raise LocalError("dataset-unverified", "データ版のmanifestがありません。公開または複製照合を行ってください。") from e

def accept_copy(path):
    """Hash an explicitly received database, then write its local verification receipt."""
    path = Path(path)
    require_closed_journal(path)
    m = read_manifest(path)
    before = stat_id(path)
    if before["size"] != m["bytes"] or digest(path) != m["sha256"] or stat_id(path) != before:
        raise LocalError("copy-mismatch", "DB内容と公開manifestが一致しません。")
    atomic_json(receipt_path(path), {"formatVersion": 1, "sha256": m["sha256"], "manifestSha256": digest(manifest_path(path)), **before, **receipt_binding(path),"verifiedAt": now()})
    return m

def seal(path, dataset_id, *, parts=None, source=None):
    """Publish only after SQLite is closed, under an exclusive update lock."""
    path = Path(path).resolve()
    require_closed_journal(path)
    before = stat_id(path)
    h = digest(path)
    if stat_id(path) != before:
        raise LocalError("database-changed", "公開検査中にDBが変更されました。")
    with database(path.as_uri() + "?mode=ro", uri=True) as c:
        schema = c.execute("PRAGMA user_version").fetchone()[0]
    m = {"formatVersion": 1, "datasetId": dataset_id, "dataVersion": "sha256:" + h, "sha256": h,
         "bytes": before["size"], "schemaVersion": schema, "publishedAt": now(),
         "parts": parts or {}, "source": source or {}}
    atomic_json(manifest_path(path), m)
    accept_copy(path)
    return m

def verified_identity(path):
    m = read_manifest(path)
    try:
        r = json.loads(receipt_path(path).read_text(encoding="utf-8"))
        if r["sha256"] != m["sha256"] or r["manifestSha256"] != digest(manifest_path(path)) or any(r.get(k) != v for k, v in {**stat_id(path),**receipt_binding(path)}.items()):
            raise ValueError()
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise LocalError("dataset-unverified", "DBが変更されたか、複製後の内容照合が未実施です。") from e
    return m

@contextlib.contextmanager
def readonly(path, timeout=20, *, verified=True):
    path = Path(path).resolve()
    if not path.is_file():
        raise LocalError("database-missing", "検索対象DBが未導入です。")
    require_closed_journal(path)
    if Path(str(path) + ".update.lock").exists():
        raise LocalError("update-in-progress", "対象DBは更新中です。")
    before = stat_id(path)
    m = verified_identity(path) if verified else None
    deadline = time.monotonic() + timeout
    c = None
    try:
        c = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=min(timeout, 5))
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA query_only=ON")
        c.set_progress_handler(lambda: int(time.monotonic() >= deadline), 10000)
        c.execute("BEGIN")
        c.execute("SELECT count(*) FROM sqlite_master").fetchone()
        yield c, m
        if stat_id(path) != before or Path(str(path) + ".update.lock").exists():
            raise LocalError("database-changed", "検索中にデータ版が変わりました。")
    except sqlite3.Error as e:
        code = "query-timeout" if time.monotonic() >= deadline else "database-unreadable"
        raise LocalError(code, "検索を完了できませんでした。DB状態と期限を確認してください。") from e
    finally:
        if c:
            c.close()

def check_wiki_schema(c):
    tables = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    columns = [(r[1], r[2].upper(), r[5]) for r in c.execute("PRAGMA table_info(wiki_data)")]
    version = c.execute("PRAGMA user_version").fetchone()[0]
    if columns != WIKI_COLUMNS or version not in (0, 2):
        raise LocalError("schema-mismatch", "対応していないWiki DB構造です。")
    allowed = {"wiki_data"} if version == 0 else {"wiki_data", "tag_data", "tag_aliases", "tag_implications", "wiki_links", "wiki_source", "dataset_state"}
    if tables != allowed:
        raise LocalError("schema-mismatch", "未認識または不足したテーブルがあります。")
    if version==2:
        expected={
            'tag_data':['id','name','category','is_deprecated','post_count','updated_at','fetched_at'],
            'tag_aliases':['id','antecedent_name','consequent_name','status','updated_at','fetched_at'],
            'tag_implications':['id','antecedent_name','consequent_name','status','updated_at','fetched_at'],
            'wiki_links':['source','target'],'wiki_source':['id','title','updated_at','is_deleted'],
            'dataset_state':['name','state_json']}
        for table,names in expected.items():
            if [r[1] for r in c.execute('PRAGMA table_info('+table+')')]!=names:
                raise LocalError('schema-mismatch','追加テーブルの列が不一致です。')
    return version

@contextlib.contextmanager
def update_lock(path):
    lock = Path(str(Path(path).resolve()) + ".update.lock")
    try:
        fd = os.open(lock, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError as e:
        raise LocalError("update-busy", "更新ロックが存在します。所有者と結果を確認してください。") from e
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump({"pid": os.getpid(), "startedAt": now()}, f)
        yield
    finally:
        lock.unlink(missing_ok=True)

def envelope(config, manifests, request, result, capabilities):
    return {"responseVersion": RESPONSE_VERSION, "engineVersion": ENGINE_VERSION,
            "engineRevision":engine_revision(),
            "querySettingsVersion":hashlib.sha256(canonical({k:config[k] for k in ['maxResults','maxOutputBytes','maxDescriptionChars','staleDays','timeoutSeconds']}).encode()).hexdigest(),
            "rankingVersion": config["rankingVersion"], "datasets": manifests,
            "request": request, "capabilities": capabilities, **result}

def bounded(value, config):
    if len(canonical(value).encode()) > config["maxOutputBytes"]:
        raise LocalError("response-too-large", "返却上限を超えます。件数または説明文の長さを減らしてください。")
    return value
