#!/usr/bin/env python3
"""Danbooru Wiki 検索 DB のビルダー（全件再構築 / 差分更新）。

取得方式の選択と根拠は REPORT.md、運用手順と終了コードは README.md、
差分更新モードの使い方と割り切りは README_UPDATE.md を参照。
"""

from __future__ import annotations

import argparse
import email.utils
import json
import math
import os
import random
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from localdb import LocalError

VERSION = "2.0.0"

DEFAULT_API_BASE = "https://danbooru.donmai.us"
DEFAULT_CONTACT = "unset"
USER_AGENT_TEMPLATE = "danbooru-wiki-db-builder/{version} (contact: {contact})"

# 礼儀の下限。これ未満を許すと「同時接続 1・0.35 秒間隔」の約束を CLI から破れてしまう。
MIN_INTERVAL_FLOOR = 0.35
DEFAULT_MIN_INTERVAL = 0.35
DEFAULT_PAGE_LIMIT = 1000
MAX_PAGE_LIMIT = 1000
DEFAULT_MAX_PAGES = 20000
DEFAULT_EXPECTED_TOTAL = 129105
DEFAULT_WIKI_ORDER = "title"
DEFAULT_TAG_ORDER = "name"
DEFAULT_MAX_RETRIES = 5
DEFAULT_BACKOFF = 2.0
DEFAULT_MAX_BACKOFF = 60.0
DEFAULT_TIMEOUT = 60.0
# サーバが指定した Retry-After の待機上限（秒）。超えたら待たずに打ち切る。
# 判定は呼出し元（HttpClient.get_json）が行う。recheck_posts.RETRY_AFTER_LIMIT と
# 同じ値・同じ意味で、片方だけ変えない（同梱テストが一致を検査する）。
RETRY_AFTER_LIMIT = 1800.0
DEFAULT_SAMPLE_CHECK = 20

# general(0) はスイープしない。スイープし終えた 1/3/4/5 のどれでもないタグは
# general とみなす（全タグの大半が general で、そこまで辿ると数千リクエストになる）。
CATEGORY_SWEEP_ORDER = (5, 3, 1, 4)
VALID_CATEGORIES = (0, 1, 3, 4, 5)
# 2025-07 時点の旧 DB の分布。合否判定ではなく、偏りに気づくための目安。
EXPECTED_DISTRIBUTION = {0: 29504, 1: 53142, 3: 8723, 4: 37309, 5: 427}

WIKI_PATH = "/wiki_pages.json"
TAG_PATH = "/tags.json"
STATE_VERSION = 1

# ---------------------------------------------------------------------------
# 差分更新モード
# ---------------------------------------------------------------------------

MODE_FULL = "full"
MODE_INCREMENTAL = "incremental"
MODES = (MODE_FULL, MODE_INCREMENTAL)

WATERMARK_VERSION = 1
# 透かしは DB の隣に置く。作業ディレクトリ側に置くと「DB だけ別の場所へ持って行く」
# 運用で透かしが置き去りになり、更新の取りこぼしに直結するため。
WATERMARK_SUFFIX = ".watermark.json"
INCREMENTAL_CHECKPOINT_DIR = "incremental"

WIKI_ONLY_FULL = "title,body"
WIKI_ONLY_INCREMENTAL = "title,body,updated_at"
# Danbooru の検索パーサは search[<属性>]=>値 の形の範囲指定を受ける、という想定。
# ここが実 API と食い違っても、取得後のクライアント側選別で正しさは保たれる
# （サーバ側の絞り込みは転送量を減らすためだけの最適化）。書式が違って 400 になる
# 場合に備えて、パラメータ名だけは --since-param で差し替えられるようにしている。
DEFAULT_SINCE_PARAM = "search[updated_at]"
# 変更ページ 1 件ごとに tags を 1 回照会する。数千件を超えると全件再構築より
# 高くつくので、そこは打ち切って全件再構築を促す。
DEFAULT_MAX_CHANGES = 2000

EXPECTED_COLUMNS = (
    ("tag_name", "TEXT", 1),
    ("category", "INTEGER", 0),
    ("description", "TEXT", 0),
)
CREATE_TABLE_SQL = (
    "CREATE TABLE wiki_data(tag_name TEXT PRIMARY KEY, category INTEGER, description TEXT)"
)


class FatalError(Exception):
    """これ以上続けても正しい DB にならない状態。"""


class FetchError(Exception):
    """再試行を使い切った、または再試行しても無駄な HTTP 応答。"""

    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


# ---------------------------------------------------------------------------
# DText -> 平文
# ---------------------------------------------------------------------------

_DTEXT_COMMENT = re.compile(r"\[!--.*?--\]", re.S)
_DTEXT_EMBED = re.compile(r"\{\{.*?\}\}", re.S)
_DTEXT_URL_WITH_TEXT = re.compile(r"\[url=[^\[\]]*\](.*?)\[/url\]", re.S | re.I)
_DTEXT_URL_BARE = re.compile(r"\[url\](.*?)\[/url\]", re.S | re.I)
_DTEXT_WIKI_LINK = re.compile(r"\[\[([^\[\]|]*)(?:\|([^\[\]]*))?\]\]")
_DTEXT_INLINE_TAGS = (
    "b|i|u|s|sup|sub|small|big|spoiler|quote|code|math|tn|table|tbody|thead"
    "|tr|td|th|expand|section|color|size|nodtext|list"
)
_DTEXT_INLINE = re.compile(r"\[/?(?:" + _DTEXT_INLINE_TAGS + r")(?:=[^\[\]]*)?\]", re.I)
_DTEXT_HEADER = re.compile(r"^[ \t]*h[1-6]\.[ \t]*", re.M)
_DTEXT_LIST = re.compile(r"^[ \t]*[*#]+[ \t]+", re.M)
_DTEXT_WHITESPACE = re.compile(r"\s+")

# &amp; を最後に置く。先に置くと "&amp;lt;" が "&lt;" に化けて二重変換になる。
_HTML_ENTITIES = (
    ("&nbsp;", " "),
    ("&lt;", "<"),
    ("&gt;", ">"),
    ("&quot;", '"'),
    ("&#39;", "'"),
    ("&amp;", "&"),
)


def _replace_wiki_link(match):
    # 仕様は「リンク先タグ名の平文として残す」。表示文字ではなくリンク先を使う。
    return (match.group(1) or "").strip()


def dtext_to_plain(text):
    """DText を 1 行の平文にする。"""
    if text is None:
        return ""
    value = str(text)
    if not value:
        return ""
    value = _DTEXT_COMMENT.sub(" ", value)
    value = _DTEXT_EMBED.sub(" ", value)
    value = _DTEXT_URL_WITH_TEXT.sub(r"\1", value)
    value = _DTEXT_URL_BARE.sub(r"\1", value)
    value = _DTEXT_WIKI_LINK.sub(_replace_wiki_link, value)
    value = _DTEXT_INLINE.sub(" ", value)
    value = _DTEXT_HEADER.sub("", value)
    value = _DTEXT_LIST.sub("", value)
    for entity, character in _HTML_ENTITIES:
        value = value.replace(entity, character)
    return _DTEXT_WHITESPACE.sub(" ", value).strip()


# ---------------------------------------------------------------------------
# 時刻
# ---------------------------------------------------------------------------


def format_timestamp(value):
    """UTC の ISO 8601（末尾 Z）にそろえる。透かしの書式を 1 つに固定するため。"""
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def parse_timestamp(value):
    """ISO 8601 を epoch 秒にする。読めなければ None。"""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        # Danbooru の応答は基本オフセット付き。素の日時は UTC とみなす。
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


# ---------------------------------------------------------------------------
# 出力
# ---------------------------------------------------------------------------


class Reporter:
    def __init__(self, stream=None, quiet=False, error_stream=None):
        self.stream = stream or sys.stdout
        self.error_stream = error_stream or sys.stderr
        self.quiet = quiet

    def progress(self, message):
        if not self.quiet:
            print(message, file=self.stream, flush=True)

    def info(self, message):
        print(message, file=self.stream, flush=True)

    def warn(self, message):
        print(message, file=self.error_stream, flush=True)


def progress_line(label, done, total, suffix=""):
    ratio = (done / total * 100.0) if total else 0.0
    return f"[{label}] {done:,} / {total:,} 件 ({ratio:.1f}%){suffix}"


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------


def urllib_transport(url, headers, timeout):
    request = urllib.request.Request(url, headers=headers, method="GET")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read(), response.headers
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read() or b"", exc.headers


def _parse_http_date(value):
    """HTTP-date（RFC 7231 の3形式）を epoch 秒にする。読めなければ None。"""
    try:
        parsed = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        # asctime 形式はタイムゾーンを持たない。HTTP-date の既定は GMT なので UTC とみなす。
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _parse_retry_after(headers, *, reference=None):
    """Retry-After を待機秒にする。秒数形式と HTTP 日付形式の両方を受ける。

    ヘッダの解釈だけを行い、上限（RETRY_AFTER_LIMIT）の適用は呼出し元が行う。
    読めない値は None を返し、呼出し元が通常の backoff を使う。
    """
    if not headers:
        return None
    try:
        raw = headers.get("Retry-After")
    except AttributeError:
        return None
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        seconds = float(text)
    except ValueError:
        seconds = None
    if seconds is not None:
        return max(0.0, seconds) if math.isfinite(seconds) else None
    moment = _parse_http_date(text)
    if moment is None:
        return None
    current = time.time() if reference is None else reference
    return max(0.0, moment - current)


class HttpClient:
    def __init__(
        self,
        base_url,
        user_agent,
        *,
        timeout=DEFAULT_TIMEOUT,
        min_interval=DEFAULT_MIN_INTERVAL,
        max_retries=DEFAULT_MAX_RETRIES,
        backoff=DEFAULT_BACKOFF,
        max_backoff=DEFAULT_MAX_BACKOFF,
        transport=None,
        sleep=time.sleep,
        clock=time.monotonic,
    ):
        self.base_url = base_url.rstrip("/")
        self.headers = {"User-Agent": user_agent, "Accept": "application/json"}
        self.timeout = timeout
        self.min_interval = min_interval
        self.max_retries = max_retries
        self.backoff = backoff
        self.max_backoff = max_backoff
        self.transport = transport or urllib_transport
        self.sleep = sleep
        self.clock = clock
        self._last_start = None
        self.request_count = 0

    def build_url(self, path, params=None):
        url = self.base_url + path
        if params:
            query = urllib.parse.urlencode(
                {key: value for key, value in params.items() if value is not None}
            )
            url = f"{url}?{query}"
        return url

    def _throttle(self):
        now = self.clock()
        if self._last_start is not None:
            wait = self.min_interval - (now - self._last_start)
            if wait > 0:
                self.sleep(wait)
        self._last_start = self.clock()

    def get_json(self, path, params=None):
        url = self.build_url(path, params)
        attempts = self.max_retries + 1
        last_reason = "unknown"
        for attempt in range(1, attempts + 1):
            self._throttle()
            self.request_count += 1
            retry_after = None
            try:
                status, body, headers = self.transport(url, dict(self.headers), self.timeout)
            except Exception as exc:  # ネットワーク層の失敗は再試行対象
                status, body, headers = None, b"", {}
                last_reason = f"{type(exc).__name__}: {exc}"
            if status == 200:
                try:
                    return json.loads(body.decode("utf-8"))
                except (UnicodeDecodeError, ValueError) as exc:
                    last_reason = f"JSON として読めない: {exc}"
            elif status is None:
                pass
            elif status == 429:
                last_reason = "HTTP 429"
                retry_after = _parse_retry_after(headers)
            elif 500 <= status < 600:
                last_reason = f"HTTP {status}"
            else:
                raise FetchError(f"{path}: HTTP {status}", status=status)
            if attempt < attempts:
                if retry_after is not None and retry_after > RETRY_AFTER_LIMIT:
                    # 上限を超える待機はしない。この取得はエラーで終え、次の定期実行に任せる。
                    raise FetchError(f"{path}: サーバ指定の待機 {retry_after:g} 秒が上限 "
                                     f"{RETRY_AFTER_LIMIT:g} 秒を超えたため打ち切りました"
                                     f"（HTTP {status}）", status=status)
                if retry_after is None:
                    delay = min(self.backoff ** (attempt - 1), self.max_backoff)
                else:
                    delay = retry_after
                self.sleep(delay)
        raise FetchError(f"{path}: 再試行 {attempts} 回とも失敗（{last_reason}）")


# ---------------------------------------------------------------------------
# 作業ディレクトリ（チェックポイント）
# ---------------------------------------------------------------------------


def _default_state():
    return {
        "version": STATE_VERSION,
        "wiki": {
            "next_page": 1,
            "rows": 0,
            "offset": 0,
            "scan_done": False,
            "failed_pages": [],
            "complete": False,
        },
        "categories": {
            "index": 0,
            "next_page": 1,
            "rows": 0,
            "offset": 0,
            "scan_done": False,
            "failed_pages": [],
            "complete": False,
        },
        "failures": 0,
        # 差分チェックポイントが「どの透かしを基準に取ったか」。別の基準の取り残しを
        # 混ぜると更新を取りこぼすので、再開可否の判定に使う。
        "since": None,
    }


def _fsync_file(path):
    try:
        with open(path, "rb") as handle:
            os.fsync(handle.fileno())
    except OSError:
        pass


def _fsync_dir(path):
    try:
        descriptor = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        pass
    finally:
        os.close(descriptor)


def replace_atomically(temporary, out_path):
    """一時ファイルを本体へ原子的に差し替える。

    Windows では他プロセスが DB を開いていると置換できない（読み手を壊さないための
    制約）。生の OSError を投げると理由が分からないので、FatalError に包んで
    「誰かが開いている」可能性まで伝える。
    """
    temporary = Path(temporary)
    out_path = Path(out_path)
    try:
        os.replace(temporary, out_path)
    except OSError as exc:
        if temporary.exists():
            temporary.unlink()
        raise FatalError(
            f"{out_path} を差し替えられません（他のプロセスが開いている可能性）: {exc}"
        ) from exc
    _fsync_dir(out_path.parent)


def read_jsonl(path):
    path = Path(path)
    if not path.is_file():
        return
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except ValueError:
                continue


class Workspace:
    """state.json と jsonl のバイト位置で「どこまで確定したか」を持つ。

    jsonl への追記と state 保存の間に落ちても、state の offset まで切り戻せば
    追記分は捨てられ、次回そのページを取り直す。逆順（state を先に書く）だと
    未取得のページを取得済みと誤認する。
    """

    def __init__(self, root):
        self.root = Path(root)
        self.state_file = self.root / "state.json"
        self.wiki_file = self.root / "wiki_pages.jsonl"
        self.category_file = self.root / "categories.jsonl"
        self.failure_file = self.root / "failures.log"
        self.state = _default_state()

    def open(self):
        self.root.mkdir(parents=True, exist_ok=True)
        if self.state_file.is_file():
            try:
                loaded = json.loads(self.state_file.read_text(encoding="utf-8"))
            except ValueError as exc:
                raise FatalError(f"{self.state_file} が壊れています: {exc}") from exc
            if not isinstance(loaded, dict) or loaded.get("version") != STATE_VERSION:
                raise FatalError(
                    f"{self.state_file} の版が想定外です（version={STATE_VERSION} のみ対応）"
                )
            merged = _default_state()
            for section in ("wiki", "categories"):
                if isinstance(loaded.get(section), dict):
                    merged[section].update(loaded[section])
            merged["failures"] = int(loaded.get("failures", 0))
            merged["since"] = loaded.get("since")
            self.state = merged
        for section, path in (("wiki", self.wiki_file), ("categories", self.category_file)):
            self._rewind(path, self.state[section])
        return self

    def _rewind(self, path, section):
        offset = int(section.get("offset", 0))
        if not path.exists():
            path.write_bytes(b"")
            section["offset"] = 0
            return
        size = path.stat().st_size
        if size < offset:
            section["offset"] = size
        elif size > offset:
            with path.open("r+b") as handle:
                handle.truncate(offset)

    def append(self, path, records):
        path = Path(path)
        if not records:
            return path.stat().st_size if path.exists() else 0
        with path.open("a", encoding="utf-8") as handle:
            for record in records:
                handle.write(json.dumps(record, ensure_ascii=False) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        return path.stat().st_size

    def save(self):
        temporary = self.state_file.with_name(self.state_file.name + ".tmp")
        temporary.write_text(
            json.dumps(self.state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        _fsync_file(temporary)
        os.replace(temporary, self.state_file)

    def record_failure(self, kind, detail):
        self.state["failures"] = int(self.state.get("failures", 0)) + 1
        stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
        with self.failure_file.open("a", encoding="utf-8") as handle:
            handle.write(f"{stamp}\t{kind}\t{detail}\n")
            handle.flush()
            os.fsync(handle.fileno())


def load_titles(path):
    titles = set()
    for record in read_jsonl(path):
        title = record.get("title")
        if isinstance(title, str) and title:
            titles.add(title)
    return titles


def load_categories(path):
    resolved = {}
    for record in read_jsonl(path):
        name = record.get("name")
        category = record.get("category")
        if isinstance(name, str) and name and category in VALID_CATEGORIES:
            resolved[name] = category
    return resolved


# ---------------------------------------------------------------------------
# 透かし（前回ビルドが最後まで成功した時刻）
# ---------------------------------------------------------------------------


def default_watermark_path(out_path):
    return Path(str(out_path) + WATERMARK_SUFFIX)


def build_watermark_payload(*, mode, completed_at, out_path, total_rows, since=None, changed=None):
    payload = {
        "version": WATERMARK_VERSION,
        "mode": mode,
        "completed_at": format_timestamp(completed_at),
        "database": Path(out_path).name,
        "rows": int(total_rows),
    }
    if since is not None:
        payload["since"] = since
    if changed is not None:
        payload["changed"] = int(changed)
    return payload


def read_watermark(path):
    """透かしを読む。無ければ None、壊れていれば FatalError。"""
    path = Path(path)
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise FatalError(f"透かしファイル {path} を読めません: {exc}") from exc
    if not isinstance(payload, dict):
        raise FatalError(f"透かしファイル {path} の形式が想定外です（JSON オブジェクトでない）")
    if payload.get("version") != WATERMARK_VERSION:
        raise FatalError(
            f"透かしファイル {path} の版が想定外です（version={WATERMARK_VERSION} のみ対応）"
        )
    if parse_timestamp(payload.get("completed_at")) is None:
        raise FatalError(f"透かしファイル {path} に有効な completed_at がありません")
    return payload


def write_watermark(path, payload):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + f".tmp{os.getpid()}")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    _fsync_file(temporary)
    replace_atomically(temporary, path)


def collect_changes(path, since_epoch):
    """取得済みの変更ページを title -> body に畳み、基準時刻より新しいものだけ残す。

    サーバ側の絞り込みが無視されても（パラメータ名の想定違い・未知パラメータの
    黙殺）ここで落とせるので、更新の巻き戻りは起きない。updated_at が読めない
    ページは「新しい」とみなして反映する（取りこぼすより余分に書くほうが安全）。
    """
    newest = {}
    missing = 0
    for record in read_jsonl(path):
        title = record.get("title")
        if not isinstance(title, str) or not title:
            continue
        stamp = parse_timestamp(record.get("updated_at"))
        if stamp is None:
            missing += 1
            stamp = float("inf")
        previous = newest.get(title)
        if previous is None or stamp >= previous[0]:
            newest[title] = (stamp, record.get("body") or "")
    changes = {
        title: body for title, (stamp, body) in newest.items() if stamp > since_epoch
    }
    return changes, missing


# ---------------------------------------------------------------------------
# 取得
# ---------------------------------------------------------------------------

# ページングは API のトップレベル引数 limit / page で渡す。search[...] に入れると
# サーバに無視され、既定の 20 件だけが返る（実測で確認済み）。


def _wiki_params(page, page_limit, order):
    params = {"limit": page_limit, "page": page, "only": WIKI_ONLY_FULL}
    if order:
        params["search[order]"] = order
    return params


def _incremental_wiki_params(page, page_limit, order, since_param, since_value):
    params = {"limit": page_limit, "page": page, "only": WIKI_ONLY_INCREMENTAL}
    if order:
        params["search[order]"] = order
    if since_param:
        params[since_param] = f">{since_value}"
    return params


def _tag_params(category, page, page_limit, order):
    params = {
        "search[category]": category,
        "limit": page_limit,
        "page": page,
        "only": "name",
    }
    if order:
        params["search[order]"] = order
    return params


class Builder:
    def __init__(self, *, client, workspace, reporter, config):
        self.client = client
        self.workspace = workspace
        self.reporter = reporter
        self.config = config
        self.titles = set()
        self.resolved = {}

    # -- wiki_pages ------------------------------------------------------

    def _store_wiki_items(self, items, page):
        section = self.workspace.state["wiki"]
        records = []
        for item in items:
            if not isinstance(item, dict):
                continue
            title = item.get("title")
            if isinstance(title, str) and title:
                records.append({"title": title, "body": item.get("body") or ""})
        section["offset"] = self.workspace.append(self.workspace.wiki_file, records)
        section["rows"] = int(section.get("rows", 0)) + len(records)
        section["next_page"] = page + 1
        self.workspace.save()
        self.reporter.progress(
            progress_line("wiki", section["rows"], self.config.expected_total, f" page={page}")
        )

    def fetch_wiki_pages(self):
        section = self.workspace.state["wiki"]
        if section.get("complete"):
            self.reporter.info(f"[wiki] 取得済み（{int(section.get('rows', 0)):,} 件）")
            return
        if not section.get("scan_done"):
            self._scan_wiki_pages(section)
        self._retry_wiki_pages(section)
        section["complete"] = bool(section.get("scan_done")) and not section.get("failed_pages")
        self.workspace.save()
        self.reporter.info(f"[wiki] 完了（{int(section.get('rows', 0)):,} 件）")

    def _scan_wiki_pages(self, section):
        page = int(section.get("next_page", 1))
        max_pages = self.config.max_pages
        while page <= max_pages:
            try:
                items = self.client.get_json(
                    WIKI_PATH, _wiki_params(page, self.config.page_limit, self.config.wiki_order)
                )
            except FetchError as exc:
                self.workspace.record_failure("wiki_pages", f"page={page}: {exc}")
                self.reporter.warn(f"[wiki] page {page} を取得できませんでした（後で再試行）: {exc}")
                section["failed_pages"].append(page)
                section["next_page"] = page + 1
                self.workspace.save()
                page += 1
                continue
            if not isinstance(items, list):
                raise FatalError(f"wiki_pages の応答が配列ではありません（page={page}）")
            if not items:
                section["scan_done"] = True
                self.workspace.save()
                return
            self._store_wiki_items(items, page)
            page += 1
        raise FatalError(f"wiki_pages が {max_pages} ページを超えました（--max-pages を確認）")

    def _retry_wiki_pages(self, section):
        remaining = []
        for page in list(section.get("failed_pages", [])):
            try:
                items = self.client.get_json(
                    WIKI_PATH, _wiki_params(page, self.config.page_limit, self.config.wiki_order)
                )
            except FetchError as exc:
                self.reporter.warn(f"[wiki] page {page} の再取得にも失敗: {exc}")
                remaining.append(page)
                continue
            if isinstance(items, list) and items:
                self._store_wiki_items(items, page)
        section["failed_pages"] = remaining

    # -- tags（カテゴリ解決） ---------------------------------------------

    def _store_tag_items(self, items, category, page):
        section = self.workspace.state["categories"]
        records = []
        for item in items:
            if not isinstance(item, dict):
                continue
            name = item.get("name")
            if isinstance(name, str) and name in self.titles and name not in self.resolved:
                self.resolved[name] = category
                records.append({"name": name, "category": category})
        if records:
            section["offset"] = self.workspace.append(self.workspace.category_file, records)
            section["rows"] = int(section.get("rows", 0)) + len(records)
        self.workspace.save()
        self.reporter.progress(
            progress_line(
                "tags",
                len(self.resolved),
                self.config.expected_total,
                f" category={category} page={page}",
            )
        )

    def resolve_categories(self):
        section = self.workspace.state["categories"]
        if section.get("complete"):
            self.reporter.info(f"[tags] 取得済み（{int(section.get('rows', 0)):,} 件を解決）")
            return
        if not section.get("scan_done"):
            self._scan_categories(section)
        self._retry_tag_pages(section)
        section["complete"] = bool(section.get("scan_done")) and not section.get("failed_pages")
        self.workspace.save()
        self.reporter.info(f"[tags] 完了（{len(self.resolved):,} 件を解決）")

    def _scan_categories(self, section):
        order_list = list(CATEGORY_SWEEP_ORDER)
        index = int(section.get("index", 0))
        page = int(section.get("next_page", 1))
        pages_here = 0
        max_pages = self.config.max_pages
        while index < len(order_list):
            if len(self.resolved) >= len(self.titles):
                break
            category = order_list[index]
            if pages_here > max_pages:
                # 1 カテゴリで上限を超えたら、そのカテゴリは諦めて次へ進む。
                # ここで全体を止めると「失敗しても継続する」という要件を満たせない。
                self.workspace.record_failure(
                    "tags", f"category={category}: {max_pages} ページを超えたため打ち切り"
                )
                self.reporter.warn(
                    f"[tags] category={category} が {max_pages} ページを超えたため打ち切りました"
                    "（--max-pages を確認してください）"
                )
                index += 1
                page = 1
                pages_here = 0
                section["index"] = index
                section["next_page"] = page
                self.workspace.save()
                continue
            try:
                items = self.client.get_json(
                    TAG_PATH,
                    _tag_params(category, page, self.config.page_limit, self.config.tag_order),
                )
            except FetchError as exc:
                self.workspace.record_failure("tags", f"category={category} page={page}: {exc}")
                self.reporter.warn(
                    f"[tags] category={category} page={page} を取得できませんでした"
                    f"（後で再試行）: {exc}"
                )
                section["failed_pages"].append([category, page])
                page += 1
                pages_here += 1
                section["next_page"] = page
                self.workspace.save()
                continue
            if not isinstance(items, list):
                raise FatalError(f"tags の応答が配列ではありません（category={category} page={page}）")
            self._store_tag_items(items, category, page)
            if not items:
                index += 1
                page = 1
                pages_here = 0
            else:
                page += 1
                pages_here += 1
            section["index"] = index
            section["next_page"] = page
            self.workspace.save()
        section["scan_done"] = True
        self.workspace.save()

    def _retry_tag_pages(self, section):
        remaining = []
        for entry in list(section.get("failed_pages", [])):
            if not isinstance(entry, list) or len(entry) != 2:
                continue
            category, page = int(entry[0]), int(entry[1])
            try:
                items = self.client.get_json(
                    TAG_PATH,
                    _tag_params(category, page, self.config.page_limit, self.config.tag_order),
                )
            except FetchError as exc:
                self.reporter.warn(
                    f"[tags] category={category} page={page} の再取得にも失敗: {exc}"
                )
                remaining.append([category, page])
                continue
            if isinstance(items, list) and items:
                self._store_tag_items(items, category, page)
        section["failed_pages"] = remaining

    # -- 抜き取り検証 -----------------------------------------------------

    def sample_check(self):
        size = int(self.config.sample_check)
        if size <= 0:
            return
        pending = sorted(title for title in self.titles if title not in self.resolved)
        if not pending:
            return
        generator = random.Random(0)
        sample = generator.sample(pending, min(size, len(pending)))
        mismatches = []
        for name in sample:
            params = {"search[name]": name, "limit": 1, "only": "name,category"}
            try:
                items = self.client.get_json(TAG_PATH, params)
            except FetchError as exc:
                self.reporter.warn(f"[check] {name} を確認できませんでした: {exc}")
                continue
            for item in items or []:
                if isinstance(item, dict) and item.get("name") == name:
                    if item.get("category") in CATEGORY_SWEEP_ORDER:
                        mismatches.append((name, item.get("category")))
                    break
        if mismatches:
            self.reporter.warn(
                "[check] 未解決のまま残ったタグのうち "
                f"{len(mismatches)}/{len(sample)} 件がカテゴリ付きで存在します"
                f"（カテゴリスイープの取りこぼし）: {mismatches[:5]}"
            )
        else:
            self.reporter.info(
                f"[check] 未解決タグの抜き取り {len(sample)} 件はすべて general（取りこぼしなし）"
            )

    # -- DB 構築 ----------------------------------------------------------

    def build_database(self):
        out_path = Path(self.config.out)
        if out_path.is_dir():
            raise FatalError(f"--out がディレクトリです: {out_path}")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = out_path.parent / f".{out_path.name}.tmp{os.getpid()}"
        if temporary.exists():
            temporary.unlink()

        stats = {category: 0 for category in VALID_CATEGORIES}
        seen = set()
        duplicates = 0
        skipped_empty = 0
        connection = sqlite3.connect(str(temporary))
        try:
            connection.execute(CREATE_TABLE_SQL)
            # Offline reconstruction must retain every known extension table.
            from tag_metadata import copy_extra_tables, extract_links, write_state
            copy_extra_tables(out_path, connection)
            extended = connection.execute('PRAGMA user_version').fetchone()[0] == 2
            if extended:
                connection.execute('DELETE FROM wiki_links')
            with connection:
                for record in read_jsonl(self.workspace.wiki_file):
                    title = record.get("title")
                    if not isinstance(title, str) or not title:
                        continue
                    if title in seen:
                        duplicates += 1
                        continue
                    seen.add(title)
                    description = dtext_to_plain(record.get("body"))
                    if not description:
                        skipped_empty += 1
                        if self.config.empty_body == "skip":
                            continue
                    category = self.resolved.get(title, 0)
                    if category not in VALID_CATEGORIES:
                        category = 0
                    connection.execute(
                        "INSERT INTO wiki_data(tag_name, category, description) VALUES (?, ?, ?)",
                        (title, category, description),
                    )
                    stats[category] += 1
                    if extended:
                        connection.executemany('INSERT OR IGNORE INTO wiki_links VALUES (?,?)',[(title,t) for t in extract_links(record.get('body'))])
                if extended:
                    # Old title/body checkpoints have no reliable ID or time boundary.
                    connection.execute('DELETE FROM wiki_source')
                    write_state(connection,'wiki',{'status':'legacy-offline-rebuild','complete':False,'lastSuccessUntil':None})
                    write_state(connection,'wiki_links',{'status':'ready','complete':False,'coverage':'offline-checkpoint','sourceTime':None})
            connection.commit()
        except BaseException:
            connection.close()
            if temporary.exists():
                temporary.unlink()
            raise
        connection.close()
        if not seen:
            temporary.unlink()
            raise FatalError(
                "wiki_pages を 1 件も取得できていません（--work-dir と取得失敗を確認してください）"
            )
        _fsync_file(temporary)
        from localdb import update_lock, seal, database, publish_candidate
        from tag_metadata import all_states
        with update_lock(out_path):
            publish_candidate(temporary, out_path)
            with database(out_path) as current:
                parts=all_states(current)
            manifest=seal(out_path,'danbooru-wiki',parts=parts,source={'kind':'offline-checkpoint'})
            from sync_metadata import refresh_watermark
            refresh_watermark(Path(out_path).resolve(),manifest)
        return {
            "total": sum(stats.values()),
            "stats": stats,
            "duplicates": duplicates,
            "skipped_empty": skipped_empty,
        }

    # -- 進行 -------------------------------------------------------------

    def run(self):
        if not self.config.offline:
            self.fetch_wiki_pages()
        self.titles = load_titles(self.workspace.wiki_file)
        self.resolved = load_categories(self.workspace.category_file)
        if self.config.offline:
            state = self.workspace.state
            if not state["wiki"].get("complete") or not state["categories"].get("complete"):
                raise FatalError(
                    "--offline ですが作業ディレクトリの取得が完了していません"
                    "（--offline を外すか、別の --work-dir を指定してください）"
                )
        else:
            self.reporter.info(
                f"[wiki] タイトル {len(self.titles):,} 件を対象にカテゴリを解決します"
            )
            self.resolve_categories()
            self.sample_check()
        return self.build_database()

    def report_summary(self, result):
        reporter = self.reporter
        reporter.info("")
        reporter.info("=== 結果 ===")
        reporter.info(f"出力: {Path(self.config.out).resolve()}")
        reporter.info(f"総件数: {result['total']:,}")
        for category in VALID_CATEGORIES:
            reporter.info(
                f"  category {category}: {result['stats'][category]:,} 件"
                f"（旧 DB の目安 {EXPECTED_DISTRIBUTION.get(category, 0):,} 件）"
            )
        if result["duplicates"]:
            reporter.info(f"重複タイトルを除外: {result['duplicates']:,} 件")
        if result["skipped_empty"]:
            reporter.warn(
                f"本文が空のため除外: {result['skipped_empty']:,} 件"
                "（残したい場合は --empty-body keep）"
            )
        empty_categories = [
            category for category in VALID_CATEGORIES if result["stats"][category] == 0
        ]
        if empty_categories:
            reporter.warn(f"件数 0 のカテゴリ: {empty_categories}")
        if result["total"] < DEFAULT_EXPECTED_TOTAL:
            reporter.warn(
                f"総件数が目安 {DEFAULT_EXPECTED_TOTAL:,} 件を下回っています"
                "（--empty-body keep や取得失敗の有無を確認してください）"
            )
        state = self.workspace.state
        if not state["wiki"].get("complete"):
            reporter.warn(
                "wiki_pages の取得が完了していません（失敗ページあり）。"
                "同じ --work-dir で再実行すると失敗ページだけ取り直します"
            )
        if not state["categories"].get("complete"):
            reporter.warn(
                "カテゴリ解決が完了していません（失敗ページあり）。"
                "同じ --work-dir で再実行すると失敗ページだけ取り直します"
            )
        failures = int(state.get("failures", 0))
        if failures:
            reporter.warn(
                f"失敗したリクエスト: {failures:,} 件（{self.workspace.failure_file} を確認）"
            )
        return 0 if failures == 0 else 3


# ---------------------------------------------------------------------------
# 差分更新
# ---------------------------------------------------------------------------


class IncrementalCheckpoint:
    """差分取得の途中経過。全件用の作業ディレクトリとは分けて持つ。

    全件の state と混ぜると「全件は取得済み・差分は途中」を区別できず、再開時に
    片方のページ番号でもう片方を巻き戻してしまう。
    """

    def __init__(self, root):
        self.workspace = Workspace(root)

    def prepare(self, since, reporter):
        workspace = self.workspace.open()
        state = workspace.state
        stale = state.get("since") != since
        consumed = bool(state["wiki"].get("complete"))
        if stale or consumed:
            if stale and int(state["wiki"].get("rows", 0)):
                reporter.warn(
                    "[差分] 前回のチェックポイントは基準時刻が違うため破棄して取り直します"
                )
            self._reset(workspace, since)
        return workspace

    def _reset(self, workspace, since):
        workspace.state = _default_state()
        workspace.state["since"] = since
        for path in (workspace.wiki_file, workspace.category_file):
            path.write_bytes(b"")
        workspace.save()


class IncrementalUpdater:
    """前回成功以降に更新された Wiki ページだけを既存 DB へ反映する。"""

    def __init__(self, *, client, reporter, config, watermark_path, checkpoint, now):
        self.client = client
        self.reporter = reporter
        self.config = config
        self.watermark_path = Path(watermark_path)
        self.checkpoint = checkpoint
        self.now = now
        self.workspace = None

    # -- 取得 -------------------------------------------------------------

    def _limit_error(self, count):
        return FatalError(
            f"変更ページが {count:,} 件で上限 {int(self.config.max_changes):,} 件を超えました。"
            "全件再構築（--mode full）を実行してください"
        )

    def _store(self, items, page):
        section = self.workspace.state["wiki"]
        records = []
        for item in items:
            if not isinstance(item, dict):
                continue
            title = item.get("title")
            if isinstance(title, str) and title:
                record = {"title": title, "body": item.get("body") or ""}
                if "updated_at" in item:
                    record["updated_at"] = item.get("updated_at")
                records.append(record)
        section["offset"] = self.workspace.append(self.workspace.wiki_file, records)
        section["rows"] = int(section.get("rows", 0)) + len(records)
        section["next_page"] = page + 1
        self.workspace.save()
        self.reporter.progress(f"[差分] {section['rows']:,} 件 page={page}")

    def _scan(self, section, since):
        page = int(section.get("next_page", 1))
        max_pages = int(self.config.max_pages)
        while page <= max_pages:
            params = _incremental_wiki_params(
                page,
                self.config.page_limit,
                self.config.wiki_order,
                self.config.since_param,
                since,
            )
            try:
                items = self.client.get_json(WIKI_PATH, params)
            except FetchError as exc:
                self.workspace.record_failure("wiki_pages", f"page={page}: {exc}")
                self.reporter.warn(
                    f"[差分] page {page} を取得できませんでした（後で再試行）: {exc}"
                )
                section["failed_pages"].append(page)
                section["next_page"] = page + 1
                self.workspace.save()
                page += 1
                continue
            if not isinstance(items, list):
                raise FatalError(f"wiki_pages の応答が配列ではありません（page={page}）")
            if not items:
                section["scan_done"] = True
                self.workspace.save()
                return
            self._store(items, page)
            # 上限を超えたら最後まで取り切らずに止める（全件再構築のほうが安い）。
            if int(section.get("rows", 0)) > int(self.config.max_changes):
                raise self._limit_error(int(section["rows"]))
            page += 1
        raise FatalError(f"差分の取得が {max_pages} ページを超えました（--max-pages を確認）")

    def _retry(self, section, since):
        remaining = []
        for page in list(section.get("failed_pages", [])):
            params = _incremental_wiki_params(
                page,
                self.config.page_limit,
                self.config.wiki_order,
                self.config.since_param,
                since,
            )
            try:
                items = self.client.get_json(WIKI_PATH, params)
            except FetchError as exc:
                self.reporter.warn(f"[差分] page {page} の再取得にも失敗: {exc}")
                remaining.append(page)
                continue
            if isinstance(items, list) and items:
                self._store(items, page)
        section["failed_pages"] = remaining

    def fetch_changes(self, since):
        section = self.workspace.state["wiki"]
        if not section.get("scan_done"):
            self._scan(section, since)
        self._retry(section, since)
        section["complete"] = bool(section.get("scan_done")) and not section.get("failed_pages")
        self.workspace.save()
        self.reporter.info(f"[差分] 取得完了（{int(section.get('rows', 0)):,} 件）")

    # -- カテゴリ ---------------------------------------------------------

    def resolve_categories(self, changes):
        """変更ページの分だけ tags を名前で照会する。

        全カテゴリスイープ（数百リクエスト）をやり直すのは差分の利点を消すため、
        変更ページ数に比例する照会にした。件数が多すぎる場合は呼び出し側で打ち切る。
        """
        resolved = {}
        failures = 0
        for name in sorted(changes):
            params = {"search[name]": name, "limit": 1, "only": "name,category"}
            try:
                items = self.client.get_json(TAG_PATH, params)
            except FetchError as exc:
                self.workspace.record_failure("tags", f"name={name}: {exc}")
                self.reporter.warn(
                    f"[差分] {name} のカテゴリを取得できませんでした（既存の値を維持）: {exc}"
                )
                failures += 1
                continue
            category = None
            for item in items or []:
                if isinstance(item, dict) and item.get("name") == name:
                    category = item.get("category")
                    break
            # タグが無い（孤立した Wiki ページ）・契約の値域外は general に落とす。
            resolved[name] = category if category in VALID_CATEGORIES else 0
        return resolved, failures

    # -- 既存 DB への反映 -------------------------------------------------

    def _open_source(self, out_path):
        connection = sqlite3.connect(str(out_path))
        try:
            rows = connection.execute("PRAGMA table_info(wiki_data)").fetchall()
        except sqlite3.Error as exc:
            connection.close()
            raise FatalError(f"既存 DB を読めません: {out_path}（{exc}）") from exc
        actual = tuple((row[1], (row[2] or "").upper(), row[5]) for row in rows)
        if actual != EXPECTED_COLUMNS:
            connection.close()
            raise FatalError(
                f"既存 DB のスキーマが契約と違います: {actual}"
                "（--mode full で作り直してください）"
            )
        return connection

    def _copy_rows(self, source, target):
        copied = 0
        cursor = source.execute("SELECT tag_name, category, description FROM wiki_data")
        while True:
            batch = cursor.fetchmany(1000)
            if not batch:
                break
            target.executemany(
                "INSERT INTO wiki_data(tag_name, category, description) VALUES (?, ?, ?)", batch
            )
            copied += len(batch)
        return copied

    def _apply_changes(self, target, changes, categories):
        inserted = updated = deleted = 0
        for title in sorted(changes):
            description = dtext_to_plain(changes[title])
            if not description and self.config.empty_body == "skip":
                # 全件再構築なら出力されない行。差分でも同じ結果にそろえる。
                deleted += target.execute(
                    "DELETE FROM wiki_data WHERE tag_name = ?", (title,)
                ).rowcount
                continue
            category = categories.get(title)
            if category is None:
                row = target.execute(
                    "SELECT category FROM wiki_data WHERE tag_name = ?", (title,)
                ).fetchone()
                category = row[0] if row and row[0] in VALID_CATEGORIES else 0
            existed = (
                target.execute(
                    "SELECT 1 FROM wiki_data WHERE tag_name = ?", (title,)
                ).fetchone()
                is not None
            )
            # ON CONFLICT ... DO UPDATE は SQLite 3.24 以降が要る。INSERT OR REPLACE なら
            # 古い SQLite でも動く（rowid は振り直されるが、この表は tag_name が主キーで
            # rowid に依存する列・索引・外部キーが無いので影響しない）。
            target.execute(
                "INSERT OR REPLACE INTO wiki_data(tag_name, category, description) "
                "VALUES (?, ?, ?)",
                (title, category, description),
            )
            if existed:
                updated += 1
            else:
                inserted += 1
        return inserted, updated, deleted

    def merge_database(self, changes, categories):
        out_path = Path(self.config.out)
        if out_path.is_dir():
            raise FatalError(f"--out がディレクトリです: {out_path}")
        if not out_path.is_file():
            raise FatalError(
                f"差分更新には既存 DB が必要です: {out_path} がありません"
                "（最初は --mode full で全件再構築してください）"
            )
        temporary = out_path.parent / f".{out_path.name}.tmp{os.getpid()}"
        if temporary.exists():
            temporary.unlink()
        source = self._open_source(out_path)
        try:
            target = sqlite3.connect(str(temporary))
        except sqlite3.Error as exc:
            source.close()
            raise FatalError(f"一時 DB を作れません: {temporary}（{exc}）") from exc
        try:
            try:
                target.execute(CREATE_TABLE_SQL)
                self._copy_rows(source, target)
                inserted, updated, deleted = self._apply_changes(target, changes, categories)
                target.commit()
                total = target.execute("SELECT COUNT(*) FROM wiki_data").fetchone()[0]
            except sqlite3.Error as exc:
                raise FatalError(f"差分の反映に失敗しました: {exc}") from exc
        except BaseException:
            target.close()
            source.close()
            if temporary.exists():
                temporary.unlink()
            raise
        # Windows では開いたままのファイルは置換できないので、必ず閉じてから replace する。
        target.close()
        source.close()
        _fsync_file(temporary)
        replace_atomically(temporary, out_path)
        return {"total": total, "inserted": inserted, "updated": updated, "deleted": deleted}

    # -- 進行 -------------------------------------------------------------

    def run(self):
        previous = read_watermark(self.watermark_path)
        if previous is None:
            raise FatalError(
                f"透かしファイルがありません: {self.watermark_path}"
                "（最初に --mode full で全件再構築してください）"
            )
        since = previous["completed_at"]
        since_epoch = parse_timestamp(since)
        if since_epoch is None:
            raise FatalError(f"透かしの completed_at を解釈できません: {since}")
        out_path = Path(self.config.out)
        if not out_path.is_file():
            raise FatalError(
                f"差分更新には既存 DB が必要です: {out_path} がありません"
                "（最初は --mode full で全件再構築してください）"
            )
        self.workspace = self.checkpoint.prepare(since, self.reporter)
        self.fetch_changes(since)
        changes, missing = collect_changes(self.workspace.wiki_file, since_epoch)
        if len(changes) > int(self.config.max_changes):
            raise self._limit_error(len(changes))
        self.reporter.info(f"[差分] 基準 {since} 以降の変更 {len(changes):,} 件を反映します")
        categories, lookup_failures = self.resolve_categories(changes)
        result = self.merge_database(changes, categories)
        result.update(
            {
                "since": since,
                "changes": len(changes),
                "missing_updated_at": missing,
                "lookup_failures": lookup_failures,
            }
        )
        return result

    def advance_watermark(self, result):
        payload = build_watermark_payload(
            mode=MODE_INCREMENTAL,
            completed_at=self.now(),
            out_path=self.config.out,
            total_rows=result["total"],
            since=result["since"],
            changed=result["changes"],
        )
        try:
            write_watermark(self.watermark_path, payload)
        except FatalError as exc:
            # DB は正しく差し替わっている。透かしが古いままだと次回同じ範囲を
            # 取り直すだけ（重複反映は upsert で吸収）なので、警告に留める。
            self.reporter.warn(f"[差分] 透かしを更新できませんでした（DB は更新済み）: {exc}")
            return False
        except OSError as exc:
            self.reporter.warn(f"[差分] 透かしを更新できませんでした（DB は更新済み）: {exc}")
            return False
        self.reporter.info(
            f"[差分] 透かしを更新: {self.watermark_path}（{payload['completed_at']}）"
        )
        return True

    def report_summary(self, result):
        reporter = self.reporter
        reporter.info("")
        reporter.info("=== 結果（差分更新） ===")
        reporter.info(f"出力: {Path(self.config.out).resolve()}")
        reporter.info(f"基準時刻: {result['since']}")
        reporter.info(f"変更ページ: {result['changes']:,} 件")
        reporter.info(
            f"  追加 {result['inserted']:,} / 更新 {result['updated']:,}"
            f" / 削除 {result['deleted']:,}"
        )
        reporter.info(f"総件数: {result['total']:,}")
        if result["missing_updated_at"]:
            reporter.warn(
                f"[差分] updated_at が無いページ {result['missing_updated_at']:,} 件を"
                "反映対象に含めました"
            )
        if result["lookup_failures"]:
            reporter.warn(
                f"[差分] カテゴリを確認できなかったページ: {result['lookup_failures']:,} 件"
                "（既存の category を維持）"
            )
        failures = int(self.workspace.state.get("failures", 0))
        if failures:
            reporter.warn(
                f"失敗したリクエスト: {failures:,} 件（{self.workspace.failure_file} を確認）"
            )
            reporter.warn("透かしは進めません。同じ --work-dir で再実行すると取り直します")
        return 0 if failures == 0 else 3


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _min_interval(value):
    try:
        number = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"数値ではありません: {value}")
    if number < MIN_INTERVAL_FLOOR:
        raise argparse.ArgumentTypeError(
            f"{MIN_INTERVAL_FLOOR} 秒未満は指定できません"
            f"（同時接続 1・間隔 {MIN_INTERVAL_FLOOR} 秒が下限）"
        )
    return number


def _positive_int(value):
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"整数ではありません: {value}")
    if number < 1:
        raise argparse.ArgumentTypeError(f"1 以上を指定してください: {value}")
    return number


def _non_negative_int(value):
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"整数ではありません: {value}")
    if number < 0:
        raise argparse.ArgumentTypeError(f"0 以上を指定してください: {value}")
    return number


def _positive_float(value):
    try:
        number = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"数値ではありません: {value}")
    if number <= 0:
        raise argparse.ArgumentTypeError(f"0 より大きい値を指定してください: {value}")
    return number


def _page_limit(value):
    number = _positive_int(value)
    if number > MAX_PAGE_LIMIT:
        raise argparse.ArgumentTypeError(f"{MAX_PAGE_LIMIT} 以下を指定してください: {value}")
    return number


def build_parser():
    parser = argparse.ArgumentParser(
        prog="build_wiki_db.py",
        description="Danbooru の公開 API から Wiki 検索 DB（SQLite）を作り直す／差分更新する",
    )
    parser.add_argument("--out", required=True, help="出力する SQLite ファイルのパス")
    parser.add_argument("--work-dir", required=True, help="チェックポイントを置く作業ディレクトリ")
    parser.add_argument(
        "--mode",
        choices=MODES,
        default=MODE_FULL,
        help="full=全件再構築 / incremental=前回成功以降に更新されたページだけ反映",
    )
    parser.add_argument(
        "--watermark",
        default=None,
        help=f"透かしファイルのパス（既定: <out>{WATERMARK_SUFFIX}）",
    )
    parser.add_argument(
        "--since-param",
        default=DEFAULT_SINCE_PARAM,
        help="差分の絞り込みに使う API パラメータ名（空文字ならサーバ側では絞らない）",
    )
    parser.add_argument(
        "--max-changes",
        type=_positive_int,
        default=DEFAULT_MAX_CHANGES,
        help=f"差分モードで 1 回に反映する変更ページ数の上限（既定: {DEFAULT_MAX_CHANGES}）",
    )
    parser.add_argument(
        "--api-base", default=DEFAULT_API_BASE, help=f"API のベース URL（既定: {DEFAULT_API_BASE}）"
    )
    parser.add_argument(
        "--contact", default=DEFAULT_CONTACT, help="User-Agent に載せる連絡先の識別子"
    )
    parser.add_argument("--user-agent", default=None, help="User-Agent を丸ごと差し替える")
    parser.add_argument(
        "--min-interval",
        type=_min_interval,
        default=DEFAULT_MIN_INTERVAL,
        help=f"リクエスト間隔の下限秒（{MIN_INTERVAL_FLOOR} 未満は不可）",
    )
    parser.add_argument(
        "--page-limit",
        type=_page_limit,
        default=DEFAULT_PAGE_LIMIT,
        help=f"1 ページの取得件数（最大 {MAX_PAGE_LIMIT}）",
    )
    parser.add_argument(
        "--expected-total",
        type=_positive_int,
        default=DEFAULT_EXPECTED_TOTAL,
        help="進捗表示に使う見込み総件数",
    )
    parser.add_argument(
        "--max-retries",
        type=_non_negative_int,
        default=DEFAULT_MAX_RETRIES,
        help="失敗 1 件あたりの再試行回数",
    )
    parser.add_argument(
        "--timeout", type=_positive_float, default=DEFAULT_TIMEOUT, help="1 リクエストのタイムアウト秒"
    )
    parser.add_argument(
        "--wiki-order",
        default=DEFAULT_WIKI_ORDER,
        help="wiki_pages の並び順（空文字なら指定しない）",
    )
    parser.add_argument(
        "--tag-order", default=DEFAULT_TAG_ORDER, help="tags の並び順（空文字なら指定しない）"
    )
    parser.add_argument(
        "--empty-body",
        choices=("skip", "keep"),
        default="skip",
        help="本文が空のページを捨てる（skip）か空文字で残す（keep）",
    )
    parser.add_argument(
        "--sample-check",
        type=_non_negative_int,
        default=DEFAULT_SAMPLE_CHECK,
        help="未解決タグの抜き取り検証の件数（0 で無効）",
    )
    parser.add_argument(
        "--max-pages",
        type=_positive_int,
        default=DEFAULT_MAX_PAGES,
        help="1 フェーズ／1 カテゴリで辿るページ数の上限",
    )
    parser.add_argument(
        "--offline", action="store_true", help="取得せず作業ディレクトリのチェックポイントから DB だけ作る"
    )
    parser.add_argument("--quiet", action="store_true", help="ページごとの進捗表示を止める")
    parser.add_argument("--version", action="version", version=f"%(prog)s {VERSION}")
    return parser


def watermark_path_for(args):
    if getattr(args, "watermark", None):
        return Path(args.watermark)
    return default_watermark_path(args.out)


def _run_full(args, client, reporter, now):
    workspace = Workspace(args.work_dir).open()
    builder = Builder(client=client, workspace=workspace, reporter=reporter, config=args)
    result = builder.run()
    code = builder.report_summary(result)
    if code == 0 and args.offline and getattr(args,'watermark',None):
        from localdb import atomic_json
        payload=json.loads(default_watermark_path(args.out).read_text(encoding='utf-8'))
        atomic_json(args.watermark,payload)
    # --offline は「いつ時点のデータか」を保証できないので透かしを進めない。
    # 進めてしまうと、その間に更新されたページを次回の差分が取りこぼす。
    if code == 0 and not args.offline:
        path = watermark_path_for(args)
        payload = build_watermark_payload(
            mode=MODE_FULL,
            completed_at=now(),
            out_path=args.out,
            total_rows=result["total"],
        )
        try:
            write_watermark(path, payload)
        except (FatalError, OSError) as exc:
            reporter.warn(f"透かしを更新できませんでした（DB は作成済み）: {exc}")
        else:
            reporter.info(f"透かしを更新: {path}（{payload['completed_at']}）")
    return code


def _run_incremental(args, client, reporter, now):
    updater = IncrementalUpdater(
        client=client,
        reporter=reporter,
        config=args,
        watermark_path=watermark_path_for(args),
        checkpoint=IncrementalCheckpoint(Path(args.work_dir) / INCREMENTAL_CHECKPOINT_DIR),
        now=now,
    )
    result = updater.run()
    code = updater.report_summary(result)
    # 透かしは「最後まで成功したとき」だけ進める。失敗したまま進めると、
    # その範囲の更新は二度と取得されない。
    if code == 0:
        updater.advance_watermark(result)
    return code


def main(argv=None, *, transport=None, sleep=None, clock=None, now=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    reporter = Reporter(quiet=args.quiet)
    if sleep is None:
        sleep = time.sleep
    if clock is None:
        clock = time.monotonic
    if now is None:
        now = lambda: datetime.now(timezone.utc)  # noqa: E731 - 差し替え可能な時計
    try:
        if args.mode == MODE_INCREMENTAL and args.offline:
            raise FatalError(
                "--offline は差分更新モードでは使えません（--mode full と組み合わせてください）"
            )
        user_agent = args.user_agent or USER_AGENT_TEMPLATE.format(
            version=VERSION, contact=args.contact
        )
        client = HttpClient(
            args.api_base,
            user_agent,
            timeout=args.timeout,
            min_interval=args.min_interval,
            max_retries=args.max_retries,
            transport=transport,
            sleep=sleep,
            clock=clock,
        )
        if not args.offline:
            from wiki_update import run_wiki_update
            return run_wiki_update(args,client,reporter,now)
        from localdb import update_lock
        with update_lock(str(Path(args.out).resolve())+'.sync'):
            return _run_full(args, client, reporter, now)
    except (FatalError, LocalError, sqlite3.Error, OSError) as exc:
        print(f"build_wiki_db: error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print(
            "build_wiki_db: 中断しました（同じ --work-dir で再実行すると続きから再開します）",
            file=sys.stderr,
        )
        return 130


if __name__ == "__main__":
    sys.exit(main())
