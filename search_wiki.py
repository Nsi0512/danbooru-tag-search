#!/usr/bin/env python3
"""Legacy positional CLI plus one structured stdin entry point. Read-only."""
import argparse
import json
import sqlite3
import sys
from pathlib import Path
from localdb import LocalError, load_config, RESPONSE_VERSION, ENGINE_VERSION, canonical, engine_revision
from search_core import query

DB_FILENAME = 'danbooru_wiki.db'
DB_PATH = str(Path(__file__).resolve().parent / DB_FILENAME)

MAX_REQUEST_BYTES = 131072

def error_envelope(code, message):
    return {'responseVersion':RESPONSE_VERSION,'engineVersion':ENGINE_VERSION,'status':'error','error':{'code':code,'message':message}}

def read_request_line(buffer):
    """Read one logical line (LF-terminated) with a hard byte cap.

    Returns None at EOF, otherwise (content, overlong). An overlong line is
    consumed to its end in bounded reads so the stream stays in sync; the
    caller answers it with an invalid-input error and moves on.
    """
    chunk = buffer.readline(MAX_REQUEST_BYTES + 2)
    if chunk == b'':
        return None
    if chunk.endswith(b'\n'):
        content = chunk[:-1]
        if content.endswith(b'\r'):
            content = content[:-1]
        return content, len(content) > MAX_REQUEST_BYTES
    if len(chunk) < MAX_REQUEST_BYTES + 2:
        if chunk.endswith(b'\r'):
            chunk = chunk[:-1]
        return chunk, len(chunk) > MAX_REQUEST_BYTES
    while True:
        part = buffer.readline(65536)
        if part == b'' or part.endswith(b'\n'):
            break
    return chunk, True

def handle_jsonl_request(raw, config_path):
    try:
        request = json.loads(raw)
    except (ValueError, UnicodeError):
        return error_envelope('invalid-input', '入力JSONが不正です。')
    try:
        # Config is reloaded per request so a config update between requests is
        # honored, and the versions in the response describe what was used.
        config = load_config(config_path)
        return query(request, config)
    except LocalError as e:
        return error_envelope(e.code, str(e))
    except (OSError, sqlite3.Error, ValueError, UnicodeError):
        return error_envelope('database-unreadable', 'ローカルファイルを読み取れません。パス・権限・DB構造を確認してください。')
    except Exception:
        return error_envelope('internal-error', '内部エラーが発生しました。この応答が続く場合はプロセスを再起動してください。')

def serve_jsonl(args):
    """Resident mode: one JSON request per stdin line, one response per line.

    stdout carries responses only. Startup config failure is a launch failure
    (stderr + exit 1) before any line is read. Per-request failures are error
    responses and the loop continues; EOF on stdin exits 0. Database
    connections are opened and closed inside each request, so no lock or
    handle is held while waiting for the next line.
    """
    try:
        load_config(args.config)
    except LocalError as e:
        print(f'エラー: {e}', file=sys.stderr)
        return 1
    engine_revision()  # Pin the revision of the code this process loaded.
    buffer = sys.stdin.buffer
    while True:
        try:
            got = read_request_line(buffer)
        except OSError:
            return 1
        if got is None:
            return 0
        raw, overlong = got
        if not raw.strip():
            continue
        if overlong:
            response = error_envelope('invalid-input', '入力JSONが上限を超えています。')
        else:
            response = handle_jsonl_request(raw, args.config)
        try:
            sys.stdout.write(canonical(response) + '\n')
            sys.stdout.flush()
        except (BrokenPipeError, OSError):
            return 1

def print_results(keywords, result, limit):
    total = result['total']
    words = ' '.join(keywords)
    if total == 0:
        print(f'「{words}」に一致するタグは見つかりませんでした。')
        return
    print(f'--- 「{words}」の検索結果 ({min(limit, total)}件 / 全{total}件) ---')
    for i, row in enumerate(result['items'], 1):
        print(f'\n[{i}]--------------------')
        print(f"タグ名: {row['tag']}")
        print('説明文:')
        print(row['description'])
    print('\n--------------------')
    if total > limit:
        print(f'結果が多いため、上位{limit}件のみ表示しました。さらに表示するには --limit オプションを使用してください。')

def search_database(mode, keywords, limit):
    config = load_config()
    config['wikiDatabase'] = DB_PATH
    result = query({'action':'search','mode':mode,'keywords':keywords,'limit':limit}, config, legacy=True)
    print_results(keywords, result, limit)

def main(argv=None):
    sys.stdout.reconfigure(encoding='utf-8', newline='\n')
    parser = argparse.ArgumentParser(description='Danbooru Wiki ローカル検索。--request-jsonはstdinのJSONを一件処理します。')
    parser.add_argument('mode', nargs='?', choices=['tag','desc','all'])
    parser.add_argument('keyword', nargs='*')
    parser.add_argument('-l','--limit',type=int,default=30)
    parser.add_argument('--json',action='store_true',help='位置引数の検索をJSONで返す（既定literal）')
    parser.add_argument('--request-json',action='store_true',help='stdinからsearch/get/lookup/statusのJSON一件を読む')
    parser.add_argument('--request-jsonl',action='store_true',help='stdinからJSON Linesで複数件を1プロセスで処理する（常駐モード）')
    parser.add_argument('--config')
    parser.add_argument('--match',choices=['literal','wildcard'])
    args = parser.parse_args(argv)
    if args.request_jsonl:
        if args.mode or args.keyword or args.match or args.limit != 30 or args.json or args.request_json:
            print('エラー: JSON Lines要求と他の引数は併用できません。',file=sys.stderr)
            return 2
        return serve_jsonl(args)
    structured = args.json or args.request_json
    try:
        config = load_config(args.config)
        if args.request_json:
            if args.mode or args.keyword or args.match or args.limit != 30:
                raise LocalError('invalid-input','JSON要求と位置引数は併用できません。')
            raw = sys.stdin.buffer.read(131073)
            if len(raw)>131072:
                raise LocalError('invalid-input','入力JSONが上限を超えています。')
            try:
                request=json.loads(raw)
            except (ValueError,UnicodeError) as e:
                raise LocalError('invalid-input','入力JSONが不正です。') from e
        else:
            if not args.mode or not args.keyword:
                raise LocalError('invalid-input','modeと検索語を指定してください。')
            request={'action':'search','mode':args.mode,'keywords':args.keyword,'limit':args.limit}
            if args.match: request['match']=args.match
        result=query(request,config,legacy=not structured)
        if structured: print(canonical(result))
        else: print_results(args.keyword,result,args.limit)
        return 0
    except LocalError as e:
        if structured:
            print(canonical({'responseVersion':RESPONSE_VERSION,'engineVersion':ENGINE_VERSION,'status':'error','error':{'code':e.code,'message':str(e)}}))
        else: print(f'エラー: {e}',file=sys.stderr)
        return 2 if e.code=='invalid-input' else 1
    except (OSError,sqlite3.Error,ValueError,UnicodeError) as e:
        if structured:
            print(canonical({'responseVersion':RESPONSE_VERSION,'engineVersion':ENGINE_VERSION,'status':'error',
                'error':{'code':'database-unreadable','message':'ローカルファイルを読み取れません。パス・権限・DB構造を確認してください。'}}))
        else:print('エラー: ローカルファイルを読み取れません。',file=sys.stderr)
        return 1

if __name__=='__main__': sys.exit(main())
