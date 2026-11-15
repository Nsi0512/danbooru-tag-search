#!/usr/bin/env python3
"""Legacy positional CLI plus one structured stdin entry point. Read-only."""
import argparse
import json
import sqlite3
import sys
from pathlib import Path
from localdb import LocalError, load_config, RESPONSE_VERSION, ENGINE_VERSION, canonical
from search_core import query

DB_FILENAME = 'danbooru_wiki.db'
DB_PATH = str(Path(__file__).resolve().parent / DB_FILENAME)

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
    parser.add_argument('--config')
    parser.add_argument('--match',choices=['literal','wildcard'])
    args = parser.parse_args(argv)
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
