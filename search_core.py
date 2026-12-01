"""One query implementation for both the legacy CLI and JSON clients."""
from __future__ import annotations
from localdb import LocalError, CATEGORIES, readonly, check_wiki_schema, envelope, bounded
from datetime import datetime, timezone, timedelta

def integer(value, label, low, high):
    if type(value) is not int or not low <= value <= high:
        raise LocalError("invalid-input", f"{label}は{low}〜{high}の整数です。")
    return value

def strings(value, label, maximum=16):
    try:
        invalid=not isinstance(value,list) or not 1<=len(value)<=maximum or any(not isinstance(s,str) or not s or len(s.encode())>256 or any(ord(c)<32 for c in s) for s in value)
    except UnicodeError:invalid=True
    if invalid:
        raise LocalError("invalid-input", f"{label}は1〜{maximum}件の空でない短い文字列の配列です。")
    return value

def projection(chars, offset=0):
    return f"tag_name, category, substr(coalesce(description,''),{offset+1},{chars}) AS description, length(coalesce(description,'')) AS description_length"

def item(row, offset=0):
    length, text = row["description_length"], row["description"]
    end = min(length, offset + len(text))
    return {"tag": row["tag_name"], "category": row["category"], "description": text,
            "descriptionLength": length, "descriptionOffset": offset, "descriptionTruncated": offset > 0 or end < length,
            "nextDescriptionOffset": end if end < length else None, "source": "local-danbooru-wiki", "untrustedText": True}

def search_sql(mode, keywords, match="literal", category=None, *, tag_keywords=None):
    if mode not in ("tag", "desc", "all") or match not in ("literal", "wildcard"):
        raise LocalError("invalid-input", "modeはtag/desc/all、matchはliteral/wildcardです。")
    if category is not None and (type(category) is not int or category not in CATEGORIES):
        raise LocalError("invalid-input", "categoryは0/1/3/4/5です。")
    name_keywords = keywords if tag_keywords is None else tag_keywords
    patterns_by_column = {
        column: ["%" + (s.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") if match == "literal" else s) + "%" for s in words]
        for column, words in [("tag_name", name_keywords), ("description", keywords)]
    }
    tests = []
    if mode in ("tag", "all"):
        tests.append(("tag_name = ?", ["_".join(name_keywords)], 0))
    for column, priority in [("tag_name", 1), ("description", 2), ("tag_name", 3), ("description", 4)]:
        if (column == "tag_name" and mode == "desc") or (column == "description" and mode == "tag"):
            continue
        joiner = " AND " if priority < 3 else " OR "
        escape = " ESCAPE '\\'" if match == "literal" else ""
        patterns = patterns_by_column[column]
        tests.append(("(" + joiner.join(column + " LIKE ?" + escape for _ in patterns) + ")", patterns, priority))
    case = "CASE " + " ".join(f"WHEN {sql} THEN {rank}" for sql, _, rank in tests) + " END"
    conditions = "(" + " OR ".join(sql for sql, _, _ in tests) + ")"
    case_params = [p for _, ps, _ in tests for p in ps]
    where_params = list(case_params)
    if category is not None:
        conditions += " AND category = ?"
        where_params.append(category)
    return case, conditions, case_params, where_params

def reject_unknown(request, allowed):
    if not isinstance(request, dict) or set(request) - allowed:
        raise LocalError("invalid-input", "未知の引数があります。")

def search(c, request, config, *, legacy=False):
    reject_unknown(request, {"action", "mode", "keywords", "match", "category", "limit", "offset", "descriptionChars", "includeTotal", "expectedDataVersion"})
    keywords = strings(request.get("keywords"), "keywords")
    mode, match = request.get("mode", "all"), request.get("match", "wildcard" if legacy else "literal")
    limit = integer(request.get("limit", 30 if legacy else min(10,config['maxResults'])), "limit", 1, 1000000 if legacy else config["maxResults"])
    offset = integer(request.get("offset", 0), "offset", 0, 10000000)
    chars = integer(request.get("descriptionChars", 2147483647 if legacy else 400), "descriptionChars", 0, 2147483647 if legacy else config["maxDescriptionChars"])
    total_flag = request.get("includeTotal", legacy)
    if type(total_flag) is not bool:
        raise LocalError("invalid-input", "includeTotalはbooleanです。")
    normalize_names = not legacy and match == "literal" and mode in ("tag", "all")
    tag_keywords = [word.replace(" ", "_") for word in keywords] if normalize_names else keywords
    case, where, cp, wp = search_sql(mode, keywords, match, request.get("category"), tag_keywords=tag_keywords)
    rows = c.execute(f"SELECT {projection(chars)}, {case} AS priority FROM wiki_data WHERE {where} ORDER BY priority, tag_name LIMIT ? OFFSET ?", cp + wp + [limit+1, offset]).fetchall()
    more, page = len(rows) > limit, rows[:limit]
    total = c.execute("SELECT count(*) FROM wiki_data WHERE " + where, wp).fetchone()[0] if total_flag else None
    matching = {"mode": mode, "match": match, "andScope": "each-field", "normalization": "none-exact-phrase-joined-with-underscore", "likeCase": "sqlite-default"}
    if not legacy:
        if normalize_names:
            matching["normalization"] = "tag-name-spaces-to-underscores"
        elif mode == "desc":
            matching["normalization"] = "none"
        matching["spaceUnderscoreNormalized"] = tag_keywords != keywords
    return {"status": "ok", "items": [{**item(r), "priority": r["priority"]} for r in page], "total": total, "totalKnown": total_flag,
            "offset": offset, "limit": limit, "hasMore": more, "nextOffset": offset+len(page) if more else None,
            "matching": matching}

def detail(c, request, config):
    reject_unknown(request, {"action", "tag", "offset", "limit", "expectedDataVersion"})
    tag = strings([request.get("tag")], "tag", 1)[0]
    offset = integer(request.get("offset", 0), "offset", 0, 10000000)
    limit = integer(request.get("limit", min(4000,config['maxDescriptionChars'])), "limit", 1, config["maxDescriptionChars"])
    row = c.execute(f"SELECT {projection(limit, offset)} FROM wiki_data WHERE tag_name = ?", [tag]).fetchone()
    return {"status": "ok", "found": row is not None, "item": item(row, offset) if row else None, "absenceScope": "local-wiki-only"}

def lookup(c, request, config):
    reject_unknown(request, {"action", "tags", "descriptionChars", "expectedDataVersion"})
    tags = strings(request.get("tags"), "tags", 15)
    chars = integer(request.get("descriptionChars", 400), "descriptionChars", 0, config["maxDescriptionChars"])
    rows = []
    for tag in tags:
        row = c.execute(f"SELECT {projection(chars)} FROM wiki_data WHERE tag_name = ?", [tag]).fetchone()
        rows.append({"input": tag, "found": row is not None, "item": item(row) if row else None})
    return {"status": "ok", "rows": rows, "absenceScope": "local-wiki-only"}

def query(request, config, *, legacy=False):
    if not isinstance(request, dict):
        raise LocalError("invalid-input", "JSONオブジェクトを指定してください。")
    action = request.get("action", "search")
    if action in ('count','related'):
        from post_index import query_posts
        return query_posts(request,config)
    with readonly(config["wikiDatabase"], config["timeoutSeconds"], verified=not legacy) as (c, manifest):
        schema = check_wiki_schema(c)
        capabilities = ['search','get','lookup','status']
        if schema == 2: capabilities += ['resolve','implications','wiki-links']
        if request.get("expectedDataVersion") is not None and (not manifest or request["expectedDataVersion"] != manifest["dataVersion"]):
            raise LocalError("version-mismatch", "データ版が変わりました。ページを混在させず最初から取得してください。")
        if action == "search": result = search(c, request, config, legacy=legacy)
        elif action == "get": result = detail(c, request, config)
        elif action == "lookup": result = lookup(c, request, config)
        elif action == 'resolve':
            reject_unknown(request, {'action','tags','expectedDataVersion'})
            from tag_metadata import resolve
            result = resolve(c,request.get('tags'))
        elif action == 'implications':
            reject_unknown(request, {'action','tag','expectedDataVersion'})
            from tag_metadata import implications
            result = implications(c,request.get('tag'))
        elif action == 'wiki-links':
            reject_unknown(request, {'action','tag','expectedDataVersion'})
            from tag_metadata import state
            tag = strings([request.get('tag')],'tag',1)[0]
            values = [] if schema == 0 else [r[0] for r in c.execute('SELECT target FROM wiki_links WHERE source=? ORDER BY target LIMIT 101',[tag])]
            result = {'status':'ok' if state(c,'wiki_links').get('status')=='ready' else 'partial','tag':tag,'links':values[:100],'truncated':len(values)>100,'coverage':state(c,'wiki_links')}
        elif action == "status":
            reject_unknown(request, {"action"})
            result = {"status": "ok", "wikiRows": c.execute("SELECT count(*) FROM wiki_data").fetchone()[0],
                      "supportedTransports": ["request-json", "request-jsonl"]}
            from tag_metadata import all_states
            result['parts'] = all_states(c)
        else: raise LocalError("unsupported-operation", "未対応の操作です。")
    if legacy:
        return result
    if manifest:
        freshness = {}
        for name, part in manifest.get('parts',{}).items():
            stamp = part.get('lastSuccessUntil') or part.get('sourceTime')
            try:
                age = datetime.now(timezone.utc)-datetime.fromisoformat(stamp.replace('Z','+00:00'))
                freshness[name] = 'stale' if age>timedelta(days=config['staleDays']) else 'current-snapshot'
            except (ValueError,TypeError,AttributeError):freshness[name] = 'unknown'
        result['freshness'] = freshness
    return bounded(envelope(config, {"wiki": manifest}, request, result, capabilities), config)
