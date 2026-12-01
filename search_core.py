"""One query implementation for both the legacy CLI and JSON clients."""
from __future__ import annotations
from localdb import LocalError, CATEGORIES, readonly, check_wiki_schema, envelope, bounded
from datetime import datetime, timezone, timedelta

RESOLVE_ARGUMENTS = {'action', 'tags', 'expectedDataVersion', 'includeWiki', 'wikiLimit', 'descriptionChars', 'includeImplications'}
DEFAULT_WIKI_LIMIT = 3
DEFAULT_WIKI_DESCRIPTION_CHARS = 2048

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
    if mode == "desc" and len(keywords) > 1:
        escape = " ESCAPE '\\'" if match == "literal" else ""
        hits = " + ".join(f"(description LIKE ?{escape})" for _ in keywords)
        case = f"CASE coalesce({hits},0) WHEN 0 THEN NULL WHEN {len(keywords)} THEN 2 ELSE 4 END"
        params = list(patterns_by_column["description"])
    else:
        tests = []
        if mode in ("tag", "all"):
            tests.append(("tag_name = ?", ["_".join(name_keywords)], 0))
        for column, priority in [("tag_name", 1), ("description", 2), ("tag_name", 3), ("description", 4)]:
            if (column == "tag_name" and mode == "desc") or (column == "description" and mode == "tag"):
                continue
            if priority >= 3 and len(keywords) == 1:
                continue
            joiner = " AND " if priority < 3 else " OR "
            escape = " ESCAPE '\\'" if match == "literal" else ""
            patterns = patterns_by_column[column]
            tests.append(("(" + joiner.join(column + " LIKE ?" + escape for _ in patterns) + ")", patterns, priority))
        case = "CASE " + " ".join(f"WHEN {sql} THEN {rank}" for sql, _, rank in tests) + " END"
        params = [p for _, ps, _ in tests for p in ps]
    where = " WHERE category=?" if category is not None else ""
    if category is not None:
        params.append(category)
    # OFFSET prevents SQLite from flattening ranked and substituting CASE at
    # every reference. Only keys and ranks flow through sorting/materialization.
    return f"SELECT tag_name, {case} AS priority FROM wiki_data{where} LIMIT -1 OFFSET 0", params


def search_page_sql(ranked, chars, total):
    matched = "SELECT tag_name, priority FROM ranked WHERE priority IS NOT NULL"
    # Only the total variant consumes matched twice.
    materialize = "MATERIALIZED" if total else ""
    sql = f"""WITH ranked AS ({ranked}), matched AS {materialize} ({matched}),
              page AS MATERIALIZED (SELECT * FROM matched ORDER BY priority, tag_name LIMIT ? OFFSET ?)
              SELECT {projection(chars)}, page.priority"""
    if total:
        return sql + """, totals.n AS total FROM (SELECT count(*) AS n FROM matched) totals
                       LEFT JOIN page ON true LEFT JOIN wiki_data USING(tag_name)
                       ORDER BY page.priority, page.tag_name"""
    return sql + " FROM page JOIN wiki_data USING(tag_name) ORDER BY page.priority, page.tag_name"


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
    ranked, params = search_sql(mode, keywords, match, request.get("category"), tag_keywords=tag_keywords)
    sql = search_page_sql(ranked, chars, total_flag)
    rows = c.execute(sql, [*params, limit+1, offset]).fetchall()
    total = rows[0]["total"] if total_flag else None
    if total_flag and rows[0]["priority"] is None:
        rows = []
    more, page = len(rows) > limit, rows[:limit]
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

def resolve_retrieval(request, config):
    """Validate resolve's optional retrieval switches before any row is read.

    wikiLimit/descriptionChars are checked even when no block is requested, so a value's
    acceptance never depends on another flag; ignoring a bad value silently would hide
    a caller bug until includeWiki is switched on. An omitted descriptionChars is clamped
    to the configured maximum instead of being validated, because resolve without the new
    arguments must keep working on a database whose maximum is below the 2048 default.
    """
    include_wiki, include_implications = request.get('includeWiki', False), request.get('includeImplications', False)
    for label, value in (('includeWiki', include_wiki), ('includeImplications', include_implications)):
        if type(value) is not bool:
            raise LocalError('invalid-input', f'{label}はbooleanです。')
    limit = integer(request.get('wikiLimit', DEFAULT_WIKI_LIMIT), 'wikiLimit', 1, 15)
    if 'descriptionChars' in request:
        chars = integer(request['descriptionChars'], 'descriptionChars', 0, config['maxDescriptionChars'])
    else:
        chars = min(DEFAULT_WIKI_DESCRIPTION_CHARS, config['maxDescriptionChars'])
    return include_wiki, include_implications, limit, chars

def canonical_targets(rows, eligible):
    """canonicalTag values in first-appearance order, deduplicated.

    resolve's own row order is reused instead of ORDER BY so that wiki rows and byTag
    keys follow the caller's input order rather than an arbitrary storage order.
    """
    seen, tags = set(), []
    for row in rows:
        tag = row.get('canonicalTag')
        if tag is None or tag in seen or not eligible(row):
            continue
        seen.add(tag)
        tags.append(tag)
    return tags

def resolve_wiki(c, rows, limit, chars):
    """Wiki excerpts for resolved canonicalTags; a missing page still occupies a slot."""
    targets = canonical_targets(rows, lambda row: row['resolution'] == 'resolved')
    shown = targets[:limit]
    items = []
    for tag in shown:
        # canonicalTag is DB-derived, so the public 256-byte tag check of lookup must not
        # be re-applied; an official name longer than that is legitimate input here.
        row = c.execute(f"SELECT {projection(chars)} FROM wiki_data WHERE tag_name = ?", [tag]).fetchone()
        items.append({'input': tag, 'found': row is not None, 'item': item(row) if row else None})
    return {'rows': items, 'omitted': len(targets) - len(shown), 'absenceScope': 'local-wiki-only'}

def resolve_implications(c, rows, schema):
    """Direct active implications per eligible canonicalTag, with the action's coverage shape."""
    from tag_metadata import state
    coverage = state(c, 'implications')
    targets = canonical_targets(rows, lambda row: row['resolution'] == 'resolved' and row['registration'] == 'registered' and row['isDeprecated'] is False)
    by_tag = {}
    for tag in targets:
        # schema 0 has no relation table; the guard is explicit rather than implied by
        # resolve always returning unresolved rows there.
        values = [] if schema != 2 else [r[0] for r in c.execute("SELECT DISTINCT consequent_name FROM tag_implications WHERE antecedent_name=? AND status='active' ORDER BY consequent_name LIMIT 101", [tag])]
        by_tag[tag] = {'impliedTags': values[:100], 'truncated': len(values) > 100}
    return {'status': 'ok' if coverage.get('complete') else 'partial', 'coverage': coverage,
            'directOnly': True, 'changesPrompt': False, 'byTag': by_tag}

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
        if schema == 2: capabilities += ['resolve','implications','wiki-links','resolve-wiki','resolve-implications']
        if request.get("expectedDataVersion") is not None and (not manifest or request["expectedDataVersion"] != manifest["dataVersion"]):
            raise LocalError("version-mismatch", "データ版が変わりました。ページを混在させず最初から取得してください。")
        if action == "search": result = search(c, request, config, legacy=legacy)
        elif action == "get": result = detail(c, request, config)
        elif action == "lookup": result = lookup(c, request, config)
        elif action == 'resolve':
            reject_unknown(request, RESOLVE_ARGUMENTS)
            include_wiki, include_implications, wiki_limit, wiki_chars = resolve_retrieval(request, config)
            from tag_metadata import resolve
            result = resolve(c,request.get('tags'))
            if include_wiki:result['wiki'] = resolve_wiki(c,result['rows'],wiki_limit,wiki_chars)
            if include_implications:result['implications'] = resolve_implications(c,result['rows'],schema)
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
