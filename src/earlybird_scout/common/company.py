"""Company normalization and shared matcher identity."""

import re

_WS = " \t\n\r\f\v"
_WS_SQL = "E' \\t\\n\\r\\f' || chr(11)"


def normalize_company(value):
    if not isinstance(value, str):
        return None
    value = value.strip(_WS)
    return None if value.lower() in ("", "nan", "none", "null") else value


def company_key(name, provider=None, token=None, url="", posting_id=None):
    name = normalize_company(name)
    if name:
        return "name:" + name.lower()
    if normalize_company(provider) and normalize_company(token):
        return "board:" + provider.strip(_WS).lower() + ":" + token.strip(_WS).lower()
    match = re.match(
        r"^(?:[a-z][a-z0-9+.-]*://)?([^/?#]+)(/[^/?#]*)?", (url or "").strip(_WS).lower()
    )
    if match:
        return "url:" + match[1] + (match[2] or "")
    return "posting:" + str(posting_id)


def company_key_sql(alias):
    def clean(field):
        return f"CASE WHEN lower(btrim({alias}.{field}, {_WS_SQL})) NOT IN ('', 'nan', 'none', 'null') THEN lower(btrim({alias}.{field}, {_WS_SQL})) END"

    return f"""COALESCE('name:' || ({clean("company_name")}),
        'board:' || ({clean("application_provider")}) || ':' || ({clean("ats_board_token")}),
        'url:' || substring(lower(btrim({alias}.application_url, {_WS_SQL})) from '^(?:[a-z][a-z0-9+.-]*://)?([^/?#]+(?:/[^/?#]*)?)'),
        'posting:' || {alias}.id::text)"""
