"""Resolve one public metadata request per unnamed board."""

import re
import time
from html import unescape
from urllib.parse import quote, unquote

import requests
from earlybird_scout.common.company import normalize_company


_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)
_resolved = {}


def _fetch(url):
    for attempt in range(2):
        try:
            response = requests.get(url, timeout=10)
            if response.status_code == 429 or response.status_code >= 500:
                raise requests.HTTPError(f"HTTP {response.status_code}")
            response.raise_for_status()
            return response
        except requests.RequestException:
            if attempt:
                raise
            time.sleep(2)


def _metadata_name(provider, token):
    escaped = quote(token, safe="")
    urls = {
        "greenhouse": f"https://boards-api.greenhouse.io/v1/boards/{escaped}",
        "ashby": f"https://jobs.ashbyhq.com/{escaped}",
        "lever": f"https://jobs.lever.co/{escaped}",
    }
    response = _fetch(urls[provider])
    if provider == "greenhouse":
        return normalize_company(response.json().get("name"))
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(response.text, "html.parser")
    meta = soup.find("meta", property="og:site_name")
    name = normalize_company(unescape(meta.get("content", ""))) if meta else None
    if not name and soup.title:
        name = soup.title.get_text(" ", strip=True)
        name = re.sub(r"^(?:Careers at|Jobs at)\s+", "", name, flags=re.I)
        name = re.sub(
            r"\s*(?:[-|–] Jobs|[-|–] Careers|[-|–] Ashby|[-|–] Lever).*$",
            "",
            name,
            flags=re.I,
        )
        name = re.sub(r"\s+(?:Jobs|Careers)$", "", name, flags=re.I)
        name = normalize_company(unescape(name))
    return name


def resolve_company_name(provider, token):
    """Return (name, method). Only metadata results are cached; a board_token
    fallback is retried on the next call so a transient failure isn't frozen."""
    token = unquote(token)
    if (provider, token) in _resolved:
        return _resolved[(provider, token)]
    try:
        name = _metadata_name(provider, token)
        if (
            name
            and name.lower() not in ("ashby", "lever", "jobs", "careers", "job board")
            and not _UUID_RE.match(name)
        ):
            _resolved[(provider, token)] = (name, provider + "_metadata")
            return _resolved[(provider, token)]
    except (requests.RequestException, ValueError, KeyError):
        pass
    return re.sub(r"[-_.]+", " ", token).strip().title(), "board_token"


resolve_company_name.cache_clear = _resolved.clear
