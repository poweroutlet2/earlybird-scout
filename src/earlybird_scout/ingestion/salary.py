"""
Regex-based salary extraction from job posting descriptions.

Pure functions, no network. Accepts HTML, markdown, or plain text and
returns amounts/currency/interval using the same vocabulary as jobspy
ingestion (min_amount/max_amount/currency with yearly/monthly/weekly/
daily/hourly intervals); job_posting stores these annualized in
salary_low/salary_high. Returns None when not confident rather than
guessing.
"""

import html
import re
from dataclasses import dataclass
from typing import Optional, Tuple

from bs4 import BeautifulSoup

CURRENCY_SYMBOLS = {"$": "USD", "£": "GBP", "€": "EUR"}

INTERVAL_MULTIPLIERS = {
    "yearly": 1,
    "monthly": 12,
    "weekly": 52,
    "daily": 260,
    "hourly": 2080,
}

# Interval spellings used by structured ATS feeds, mapped to canonical names.
_INTERVAL_ALIASES = {
    **{name: name for name in INTERVAL_MULTIPLIERS},
    "1 year": "yearly",
    "per year": "yearly",
    "1 month": "monthly",
    "per month": "monthly",
    "1 week": "weekly",
    "per week": "weekly",
    "1 day": "daily",
    "per day": "daily",
    "1 hour": "hourly",
    "per hour": "hourly",
}

# Plausibility windows per interval; anything outside is rejected.
SANITY_BOUNDS = {
    "yearly": (20_000, 1_000_000),
    "monthly": (1_600, 85_000),
    "weekly": (400, 20_000),
    "daily": (75, 4_000),
    "hourly": (8, 500),
}


@dataclass(frozen=True)
class SalaryExtraction:
    min_amount: Optional[float]
    max_amount: Optional[float]
    currency: Optional[str]
    interval: str


_CURRENCY = r"(?<![A-Za-z])(?:USD|EUR|GBP|CAD|AUD|CHF)"
_AMOUNT = r"(?<![\w.])\d[\d,]*(?:\.\d+)?"
# Amount must end at a boundary: whitespace/punct, a glued currency code
# ("$302,840CAD"), or a glued capitalized word ("$202,450Compensation" from
# space-stripped markdown). A trailing comma before a digit is mid-number.
_AMOUNT_TAIL = (
    rf"(?!,\d)(?![ .]\d{{3}}\b)"
    rf"(?=[\s,/;:.)\-‑–—+*\[\]'\"’]|{_CURRENCY}|(?-i:[A-Z])|(?:and|to)\b|$)"
)

_CANDIDATE_RE = re.compile(
    rf"""
    (?:(?P<c1>[$£€])\s*|(?P<code1>{_CURRENCY})\s+)?
    (?P<n1>{_AMOUNT})(?P<k1>[kK]\b)?{_AMOUNT_TAIL}
    (?:\s*(?P<sep>[-‑–—]\s*to\s*[-‑–—]?|-|‑|–|—|to\b|and\b)\s*
        (?:(?P<c2>[$£€])\s*|(?P<code2>{_CURRENCY})\s+)?
        (?P<n2>{_AMOUNT})(?P<k2>[kK]\b)?{_AMOUNT_TAIL}
    )?
    """,
    re.IGNORECASE | re.VERBOSE,
)

# "$26.84/hour to $32.21/hour" -> "$26.84-$32.21/hour" so the range parses.
_REPEATED_PERIOD_SEP_RE = re.compile(
    r"\s*(?:/|per\s+|an?\s+)(?:hrs?|hours?|mos?|months?|yrs?|years?|wks?|weeks?|days?)"
    r"\s+to\s*",
    re.IGNORECASE,
)
# Greenhouse escapes markdown punctuation ("$55,890\- $73,355", "33\.65").
_MARKDOWN_ESCAPE_RE = re.compile(
    r"\\([$`*_{}\[\]()#+\-.!~<>|\"'\\^])"
)

_PERIOD_AFTER_RE = re.compile(
    r"^[,;:\s]*(?:(?:USD|EUR|GBP|CAD|AUD|CHF)\b\s*)?"
    r"(?:/\s*|per\s+|a\s+|an\s+)?"
    r"(yearly|annually|year|yr|annum|monthly|month|mo|"
    r"weekly|week|wk|daily|day|hourly|hour|hrs|hr)\b",
    re.IGNORECASE,
)
_PERIOD_BEFORE_RE = re.compile(
    r"\b(annually|annual|yearly|monthly|weekly|daily|hourly|"
    r"per\s+year|per\s+annum|per\s+month|per\s+week|per\s+day|per\s+hour|"
    r"/yr|/hr|/mo|/wk)\b",
    re.IGNORECASE,
)
_PERIOD_WORD_MAP = {
    "yearly": "yearly",
    "annually": "yearly",
    "annual": "yearly",
    "year": "yearly",
    "yr": "yearly",
    "annum": "yearly",
    "monthly": "monthly",
    "month": "monthly",
    "mo": "monthly",
    "weekly": "weekly",
    "week": "weekly",
    "wk": "weekly",
    "daily": "daily",
    "day": "daily",
    "hourly": "hourly",
    "hour": "hourly",
    "hrs": "hourly",
    "hr": "hourly",
    "per year": "yearly",
    "per annum": "yearly",
    "per month": "monthly",
    "per week": "weekly",
    "per day": "daily",
    "per hour": "hourly",
    "/yr": "yearly",
    "/hr": "hourly",
    "/mo": "monthly",
    "/wk": "weekly",
}

# Salary-ish words that anchor an otherwise ambiguous amount.
_ANCHOR_RE = re.compile(
    r"\b(salaries|salary|compensation|comp|pay|pays|wage|wages|"
    r"earning|earnings|income)\b",
    re.IGNORECASE,
)
# Perk/money words that, when nearer the amount than an anchor, win instead.
_PERK_RE = re.compile(
    r"\b(stipend|gift|relocation|signing|bonus|equity|grant|budget|"
    r"allowance|card|revenue|funding|raised|mileage|perks?)\b",
    re.IGNORECASE,
)
# Words right after an amount (allowing a period/currency/skip-word in
# between) that disqualify it as salary.
_NEGATIVE_AFTER_RE = re.compile(
    r"^\s*(?:[\w/]+\s+){0,2}"
    r"(gift\s*card|giftcard|stipend|employees|people|customers|users|"
    r"subscribers|students|patients|million|billion|trillion|revenue|"
    r"funding|valuation|raised|series|budget|grant|prize|award|miles|"
    r"points)\b",
    re.IGNORECASE,
)
# "50M", "100 million": magnitudes we never interpret as salary.
_MULTIPLIER_AFTER_RE = re.compile(
    r"^\s*(?:[mb](?![a-z0-9])|mm(?![a-z0-9])|million|billion|trillion)",
    re.IGNORECASE,
)
# "403(b)", "401(k)": letter-in-parens directly after a number.
_LETTER_PAREN_RE = re.compile(r"^\s*\(\s*[a-z]\s*\)", re.IGNORECASE)
_UP_TO_RE = re.compile(r"up\s+to\s*$", re.IGNORECASE)
_CURRENCY_SUFFIX_RE = re.compile(r"^\s*\(?\s*(USD|EUR|GBP|CAD|AUD|CHF)")


def to_plain_text(description: Optional[str]) -> Optional[str]:
    if not description or not isinstance(description, str):
        return None
    text = description
    if "<" in text and ">" in text:
        text = BeautifulSoup(text, "html.parser").get_text(" ", strip=True)
    text = html.unescape(text)
    text = _MARKDOWN_ESCAPE_RE.sub(r"\1", text)
    return re.sub(r"\s+", " ", text).strip() or None


def _fits(values, interval: str) -> bool:
    low, high = SANITY_BOUNDS[interval]
    return all(low <= v <= high for v in values)


def _parse_amount(num: str, k_suffix: Optional[str]) -> float:
    value = float(num.replace(",", ""))
    if k_suffix:
        value *= 1000
    return value


def _period_after(text: str, end: int) -> Optional[str]:
    m = _PERIOD_AFTER_RE.match(text[end : end + 20])
    return _PERIOD_WORD_MAP.get(m.group(1).lower()) if m else None


def _period_before(before: str) -> Optional[str]:
    m = _PERIOD_BEFORE_RE.search(before)
    return _PERIOD_WORD_MAP.get(m.group(1).lower()) if m else None


def _anchored_near(text: str, start: int) -> bool:
    """An anchor word is the nearest salary-vs-perk cue before the amount."""
    window = text[max(0, start - 45) : start]
    last_anchor = None
    for m in _ANCHOR_RE.finditer(window):
        last_anchor = m
    last_perk = None
    for m in _PERK_RE.finditer(window):
        last_perk = m
    return last_anchor is not None and (
        last_perk is None or last_anchor.start() > last_perk.start()
    )


def _evaluate_candidate(m: re.Match, text: str) -> Optional[SalaryExtraction]:
    n1, k1 = m.group("n1"), m.group("k1")
    tail1 = text[m.end("k1") if k1 else m.end("n1") :][:15]
    if _MULTIPLIER_AFTER_RE.match(tail1) or _LETTER_PAREN_RE.match(tail1):
        return None
    if k1 and n1.replace(",", "") == "401":
        return None
    v1 = _parse_amount(n1, k1)

    v2 = None
    if m.group("n2"):
        k2 = m.group("k2")
        tail2 = text[m.end("k2") if k2 else m.end("n2") :][:15]
        if _MULTIPLIER_AFTER_RE.match(tail2) or _LETTER_PAREN_RE.match(tail2):
            return None
        v2 = _parse_amount(m.group("n2"), k2)

    c1 = CURRENCY_SYMBOLS.get(m.group("c1")) or (
        m.group("code1").upper() if m.group("code1") else None
    )
    c2 = CURRENCY_SYMBOLS.get(m.group("c2")) or (
        m.group("code2").upper() if m.group("code2") else None
    )
    currency = c1 or c2
    if c1 and c2 and c1 != c2:
        return None

    after = text[m.end() : m.end() + 25]
    if _NEGATIVE_AFTER_RE.search(after):
        return None
    if currency is None:
        suffix = _CURRENCY_SUFFIX_RE.match(after)
        if suffix:
            currency = suffix.group(1).upper()

    before = text[max(0, m.start() - 60) : m.start()]
    anchored = bool(_ANCHOR_RE.search(before))
    interval = _period_after(text, m.end()) or _period_before(before)

    if v2 is not None:
        if not (currency or anchored or interval):
            return None
        if v1 > v2:
            return None
    else:
        if not (_anchored_near(text, m.start()) or (currency and interval)):
            return None

    if interval is None:
        if _fits([v1] if v2 is None else [v1, v2], "yearly"):
            interval = "yearly"
        elif currency and anchored and _fits([v1] if v2 is None else [v1, v2], "hourly"):
            interval = "hourly"
        else:
            return None
    elif not _fits([v1] if v2 is None else [v1, v2], interval):
        return None

    min_amount = v1
    max_amount = v2
    if v2 is None and _UP_TO_RE.search(text[max(0, m.start() - 12) : m.start()]):
        min_amount, max_amount = None, min_amount
    return SalaryExtraction(min_amount, max_amount, currency, interval)


def extract_salary(description: Optional[str]) -> Optional[SalaryExtraction]:
    text = to_plain_text(description)
    if not text:
        return None
    text = _REPEATED_PERIOD_SEP_RE.sub("-", text)
    for m in _CANDIDATE_RE.finditer(text):
        extraction = _evaluate_candidate(m, text)
        if extraction is not None:
            return extraction
    return None


def annualize(
    min_amount: Optional[float], max_amount: Optional[float], interval: Optional[str]
) -> Tuple[Optional[int], Optional[int]]:
    """Annualize amounts; raises KeyError for an unrecognized interval."""
    multiplier = INTERVAL_MULTIPLIERS[_INTERVAL_ALIASES[(interval or "").lower()]]
    return (
        int(round(min_amount * multiplier)) if min_amount is not None else None,
        int(round(max_amount * multiplier)) if max_amount is not None else None,
    )


def extract_annualized_usd(
    description: Optional[str],
) -> Tuple[Optional[int], Optional[int]]:
    """(salary_low, salary_high) for job_posting; non-USD matches are ignored."""
    extraction = extract_salary(description)
    if extraction is None or extraction.currency not in (None, "USD"):
        return None, None
    return annualize(extraction.min_amount, extraction.max_amount, extraction.interval)
