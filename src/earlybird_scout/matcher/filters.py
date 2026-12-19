import re
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Dict, List, Optional, Tuple

from earlybird_scout.common.remote import (
    is_us_location,
    location_restricts_to_non_us,
    title_restricts_to_non_us,
    location_claims_remote,
    location_text_is_remote,
)
from earlybird_scout.matcher.config import (
    AGGREGATOR_COMPANIES,
    CAMPUS_KEYWORDS,
    LEVEL_INTERNSHIP,
    LEVEL_ENTRY,
    LEVEL_MID,
    LEVEL_SENIOR,
    INTERNSHIP_KEYWORDS,
    ENTRY_LEVEL_KEYWORDS,
    MID_LEVEL_KEYWORDS,
    SENIOR_LEVEL_KEYWORDS,
    SENIOR_TITLE_PHRASES,
    TITLE_ABBREVIATIONS,
    TITLE_STEMS,
    TITLE_SYNONYMS,
    TITLE_STOPWORDS,
    TITLE_LEVEL_WORDS,
)
from earlybird_scout.matcher.locations import location_metros
from earlybird_scout.matcher.types import PartialJobData, SearchMatchData

# Words that never count toward search-title matching.
_TITLE_IGNORE_WORDS = TITLE_STOPWORDS | TITLE_LEVEL_WORDS


def normalize_title_tokens(title: Optional[str]) -> List[str]:
    """Normalize a job title into comparable tokens.

    Lowercases, splits on punctuation/whitespace (keeping + and # so "c++" and
    "c#" survive) and expands common abbreviations ("sr" -> "senior",
    "swe" -> "software engineer") and stems ("engineering" -> "engineer").
    """
    if not title:
        return []
    tokens = re.findall(r"[a-z0-9#+]+", title.lower())
    expanded: List[str] = []
    for token in tokens:
        expansion = TITLE_ABBREVIATIONS.get(token)
        if expansion:
            expanded.extend(expansion.split())
        else:
            expanded.append(TITLE_STEMS.get(token, token))
    return expanded


def _word_variants(word: str) -> set:
    """Crude singular/plural variants so "engineer" matches "engineers"."""
    variants = {word}
    if len(word) > 3 and word.endswith("s") and not word.endswith(("ss", "us", "is")):
        variants.add(word[:-1])
    elif len(word) > 2 and not word.endswith("s"):
        variants.add(word + "s")
    return variants


@lru_cache(maxsize=4096)
def _word_pattern(keyword_lower: str) -> re.Pattern:
    return re.compile(rf"\b{re.escape(keyword_lower)}\b")


def _contains_word(text_lower: str, keyword_lower: str) -> bool:
    """Word-boundary match on already-lowercased text and keyword."""
    if not text_lower or not keyword_lower:
        return False
    return bool(_word_pattern(keyword_lower).search(text_lower))


# Characters treated as interchangeable word separators inside a keyword:
# the ASCII hyphen (the case this fix exists for), whitespace, underscore,
# soft hyphen and the unicode dash range.
_SEPARATOR_CLASS = r"[\s_\-\u00ad\u2010-\u2015]"

# A keyword is eligible for separator-insensitive matching only when it is made
# purely of alphanumeric tokens joined by separators. Keywords carrying other
# punctuation ("node.js", "c++") keep their exact-match behavior.
_SEPARATOR_ONLY_KEYWORD_RE = re.compile(
    rf"^[^\W_]+(?:{_SEPARATOR_CLASS}+[^\W_]+)*$", re.UNICODE
)


@lru_cache(maxsize=512)
def _separator_insensitive_pattern(keyword: str) -> Optional[re.Pattern]:
    """Compile a keyword into a pattern that ignores separators between its letters.

    The keyword is reduced to its bare letters and an optional separator run is
    allowed between EVERY pair of adjacent letters. Token structure is therefore
    discarded: "frontend", "front end" and "front-end" all compile to the same
    pattern, which is what makes matching work in both directions when the stored
    keyword is a single token and the job title splits it (or vice versa).

    The cost of discarding token structure is that a keyword can also match a
    split the user did not intend, e.g. "salesforce" matches "Sales Force",
    "network" matches "Net Work", "internship" matches "Intern Ship". This is
    accepted because for a single-token keyword there is no way to know where the
    intended split lies. Callers limit the blast radius by using this only on
    short fields (title, company name), never on the description.

    The lookarounds anchor the match to alphanumeric boundaries, so "staff" still
    does not match "staffing". They are not exactly `\\b`: `\\b` counts "_" as a
    word character, these treat it as a boundary, so "staff" matches
    "staff_engineer" here. That is intentional and consistent with "_" being a
    separator.

    Returns None when the keyword is not eligible for loosened matching.
    """
    normalized = keyword.strip().lower()
    if not _SEPARATOR_ONLY_KEYWORD_RE.match(normalized):
        return None

    letters = re.sub(rf"{_SEPARATOR_CLASS}+", "", normalized)
    body = f"{_SEPARATOR_CLASS}*".join(re.escape(char) for char in letters)
    return re.compile(rf"(?<![^\W_]){body}(?![^\W_])", re.UNICODE)


def _contains_ignoring_separators(text_lower: str, keyword_lower: str) -> bool:
    """Word-boundary match tolerant of hyphen/space differences.

    Lets an exclude keyword written "frontend" match a title written "Front-End"
    or "Front End", and the reverse. For an eligible keyword the compiled pattern
    is a strict superset of `\\bkeyword\\b`, so the strict helper is only needed
    as the fallback for keywords carrying non-separator punctuation.
    """
    if not text_lower or not keyword_lower:
        return False
    pattern = _separator_insensitive_pattern(keyword_lower)
    if pattern is None:
        return _contains_word(text_lower, keyword_lower)
    return bool(pattern.search(text_lower))


def _text_contains_any_keyword(text: str, keywords: List[str]) -> bool:
    """Check if text contains any of the given keywords with word boundaries (case-insensitive)."""
    if not text or not keywords:
        return False
    text_lower = text.lower()
    return any(
        _contains_word(text_lower, keyword.strip().lower()) for keyword in keywords
    )


def _padded_title(title: Optional[str]) -> str:
    return f" {' '.join(normalize_title_tokens(title))} "


@lru_cache(maxsize=None)
def _padded_keyword(keyword: str) -> str:
    return f" {' '.join(normalize_title_tokens(keyword))} "


def _padded_has_keywords(padded_title: str, keywords: List[str]) -> bool:
    """Word-boundary keyword match on a normalized, space-padded title.

    Both sides go through the same normalization (lowercase, punctuation
    stripped, abbreviations expanded), then keywords must appear as whole
    words/phrases: "intern" does not match "Internal", "mid" does not match
    "Midwest", "lead" does not match "Leader", but "Sr." matches "sr" and
    "Mid-Level" matches "mid level".
    """
    for keyword in keywords:
        padded = _padded_keyword(keyword)
        if padded.strip() and padded in padded_title:
            return True
    return False


_LEVEL_KEYWORDS = {
    LEVEL_INTERNSHIP: INTERNSHIP_KEYWORDS,
    LEVEL_ENTRY: ENTRY_LEVEL_KEYWORDS,
    LEVEL_MID: MID_LEVEL_KEYWORDS,
    LEVEL_SENIOR: SENIOR_LEVEL_KEYWORDS + SENIOR_TITLE_PHRASES,
}


def _title_levels(title: Optional[str]) -> frozenset:
    """Levels a title qualifies for.

    A title with no level keyword at all (just "Software Engineer") counts as
    entry and mid level, since many such roles never state a level. Campus or
    new-grad markers count as an explicit entry signal, so searches that
    exclude entry/intern do not receive campus roles.
    """
    if not title:
        return frozenset()
    padded = _padded_title(title)
    explicit = {
        level
        for level, keywords in _LEVEL_KEYWORDS.items()
        if _padded_has_keywords(padded, keywords)
    }
    if _signals_campus_hiring(padded):
        explicit.add(LEVEL_ENTRY)
    if not explicit:
        return frozenset({LEVEL_ENTRY, LEVEL_MID})
    return frozenset(explicit)


# Cohort markers that only appear in campus hiring titles. Any 20xx year
# counts: separating future from past start dates would make both the behavior
# and its tests drift over time.
_CAMPUS_CLASS_OF_RE = re.compile(r"\bclass\s+of\s+20\d\d\b")
_CAMPUS_DATE_RE = re.compile(
    r"\b(?:january|february|march|april|may|june|july|august|september"
    r"|october|november|december|spring|summer|fall|winter)\s+20\d\d\b"
)


def _signals_campus_hiring(padded_title: str) -> bool:
    """Campus/new-grad markers: keyword phrases, "class of 20xx", or a
    month/season plus year start date like "July 2027" / "Summer 2027"."""
    return (
        _padded_has_keywords(padded_title, CAMPUS_KEYWORDS)
        or _CAMPUS_CLASS_OF_RE.search(padded_title) is not None
        or _CAMPUS_DATE_RE.search(padded_title) is not None
    )


def _significant_tokens(phrase: str) -> Tuple[str, ...]:
    return tuple(
        t for t in normalize_title_tokens(phrase) if t not in _TITLE_IGNORE_WORDS
    )


def _phrase_pattern(phrase: str) -> re.Pattern:
    """Contiguous, separator- and plural-tolerant pattern over normalized titles."""
    letters = "".join(_significant_tokens(phrase))
    body = r"[\s\-]*".join(re.escape(c) for c in letters)
    return re.compile(rf"(?<![a-z0-9]){body}s?(?![a-z0-9])")


_SYNONYM_PHRASES = tuple(
    (_significant_tokens(canonical), tuple(synonyms))
    for canonical, synonyms in TITLE_SYNONYMS.items()
)


@lru_cache(maxsize=None)
def _required_title_tokens(search_title: Optional[str]) -> Tuple[str, ...]:
    """Significant words of a search title (level words and stopwords dropped)."""
    return tuple(
        t
        for t in normalize_title_tokens(search_title)
        if t not in _TITLE_IGNORE_WORDS
    )


@lru_cache(maxsize=None)
def _synonym_patterns(search_title: Optional[str]) -> Tuple[re.Pattern, ...]:
    """Patterns for configured synonyms of the search's exact phrase."""
    required = _required_title_tokens(search_title)
    return tuple(
        _phrase_pattern(synonym)
        for canonical, synonyms in _SYNONYM_PHRASES
        if canonical == required
        for synonym in synonyms
    )


def _word_matches_token(word: str, token: str) -> bool:
    """Match one required word against one title token, tolerating plurals
    ("engineers") and word-boundary containment for tokens that keep their
    punctuation ("c++" inside "c++developer")."""
    variants = _word_variants(word)
    if not variants.isdisjoint(_word_variants(token)):
        return True
    return any(_contains_ignoring_separators(token, v) for v in variants)


def _phrase_matches_from(
    required: Tuple[str, ...], i: int, title: Tuple[str, ...], j: int
) -> bool:
    if i == len(required):
        return True
    if j == len(title):
        return False
    if _word_matches_token(required[i], title[j]) and _phrase_matches_from(
        required, i + 1, title, j + 1
    ):
        return True
    # One required word spans two title tokens: "frontend" vs "front end".
    if (
        j + 1 < len(title)
        and _word_matches_token(required[i], title[j] + title[j + 1])
        and _phrase_matches_from(required, i + 1, title, j + 2)
    ):
        return True
    # Two required words compound into one title token: "front end" vs
    # "frontend".
    if (
        i + 1 < len(required)
        and _word_matches_token(required[i] + required[i + 1], title[j])
        and _phrase_matches_from(required, i + 2, title, j + 1)
    ):
        return True
    return False


def _required_tokens_match(
    title_tokens: Tuple[str, ...], required: Tuple[str, ...]
) -> bool:
    """True when the search's significant words appear as a contiguous,
    in-order phrase in the job title.

    Both sides are reduced to significant words (level words and stopwords
    dropped), so "software engineer" matches "Sr. Software Engineer" and
    "Software Engineer II", but "Lead Electrical Engineer - Data Centers" no
    longer matches "data engineer" even though both words are present.
    """
    if not required:
        return False
    return any(
        _phrase_matches_from(required, 0, title_tokens, j)
        for j in range(len(title_tokens))
    )


def _title_ok(
    title_significant: Tuple[str, ...],
    title_norm: str,
    required: Tuple[str, ...],
    synonym_patterns: Tuple[re.Pattern, ...],
) -> bool:
    return _required_tokens_match(title_significant, required) or any(
        p.search(title_norm) for p in synonym_patterns
    )


def _excluded_by(
    title_lower: str, company_lower: str, keywords: Tuple[str, ...]
) -> bool:
    """True when any (lowercased) exclude keyword hits the job title or company.

    The description is deliberately not checked: words like "staff" or
    "frontend" appear in the body of most postings and are not a signal about
    the role itself. Title and company use separator-insensitive matching, so
    an exclude of "frontend" also catches "Front-End" / "Front End" titles.
    """
    return any(
        _contains_ignoring_separators(title_lower, keyword)
        or _contains_ignoring_separators(company_lower, keyword)
        for keyword in keywords
    )


def _clean_keywords(keywords: Optional[List[str]]) -> Tuple[str, ...]:
    return tuple(k.strip().lower() for k in keywords or [] if k and k.strip())


def _apply_exclude_filter(job: Dict[str, Any], exclude_keywords: List[str]) -> bool:
    """Return True if the job should be excluded by the exclude keywords."""
    return _excluded_by(
        (job.get("title") or "").lower(),
        (job.get("company_name") or "").lower(),
        _clean_keywords(exclude_keywords),
    )


def _is_remote(job: Dict[str, Any]) -> bool:
    """Check if a job is remote.

    Trusts a stored is_remote=True. A stored False is overridden only when the
    location itself positively claims remote ("Remote - USA") with no
    hybrid/on-site/negation wording, which repairs rows classified before the
    ingestion fix. When the flag is unset, falls back to the location text
    only; the description is never parsed, and a posting with no signal at all
    keeps the legacy default of remote.
    """
    is_remote_flag = job.get("is_remote")
    if is_remote_flag:
        return True
    if is_remote_flag is not None:
        return location_claims_remote(job.get("location"))
    return location_text_is_remote(job.get("location"))


_US_STATE_ABBRS = {
    "al",
    "ak",
    "az",
    "ar",
    "ca",
    "co",
    "ct",
    "de",
    "fl",
    "ga",
    "hi",
    "id",
    "il",
    "in",
    "ia",
    "ks",
    "ky",
    "la",
    "me",
    "md",
    "ma",
    "mi",
    "mn",
    "ms",
    "mo",
    "mt",
    "ne",
    "nv",
    "nh",
    "nj",
    "nm",
    "ny",
    "nc",
    "nd",
    "oh",
    "ok",
    "or",
    "pa",
    "ri",
    "sc",
    "sd",
    "tn",
    "tx",
    "ut",
    "vt",
    "va",
    "wa",
    "wv",
    "wi",
    "wy",
    "dc",
}

_US_STATE_NAMES = [
    "alabama",
    "alaska",
    "arizona",
    "arkansas",
    "california",
    "colorado",
    "connecticut",
    "delaware",
    "florida",
    "georgia",
    "hawaii",
    "idaho",
    "illinois",
    "indiana",
    "iowa",
    "kansas",
    "kentucky",
    "louisiana",
    "maine",
    "maryland",
    "massachusetts",
    "michigan",
    "minnesota",
    "mississippi",
    "missouri",
    "montana",
    "nebraska",
    "nevada",
    "new hampshire",
    "new jersey",
    "new mexico",
    "new york",
    "north carolina",
    "north dakota",
    "ohio",
    "oklahoma",
    "oregon",
    "pennsylvania",
    "rhode island",
    "south carolina",
    "south dakota",
    "tennessee",
    "texas",
    "utah",
    "vermont",
    "virginia",
    "washington",
    "west virginia",
    "wisconsin",
    "wyoming",
    "district of columbia",
]


def _location_has_us_state(location: str) -> bool:
    """Detect a US state abbreviation (e.g. ", TX") or full state name.

    Two-letter state codes double as ordinary words ("in", "or", "me", "hi",
    "ok"), so an abbreviation only counts when it looks like a state code:
    uppercase anywhere ("NYC, NY") or lowercase directly after a comma
    ("Austin, tx"). Full state names always count ("Remote in Indiana").
    """
    if not location:
        return False
    for match in re.finditer(r"(?<![A-Za-z])([A-Za-z]{2})(?![A-Za-z])", location):
        token = match.group(1)
        if token.lower() not in _US_STATE_ABBRS:
            continue
        if token.isupper():
            return True
        if re.search(r",\s*$", location[: match.start()]):
            return True
    return _text_contains_any_keyword(location.lower(), _US_STATE_NAMES)


_NON_US_COUNTRIES = [
    "india",
    "canada",
    "uk",
    "united kingdom",
    "europe",
    "emea",
    "asia",
    "apac",
    "australia",
    "new zealand",
    "brazil",
    "argentina",
    "chile",
    "colombia",
    "peru",
    "mexico",
    "costa rica",
    "china",
    "japan",
    "south korea",
    "singapore",
    "hong kong",
    "taiwan",
    "philippines",
    "indonesia",
    "thailand",
    "vietnam",
    "malaysia",
    "germany",
    "france",
    "spain",
    "italy",
    "netherlands",
    "belgium",
    "switzerland",
    "austria",
    "portugal",
    "greece",
    "ireland",
    "finland",
    "sweden",
    "norway",
    "denmark",
    "poland",
    "czechia",
    "czech republic",
    "romania",
    "hungary",
    "turkey",
    "russia",
    "israel",
    "uae",
    "dubai",
    "saudi arabia",
    "egypt",
    "nigeria",
    "kenya",
    "south africa",
    "pakistan",
    "bangladesh",
    "sri lanka",
    "latam",
    "latin america",
    "south america",
    "central america",
    "caribbean",
]

_REGION_RE = re.compile(r"\bnorth america\b|(?<!las )\bamericas\b|\bn?amer\b", re.I)
_AMERICAS_NON_US = [
    "canada",
    "mexico",
    "latam",
    "latin america",
    "south america",
    "central america",
    "caribbean",
    "brazil",
    "argentina",
    "chile",
    "colombia",
    "peru",
    "costa rica",
]


def _is_us_based(job: Dict[str, Any]) -> bool:
    """Check if job is US-based.

    A job is considered US-based if:
    - location is empty, OR
    - location explicitly names the US (us, united states, usa), OR
    - location names a US state (e.g. "Austin, TX", "New York, NY"), OR
    - location is just "Remote", OR
    - as a last-resort fallback when the location is ambiguous, the description
      mentions US indicators (united states, usa).

    HARD VETO: if the location explicitly names a non-US country AND does not
    also name the US (or a US state), the job is never US-based regardless of
    what the description says. This prevents jobs like "Germany - Remote" or
    "Canada - Remote; EMEA" from sneaking through just because their description
    happens to mention the United States.
    """
    if title_restricts_to_non_us(job.get("title")):
        return False
    location = job.get("location") or ""
    if not location:
        return True

    location_lower = location.lower()
    location_has_us = bool(re.search(r"\b(us|united states|usa)\b", location_lower))
    location_has_us_state = _location_has_us_state(location)

    if location_has_us or location_has_us_state:
        return True

    # "North America" / "Americas" are US-eligible unless the same string
    # also names a non-US country in the Americas (Canada-only, LATAM-only).
    if _REGION_RE.search(location):
        return not _text_contains_any_keyword(location, _AMERICAS_NON_US)

    if _text_contains_any_keyword(location, _NON_US_COUNTRIES):
        return False

    if location_lower.strip() in ("remote", "anywhere"):
        return True

    if "description_us" in job:
        return job["description_us"]
    return bool(
        re.search(r"\b(united states|usa)\b", (job.get("description") or "").lower())
    )


@dataclass(frozen=True)
class _PreparedJob:
    """Per-job work done once, shared across every search."""

    job: PartialJobData
    is_remote: bool
    us_location: bool
    metros: frozenset[str]
    title_lower: str
    description_lower: str
    company_lower: str
    title_significant: Tuple[str, ...]
    title_norm: str
    levels: frozenset


@dataclass(frozen=True)
class _PreparedSearch:
    owner_id: int
    remote_ok: bool
    metros: Optional[frozenset[str]]
    required_title: Tuple[str, ...]
    synonym_patterns: Tuple[re.Pattern, ...]
    exclude: Tuple[str, ...]
    levels: Tuple[str, ...]


def _is_aggregator(job: Dict[str, Any]) -> bool:
    return any(
        (job.get(field) or "").lower() in AGGREGATOR_COMPANIES
        for field in ("company_name", "ats_board_token")
    )


def _prepare_job(job: PartialJobData) -> Optional[_PreparedJob]:
    """Tokenize a job once; None when it can never match.

    Remote jobs must be US-eligible; non-remote jobs must name a US
    location or a registered metro. Search preferences narrow these later.
    """
    if _is_aggregator(job):
        return None
    is_remote = _is_remote(job)
    us_location = is_us_location(job.get("location"))
    metros = location_metros(job.get("location")) if not is_remote else frozenset()
    if is_remote:
        if not _is_us_based(job) or location_restricts_to_non_us(job.get("location")):
            return None
    elif not us_location and not metros:
        return None
    title = job.get("title")
    title_tokens = normalize_title_tokens(title)
    return _PreparedJob(
        job=job,
        is_remote=is_remote,
        us_location=us_location,
        metros=metros,
        title_lower=(title or "").lower(),
        description_lower=(job.get("description") or "").lower(),
        company_lower=(job.get("company_name") or "").lower(),
        title_significant=_significant_tokens(title),
        title_norm=" ".join(title_tokens),
        levels=_title_levels(title),
    )


_LEVELS = (LEVEL_INTERNSHIP, LEVEL_ENTRY, LEVEL_MID, LEVEL_SENIOR)


def split_csv(value: Optional[str]) -> List[str]:
    """Split a comma-separated string into stripped, non-empty tokens."""
    if not value:
        return []
    return [token for token in (t.strip() for t in value.split(",")) if token]


def _prepare_search(search: SearchMatchData | dict[str, Any]) -> _PreparedSearch:
    levels = search.get("level")
    if isinstance(levels, str):
        levels = split_csv(levels)
    # Unknown names (e.g. "any") would otherwise reject every posting.
    levels = [level for level in levels or [] if level in _LEVELS]
    return _PreparedSearch(
        owner_id=search.get("owner_id", search.get("user_id", 0)),
        remote_ok=search.get("remote_ok", True),
        # NULL metros means "on-site anywhere in the US".
        metros=frozenset(search["metros"]) if search.get("metros") is not None else None,
        required_title=_required_title_tokens(search.get("job_title")),
        synonym_patterns=_synonym_patterns(search.get("job_title")),
        exclude=_clean_keywords(search.get("exclude")),
        levels=tuple(levels),
    )


_prepare_subscription = _prepare_search


def _location_matches(job: _PreparedJob, sub: _PreparedSearch) -> bool:
    if job.is_remote:
        return sub.remote_ok
    if sub.metros is None:
        return job.us_location
    return not job.metros.isdisjoint(sub.metros)


def _level_matches(job: _PreparedJob, sub: _PreparedSearch) -> bool:
    return not sub.levels or any(level in job.levels for level in sub.levels)


def _job_passes_filters(job: _PreparedJob, sub: _PreparedSearch) -> bool:
    if not _location_matches(job, sub):
        return False
    if not _title_ok(
        job.title_significant,
        job.title_norm,
        sub.required_title,
        sub.synonym_patterns,
    ):
        return False
    if _excluded_by(job.title_lower, job.company_lower, sub.exclude):
        return False
    return _level_matches(job, sub)


def job_matches_search(
    job: PartialJobData | Dict[str, Any], search: SearchMatchData | Dict[str, Any]
) -> bool:
    prepared_job = _prepare_job(job)
    if prepared_job is None:
        return False
    return _job_passes_filters(prepared_job, _prepare_search(search))
