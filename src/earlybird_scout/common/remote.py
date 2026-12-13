"""Shared remote-work text detection used by ingestion and the matcher."""

import re
from typing import Optional

REMOTE_WORD_RE = re.compile(r"\bremot(?:e|ely)\b", re.I)
REMOTE_PHRASE_RE = re.compile(
    r"\bremote\s+(?:position|role|job|work|opportunity|employment|opening)\b"
    r"|\b(?:fully|100%|all)[- ]remote\b"
    r"|\bwork(?:ing)?[- ]from[- ]home\b"
    r"|\bwfh\b"
    r"|\bremote\s*\([^)]{0,30}\)",
    re.I,
)
REMOTE_NEGATION_RE = re.compile(
    r"\b(?:not|no|non|never|nor|cannot|can't|won't|don't|doesn't|didn't|"
    r"isn't|aren't|wouldn't|shouldn't|couldn't|mustn't)\b"
    r"[^.;\n]{0,40}?\bremot(?:e|ely)\b"
    r"|\bremot(?:e|ely)\b[^.;\n]{0,40}?\b(?:not\s+available|"
    r"not\s+offered|not\s+possible|not\s+supported|not\s+permitted|"
    r"not\s+an\s+option|not\s+considered|unavailable)\b",
    re.I,
)
NON_REMOTE_WORKPLACE_RE = re.compile(
    r"\b(?:hybrid|on[\s-]?site|in[\s-]?office|in[\s-]?person|office[\s-]based)\b",
    re.I,
)
_NON_REMOTE_WORKPLACE_TOKENS = (
    "hybrid",
    "onsite",
    "on-site",
    "on site",
    "office",
    "in-person",
    "on-premise",
)

REMOTE_REGION_LOCATION_RE = re.compile(
    r"^\s*(?:north\s+america|(?:the\s+)?americas)\s*$"
    r"|\banywhere\s+(?:in\s+(?:the\s+)?)?(?:u\.?s\.?a?\.?|united\s+states)\b",
    re.I,
)


def workplace_type_remote(workplace_type: Optional[str]) -> Optional[bool]:
    if not workplace_type or not workplace_type.strip():
        return None
    value = workplace_type.strip().lower()
    if any(token in value for token in _NON_REMOTE_WORKPLACE_TOKENS):
        return False
    if "remote" in value:
        return True
    return None


def mentions_remote(text: Optional[str]) -> bool:
    return bool(
        text
        and (REMOTE_WORD_RE.search(text) or REMOTE_PHRASE_RE.search(text))
        and not NON_REMOTE_WORKPLACE_RE.search(text)
    )


def location_claims_remote(location: Optional[str]) -> bool:
    if not location or REMOTE_NEGATION_RE.search(location):
        return False
    if NON_REMOTE_WORKPLACE_RE.search(location):
        return False
    return mentions_remote(location) or bool(REMOTE_REGION_LOCATION_RE.search(location))


def location_text_is_remote(location: Optional[str]) -> bool:
    if not location:
        return True
    return location_claims_remote(location)


_US_STATE_CODES = (
    "AL|AK|AZ|AR|CA|CO|CT|DE|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|MO|MT"
    "|NE|NV|NH|NJ|NM|NY|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|DC"
)
_US_STATE_NAMES = (
    "alabama|alaska|arizona|arkansas|california|colorado|connecticut|delaware|florida"
    "|hawaii|idaho|illinois|indiana|iowa|kansas|kentucky|louisiana|maine|maryland"
    "|massachusetts|michigan|minnesota|mississippi|missouri|montana|nebraska|nevada"
    "|new hampshire|new jersey|new mexico|new york|north carolina|north dakota|ohio"
    "|oklahoma|oregon|pennsylvania|rhode island|south carolina|south dakota|tennessee"
    "|texas|utah|vermont|virginia|washington|west virginia|wisconsin|wyoming"
    "|district of columbia"
)
_US_METROS = (
    "new york city|nyc|new york|brooklyn|manhattan|san francisco|bay area|san jose"
    "|oakland|palo alto|mountain view|sunnyvale|menlo park|redwood city|santa clara"
    "|south san francisco|los angeles|santa monica|irvine|san diego|seattle|bellevue"
    "|redmond|portland|boston|austin|dallas|houston|chicago|denver|boulder|atlanta"
    "|miami|orlando|tampa|philadelphia|pittsburgh|phoenix|minneapolis|salt lake city"
    "|raleigh|durham|nashville|detroit|las vegas|charlotte|baltimore|st\\.? louis"
    "|kansas city|columbus|indianapolis|washington|sf|long beach|mesa|mclean|chantilly"
    "|annapolis junction|orange county|reston|arlington|tysons|fort meade|cupertino"
)
_NON_US_PLACES = (
    "canada|mexico|brazil|argentina|colombia|chile|costa rica|uk|united kingdom"
    "|england|scotland|wales|ireland|germany|deutschland|france|spain"
    "|italy|portugal|netherlands|belgium|switzerland|austria|sweden|norway|denmark"
    "|finland|romania|ukraine|czechia|czech republic|slovakia|slovenia|croatia|serbia"
    "|north macedonia|bulgaria|hungary|greece|turkey|lithuania|latvia|estonia|belarus"
    "|moldova|armenia|israel|tel aviv|egypt|nigeria|kenya|south africa|india"
    "|pakistan|bangladesh"
    "|china|japan|korea|singapore|malaysia|indonesia|philippines|vietnam"
    "|thailand|taiwan|hong kong|australia|new zealand|uae|saudi arabia"
    "|dominican republic|guatemala|honduras|nicaragua|ecuador|bolivia|uruguay"
    "|kyiv|bucharest|minsk|tallinn|vilnius|s[aã]o paulo|santo domingo"
    "|tbilisi|batumi|kutaisi"
    "|europe|emea|apac|latam|latin america|south america|central america|caribbean|asia|africa"
)
_NON_US_CITIES = (
    "toronto|vancouver|montr[eé]al|ottawa|calgary|edmonton|winnipeg|mississauga|burnaby"
    "|alberta|british columbia|manitoba|new brunswick|newfoundland|nova scotia"
    "|ontario|qu[eé]bec|saskatchewan"
    "|london|berlin|munich|paris|madrid|barcelona|valencia|lisbon|dublin|birmingham"
    "|amsterdam|zurich|stockholm|warsaw|riga|sofia|tokyo|seoul|sydney|manila"
    "|melbourne|dubai|bangalore|bengaluru|hyderabad|mumbai|delhi|pune|chennai"
    "|bogot[aá]|buenos aires|peru|poland|panama|lebanon"
)
_ISO_CODE_CITIES = (
    r"(?i:\b(?:bangalore|bengaluru|hyderabad|mumbai|delhi|pune|chennai)),\s*IN\b"
    r"|(?i:\b(?:berlin|munich)),\s*DE\b|(?i:\bbogot[aá]),\s*CO\b|(?<![A-Za-z])MX\b"
)
_CANADIAN_PROVINCE_CODES = "AB|BC|MB|NB|NL|NS|NT|NU|ON|PE|QC|SK|YT"
_GEORGIAN_CITIES = "tbilisi|batumi|kutaisi|rustavi|gori|zugdidi"

_LOCATION_SPLIT_RE = re.compile(r"\s*(?:[;|/]|\band\b)\s*|(?<![,\s])\s+or\s+(?!\d)", re.I)
_US_EXPLICIT_RE = re.compile(
    r"\b(?:united\s+states(?:\s+of\s+america)?|usa)\b|(?<![A-Za-z])U\.S\.(?:A\.)?|\bUS\b",
    re.I,
)
_US_EXPLICIT_CASE_RE = re.compile(r"\bUS\b")
_US_STATE_CODE_RE = re.compile(
    rf",\s*(?:{_US_STATE_CODES})(?![A-Za-z])"
    rf"|\s+(?:{_US_STATE_CODES.replace('|IN|', '|').replace('|OR|', '|')})(?![A-Za-z])"
    r"|\s+(?:OR|IN)\s*(?:\d|\)|$)"
)
_US_STATE_NAME_RE = re.compile(rf"\b(?:{_US_STATE_NAMES})\b", re.I)
_US_METRO_RE = re.compile(rf"\b(?:{_US_METROS})\b", re.I)
_NON_US_RE = re.compile(rf"\b(?:{_NON_US_PLACES})\b", re.I)
_NON_US_CITY_RE = re.compile(rf"\b(?:{_NON_US_CITIES})\b", re.I)
_ISO_CODE_CITY_RE = re.compile(_ISO_CODE_CITIES)
_CANADIAN_CODE_RE = re.compile(rf",\s*(?:{_CANADIAN_PROVINCE_CODES})(?![A-Za-z])")
_GEORGIA_RE = re.compile(r"\bgeorgia\b", re.I)
_GEORGIA_CITY_STATE_RE = re.compile(rf"\b(?:{_GEORGIAN_CITIES})\b", re.I)
_BROAD_US_REGION_RE = re.compile(r"\b(?:north\s+america|americas|n?amer|us)\b", re.I)


def _strip_us_lookalikes(text: str) -> str:
    return re.sub(r"new\s+(?:mexico|england)", "", text, flags=re.I)


def _chunk_is_foreign(chunk: str) -> bool:
    chunk = _strip_us_lookalikes(chunk)
    return bool(
        _NON_US_RE.search(chunk)
        or _NON_US_CITY_RE.search(chunk)
        or _ISO_CODE_CITY_RE.search(chunk)
    )


def _part_is_us(part: str) -> bool:
    explicit_us = bool(_US_EXPLICIT_CASE_RE.search(part)) or bool(
        re.search(r"\bunited\s+states\b|\busa\b|(?<![A-Za-z])U\.S\.", part, re.I)
    )
    georgia_state = bool(
        re.search(r"\w[\w .'-]*,\s*georgia\b", part, re.I)
        and not _GEORGIA_CITY_STATE_RE.search(part)
    )
    has_code = bool(
        _US_STATE_CODE_RE.search(part)
        or _US_STATE_NAME_RE.search(_GEORGIA_RE.sub("", part))
        or georgia_state
    )
    foreign_text = _strip_us_lookalikes(part)
    vetoed = (
        bool(_NON_US_RE.search(foreign_text))
        or bool(_CANADIAN_CODE_RE.search(part))
        or bool(_ISO_CODE_CITY_RE.search(part))
        or (bool(_NON_US_CITY_RE.search(foreign_text)) and not has_code)
    )
    if vetoed and not explicit_us:
        chunks = part.split(",")
        return any(
            (_US_METRO_RE.search(c) or _US_STATE_NAME_RE.search(c))
            and not _chunk_is_foreign(c)
            and not (i + 1 < len(chunks) and _NON_US_RE.search(chunks[i + 1]))
            for i, c in enumerate(chunks)
        )
    return bool(explicit_us or has_code or _US_METRO_RE.search(part))


def is_us_location(location: Optional[str]) -> bool:
    if not location or not location.strip():
        return False
    return any(_part_is_us(p) for p in _LOCATION_SPLIT_RE.split(location) if p.strip())


def title_restricts_to_non_us(title: Optional[str]) -> bool:
    if not title or not _NON_US_RE.search(_strip_us_lookalikes(title)):
        return False
    explicit_us = bool(_US_EXPLICIT_CASE_RE.search(title)) or bool(
        re.search(r"\bunited\s+states\b|\busa\b|(?<![A-Za-z])U\.S\.", title, re.I)
    )
    return not explicit_us


def location_restricts_to_non_us(location: Optional[str]) -> bool:
    return bool(
        location
        and not is_us_location(location)
        and not _BROAD_US_REGION_RE.search(location)
        and any(
            _chunk_is_foreign(part) or _CANADIAN_CODE_RE.search(part)
            for part in _LOCATION_SPLIT_RE.split(location)
        )
    )
