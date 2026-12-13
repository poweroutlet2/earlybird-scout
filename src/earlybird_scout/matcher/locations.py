"""Resolve metro aliases while respecting explicit state/province qualifiers."""

import re
from typing import Optional

from earlybird_scout.matcher.config import METROS
from earlybird_scout.common.remote import _LOCATION_SPLIT_RE, _chunk_is_foreign, is_us_location

_STATE_NAMES = (
    "AL:Alabama|AK:Alaska|AZ:Arizona|AR:Arkansas|CA:California|CO:Colorado|"
    "CT:Connecticut|DE:Delaware|FL:Florida|GA:Georgia|HI:Hawaii|ID:Idaho|"
    "IL:Illinois|IN:Indiana|IA:Iowa|KS:Kansas|KY:Kentucky|LA:Louisiana|"
    "ME:Maine|MD:Maryland|MA:Massachusetts|MI:Michigan|MN:Minnesota|MS:Mississippi|"
    "MO:Missouri|MT:Montana|NE:Nebraska|NV:Nevada|NH:New Hampshire|NJ:New Jersey|"
    "NM:New Mexico|NY:New York|NC:North Carolina|ND:North Dakota|OH:Ohio|OK:Oklahoma|"
    "OR:Oregon|PA:Pennsylvania|RI:Rhode Island|SC:South Carolina|SD:South Dakota|"
    "TN:Tennessee|TX:Texas|UT:Utah|VT:Vermont|VA:Virginia|WA:Washington|"
    "WV:West Virginia|WI:Wisconsin|WY:Wyoming|DC:District of Columbia|"
    "AB:Alberta|BC:British Columbia|MB:Manitoba|NB:New Brunswick|"
    "NL:Newfoundland and Labrador|NS:Nova Scotia|NT:Northwest Territories|"
    "NU:Nunavut|ON:Ontario|PE:Prince Edward Island|QC:Quebec|SK:Saskatchewan|YT:Yukon"
)
_SUBDIVISIONS = {
    token.lower(): code.lower()
    for entry in _STATE_NAMES.split("|")
    for code, name in [entry.split(":")]
    for token in (code, name)
}
_QUALIFIER_RE = re.compile(
    r"^(?P<separator>\s*[,(-]?\s+|\s*[,(-]\s*)(?P<state>"
    + "|".join(re.escape(s) for s in sorted(_SUBDIVISIONS, key=len, reverse=True))
    + r")\b(?!\s+city\b)",
    re.I,
)
_METRO_PATTERNS = {
    key: re.compile(
        r"\b(?:"
        + "|".join(
            re.escape(a) for a in sorted(metro["aliases"], key=len, reverse=True)
        )
        + r")(?!\w)",
        re.I,
    )
    for key, metro in METROS.items()
}


def location_metros(location: Optional[str]) -> frozenset[str]:
    found = set()
    for part in _LOCATION_SPLIT_RE.split(location or ""):
        # Aliases shared with foreign places ("Cambridge, United Kingdom")
        # don't count in a part that names a foreign place and no US one.
        if part.strip() and not (_chunk_is_foreign(part) and not is_us_location(part)):
            found |= _part_metros(part)
    return frozenset(found)


def _part_metros(location: str) -> set[str]:
    found = set()
    for key, pattern in _METRO_PATTERNS.items():
        for match in pattern.finditer(location):
            qualifier = _QUALIFIER_RE.match(location[match.end() :])
            if qualifier:
                state = qualifier["state"]
                # Lowercase "or" / "in" in prose are not state codes.
                explicit = state not in ("or", "in") or "," in qualifier["separator"]
                if (
                    explicit
                    and _SUBDIVISIONS[state.lower()] not in METROS[key]["states"]
                ):
                    continue
            found.add(key)
            break
    return found
