"""Match tiers that decide which scored pairs become matches.

Rows scored with the role question gate on role; older rows gate on field and requirements.
"""

import re

FIELD_CUTOFF = 0.6
REQUIREMENTS_CUTOFF = 0.6
ROLE_CUTOFF = 0.6

_STAFF_TITLE = "staff"
_EXCLUDED_TITLES = r"principal|distinguished|director|head(?:\s|_|-)+of|vp|vice(?:\s|_|-)+president"
_LEVEL_SET = r"[^,\s]"


def match_tier(probabilities, score, title=None, levels=None, search_title=None):
    probabilities = probabilities if isinstance(probabilities, dict) else {}
    role = probabilities.get("role")
    field = probabilities.get("field")
    field = score if field is None else float(field)
    if role is not None:
        if not float(role) >= ROLE_CUTOFF:
            return 3
    elif field is None or not field >= FIELD_CUTOFF:
        return 3

    has_levels = re.search(_LEVEL_SET, levels) if isinstance(levels, str) else bool(levels)
    # A title word the user searched for (e.g. "Director of Engineering") isn't a level signal.
    for pattern, tier in ((rf"({_EXCLUDED_TITLES})", 3), (_STAFF_TITLE, 2)):
        word = rf"(?<![^\W_]){pattern}(?![^\W_])"
        if has_levels and re.search(word, title or "", re.I) and not re.search(word, search_title or "", re.I):
            return tier

    if role is not None:
        return 1 if field is not None and field >= FIELD_CUTOFF else 2
    requirements = probabilities.get("requirements")
    requirements = score if requirements is None else float(requirements)
    return 1 if requirements is not None and requirements >= REQUIREMENTS_CUTOFF else 2
