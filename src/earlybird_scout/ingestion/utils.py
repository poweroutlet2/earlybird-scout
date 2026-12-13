"""
Shared utility functions for job posting ingestion.
"""

from dataclasses import dataclass
from urllib.parse import parse_qs, unquote, urlparse
from typing import Optional
import re

from earlybird_scout.ingestion.config import COMPANY_BLACKLIST
from earlybird_scout.common.remote import (
    NON_REMOTE_WORKPLACE_RE,
    REMOTE_NEGATION_RE,
    REMOTE_PHRASE_RE,
    mentions_remote,
    location_claims_remote,
    workplace_type_remote,
)

RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


def normalize_board_token(token: Optional[str]) -> Optional[str]:
    """URL-decode, lowercase and strip a board token; empty becomes None."""
    if not token:
        return None
    return unquote(token).strip().lower() or None


def normalize_title(title: Optional[str]) -> Optional[str]:
    return title.lower() if title else None


@dataclass(frozen=True)
class AtsJobRef:
    """A job posting (or board) reference parsed from an ATS URL."""

    provider: str  # 'greenhouse' | 'lever' | 'ashby'
    board_token: Optional[str] = None
    job_id: Optional[str] = None

    def __post_init__(self):
        object.__setattr__(
            self, "board_token", normalize_board_token(self.board_token)
        )


_GREENHOUSE_HOST_RE = re.compile(
    r"^(?:job-boards|boards|app)(?:\.[a-z0-9]+)?\.greenhouse\.io$"
)
_GREENHOUSE_PATH_RE = re.compile(r"^/([a-z0-9_-]+)/jobs/(\d+)/?$", re.I)
_GREENHOUSE_GH_JID_RE = re.compile(r"^/([a-z0-9_-]+)/?$")

_LEVER_HOSTS = frozenset({"jobs.lever.co", "jobs.eu.lever.co"})
_LEVER_PATH_RE = re.compile(r"^/([a-z0-9_-]+)/([0-9a-f-]{36})(/apply)?/?$", re.I)

_ASHBY_HOSTS = frozenset({"jobs.ashbyhq.com"})
_ASHBY_PATH_SUFFIXES = frozenset({"application", "apply"})
_BOARD_ROOT_RE = re.compile(r"^/([a-z0-9_-]+)/?$")


def parse_ats_url(url: str) -> Optional[AtsJobRef]:
    """
    Parse an ATS job/board URL into (provider, board_token, job_id).

    Handles the Greenhouse URL family (boards/job-boards/app hosts incl. eu/anz
    variants, /{token}/jobs/{id} paths, embed/job_app?for={token}&token={id},
    and {host}/{token}?gh_jid={id}), jobs.(eu.)lever.co/{token}/{id}, and
    jobs.ashbyhq.com/{token}/{id}. Board tokens are normalized by AtsJobRef; the board
    token is None when not derivable from the URL (e.g. Greenhouse embed URLs
    without a `for` param), and the job id is None for board-root URLs.

    Returns None when the URL isn't a recognized ATS posting/board URL.
    """
    if not url:
        return None

    parsed = urlparse(url)
    host = parsed.netloc.lower().removeprefix("www.")
    path = parsed.path.rstrip("/")
    query = parse_qs(parsed.query)

    if _GREENHOUSE_HOST_RE.match(host):
        path_match = _GREENHOUSE_PATH_RE.match(path)
        if path_match:
            return AtsJobRef(
                provider="greenhouse",
                board_token=path_match.group(1),
                job_id=path_match.group(2),
            )
        if path in ("/embed/job_app", "/embed/job_board"):
            for_token = query.get("for", [None])[0]
            job_id = query.get("token", [None])[0]
            if path == "/embed/job_board":
                job_id = None
            return AtsJobRef(
                provider="greenhouse",
                board_token=for_token,
                job_id=job_id if job_id and job_id.isdigit() else None,
            )
        gh_jid = query.get("gh_jid", [None])[0]
        board_match = _GREENHOUSE_GH_JID_RE.match(path)
        if board_match:
            if gh_jid and gh_jid.isdigit():
                return AtsJobRef(
                    provider="greenhouse",
                    board_token=board_match.group(1),
                    job_id=gh_jid,
                )
            return AtsJobRef(provider="greenhouse", board_token=board_match.group(1))
        return None

    if host in _LEVER_HOSTS:
        match = _LEVER_PATH_RE.match(path)
        if match:
            return AtsJobRef(
                provider="lever",
                board_token=match.group(1),
                job_id=match.group(2).lower(),
            )
        board_match = _BOARD_ROOT_RE.match(path)
        if board_match:
            return AtsJobRef(provider="lever", board_token=board_match.group(1))
        return None

    if host in _ASHBY_HOSTS:
        parts = [p for p in parsed.path.split("/") if p]
        if parts and parts[-1].lower() in _ASHBY_PATH_SUFFIXES:
            parts = parts[:-1]
        if len(parts) >= 2:
            return AtsJobRef(
                provider="ashby", board_token=parts[0], job_id=parts[1].lower()
            )
        if len(parts) == 1:
            return AtsJobRef(provider="ashby", board_token=parts[0])
        return None

    return None


def set_application_provider(url: str) -> str:
    """
    Determine the application provider from a URL.

    Args:
        url: The application URL

    Returns:
        The application provider name (e.g., "greenhouse", "ashby") or the domain name
    """
    if not url:
        return "unknown"

    if ref := parse_ats_url(url):
        return ref.provider

    url_lower = url.lower()
    if "greenhouse" in url_lower or "grnh.se" in url_lower or "gh_jid=" in url_lower:
        return "greenhouse"
    elif "ashby" in url_lower:
        return "ashby"
    elif "lever.co" in url_lower:
        return "lever"
    else:
        return urlparse(url).netloc


def normalize_greenhouse_url(url: str) -> str:
    """
    Normalize a Greenhouse URL by removing illegal parameters.

    Greenhouse URLs sometimes have illegal parameters that break the URL.
    This function removes everything after the first '&' character.

    Args:
        url: The Greenhouse URL to normalize

    Returns:
        The normalized URL
    """
    if not url:
        return url

    # Remove illegal parameters that break the URL
    return url.split("&")[0]


def process_greenhouse_url(resolved_url: str) -> Optional[str]:
    """
    Process a Greenhouse URL and return the embedded application URL if needed.

    If the URL is not already an embed URL, extracts the Greenhouse job ID
    and converts it to an embed URL format.

    Args:
        resolved_url: The Greenhouse URL to process

    Returns:
        The processed URL, or None if the URL is not a valid Greenhouse URL
    """
    if not resolved_url:
        return None

    if "embed" in resolved_url:
        return resolved_url

    # Extract Greenhouse job ID from URL patterns like:
    # - https://boards.greenhouse.io/company/jobs/12345
    # - https://company.greenhouse.io/jobs/12345?gh_jid=12345
    matches = re.search(r"jobs/(\d+)|gh_jid=(\d+)", resolved_url)
    greenhouse_id = (
        matches.group(1)
        if matches and matches.group(1)
        else (matches.group(2) if matches and matches.group(2) else None)
    )

    if not greenhouse_id:
        return None

    return f"https://boards.greenhouse.io/embed/job_app?token={greenhouse_id}"


def _canonical_posting_url(url: str, provider: str) -> Optional[str]:
    ref = parse_ats_url(url) if url else None
    if not ref or ref.provider != provider or not ref.board_token or not ref.job_id:
        return None
    parsed = urlparse(url)
    host = parsed.netloc.lower().removeprefix("www.")
    # Keep the URL's own casing so canonical URLs match already-stored rows.
    company, posting_id = [p for p in parsed.path.split("/") if p][:2]
    return f"https://{host}/{company}/{posting_id}"


def process_lever_url(resolved_url: str) -> Optional[str]:
    """
    Normalize a Lever job URL to https://{host}/{company}/{posting_id}, dropping
    any /apply suffix or query params. None if it isn't a Lever job posting.
    """
    return _canonical_posting_url(resolved_url, "lever")


def process_ashby_url(resolved_url: str) -> Optional[str]:
    """
    Normalize an Ashby job URL to https://jobs.ashbyhq.com/{org}/{posting_id},
    dropping any /application or /apply suffix or query params. None if it isn't
    an Ashby job posting.
    """
    return _canonical_posting_url(resolved_url, "ashby")


def detect_is_remote(
    location: Optional[str] = None,
    title: Optional[str] = None,
    description: Optional[str] = None,
    is_remote_flag: Optional[bool] = None,
    workplace_type: Optional[str] = None,
    structured_is_remote: Optional[bool] = None,
) -> bool:
    """
    Detect if a job posting is remote.

    Structured signals win over free text: an explicit source-provided
    boolean (e.g. Ashby isRemote), then a workplace type (remote/hybrid/
    on-site). Text fallback checks negations first, then title/location
    for a remote mention, and finally explicit remote phrases in the
    description. Ambiguous wording resolves to False.

    Args:
        location: The job location string
        title: The job title string
        description: The job description string
        is_remote_flag: A boolean flag indicating the job may be remote
        workplace_type: Structured workplace type (remote/hybrid/on-site)
        structured_is_remote: Explicit source-provided remote boolean

    Returns:
        True if the job appears to be remote, False otherwise
    """
    workplace_remote = workplace_type_remote(workplace_type)
    if workplace_remote is not None:
        return workplace_remote

    location_non_remote = bool(location and NON_REMOTE_WORKPLACE_RE.search(location))
    if structured_is_remote is not None:
        return structured_is_remote and not location_non_remote

    if is_remote_flag is True:
        return True

    if any(f and REMOTE_NEGATION_RE.search(f) for f in (location, title)):
        return False

    # A clean remote location outranks a stray negation in the description
    # (boilerplate like "this is not a remote-optional role" is common).
    if location_claims_remote(location):
        return True

    if description and REMOTE_NEGATION_RE.search(description):
        return False

    if mentions_remote(title):
        return True

    if location_non_remote:
        return False

    return bool(description and REMOTE_PHRASE_RE.search(description))


def is_blacklisted_company(company_name: Optional[str]) -> bool:
    """
    Check if a company is in the blacklist.

    Args:
        company_name: The company name to check

    Returns:
        True if the company is blacklisted, False otherwise
    """
    if not isinstance(company_name, str) or not company_name.strip():
        return False

    return company_name.lower() in [c.lower() for c in COMPANY_BLACKLIST]
