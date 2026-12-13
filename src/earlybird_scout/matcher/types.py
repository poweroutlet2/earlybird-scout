from dataclasses import dataclass
from typing import List, NotRequired, Optional, TypedDict


class PartialJobData(TypedDict):
    """Job posting columns the matcher reads."""

    id: int
    title: Optional[str]
    description: Optional[str]
    location: Optional[str]
    job_level: Optional[str]
    is_remote: Optional[bool]
    application_url: str
    company_name: Optional[str]
    application_provider: Optional[str]
    source: Optional[str]
    ats_board_token: Optional[str]


class SearchMatchData(TypedDict):
    """A search reduced to the fields the rule filters use."""

    search_id: NotRequired[int]
    owner_id: int
    job_title: str
    exclude: List[str]
    level: List[str]
    remote_ok: NotRequired[bool]
    metros: NotRequired[Optional[List[str]]]


@dataclass
class MatchResult:
    """A scored posting the matcher wants to store for one search."""

    job_id: int
    owner_id: int
    application_url: str
    application_provider: str
    company_name: Optional[str] = None
    title: Optional[str] = None
    search_id: Optional[int] = None
    ats_board_token: Optional[str] = None
    match_score: Optional[float] = None
    match_source: Optional[List[str]] = None
    match_detail: Optional[dict] = None
    search_levels: str | list[str] | None = None
    search_title: Optional[str] = None
