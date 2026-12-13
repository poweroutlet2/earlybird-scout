"""MCP server exposing Earlybird Scout ingestion and semantic matching tools to AI agents."""

from __future__ import annotations

from typing import Optional

from mcp.server.fastmcp import FastMCP

from earlybird_scout import cli

mcp = FastMCP("earlybird-scout")


@mcp.tool()
def get_stats() -> dict:
    """Return counts of tracked ATS boards, open job postings, active profiles, and unseen matches."""
    return cli.get_stats()


@mcp.tool()
def upsert_profile(
    name: str,
    job_title: str,
    resume_text: str,
    level: Optional[str] = None,
    exclude: Optional[str] = None,
    metros: Optional[list[str]] = None,
    remote_ok: bool = True,
    profile_id: Optional[int] = None,
) -> dict:
    """Create or update a resume-backed search profile for semantic job matching."""
    return cli.create_or_update_profile(
        name=name,
        job_title=job_title,
        resume_text=resume_text,
        level=level,
        exclude=exclude,
        metros=metros,
        remote_ok=remote_ok,
        profile_id=profile_id,
    )


@mcp.tool()
def list_profiles() -> list[dict]:
    """List all saved search profiles."""
    return cli.list_profiles()


@mcp.tool()
def add_boards(urls_or_tokens: list[str]) -> dict:
    """Add Greenhouse, Lever, or Ashby company boards by careers URL or provider:token."""
    return cli.add_boards(urls_or_tokens)


@mcp.tool()
def list_boards() -> list[dict]:
    """List all tracked ATS company boards and their open posting counts."""
    return cli.list_boards()


@mcp.tool()
def poll_boards(limit: int = 50, provider: Optional[str] = None) -> dict:
    """Poll due ATS boards (Greenhouse, Lever, Ashby) and ingest new or updated postings."""
    from earlybird_scout.ingestion import ats_boards

    argv = ["--limit", str(limit)]
    if provider:
        argv += ["--provider", provider]
    summary = ats_boards.main(argv=argv)
    return summary or {"status": "ok"}


@mcp.tool()
def scrape_jobspy(
    title: Optional[str] = None,
    location: str = "United States",
    hours_old: int = 24,
    results_wanted: int = 25,
) -> dict:
    """Scrape recent postings via JobSpy and auto-discover any linked ATS boards."""
    from earlybird_scout.ingestion.jobspy import scrape_and_ingest

    return scrape_and_ingest(
        titles=[title] if title else None,
        location=location,
        hours_old=hours_old,
        results_wanted=results_wanted,
    )


@mcp.tool()
def run_matcher(profile_id: Optional[int] = None) -> dict:
    """Embed new postings and run semantic resume-to-job matching."""
    from earlybird_scout.matcher import helpers, v2

    counts = v2.run_once(helpers.engine, search_id=profile_id)
    return {"matched_by_profile": counts}


@mcp.tool()
def list_matches(
    profile_id: Optional[int] = None,
    only_unseen: bool = True,
    min_score: Optional[float] = None,
    limit: int = 25,
) -> list[dict]:
    """List matched jobs ranked by score. Set only_unseen=True to fetch only new roles."""
    return cli.list_matches(
        profile_id=profile_id,
        only_unseen=only_unseen,
        min_score=min_score,
        limit=limit,
    )


@mcp.tool()
def mark_match(match_id: int, action: str) -> dict:
    """Mark a job match as 'saved', 'applied', or 'dismissed'."""
    return cli.mark_match(match_id, action)


def main() -> None:
    mcp.run()


if __name__ == "__main__":
    main()
