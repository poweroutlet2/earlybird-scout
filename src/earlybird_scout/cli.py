"""Command-line interface for Earlybird Scout (SQLite default, Postgres optional)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Optional

from sqlalchemy import text

from earlybird_scout.common.config import get_database_url, get_engine, get_session
from earlybird_scout.common.db import dump_list_param, parse_json, parse_list
from earlybird_scout.ingestion.boards import upsert_ats_companies
from earlybird_scout.ingestion.utils import AtsJobRef, parse_ats_url


def _emit(data: Any, as_json: bool) -> None:
    if as_json:
        print(json.dumps(data, indent=2, default=str))
        return
    if isinstance(data, dict):
        for k, v in data.items():
            print(f"{k}: {v}")
    elif isinstance(data, list):
        if not data:
            print("(none)")
            return
        for item in data:
            print(json.dumps(item, default=str))
    else:
        print(data)


def get_stats(engine=None) -> dict:
    engine = engine or get_engine()
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT (SELECT count(*) FROM ats_company WHERE active) AS boards,
                       (SELECT count(*) FROM job_posting WHERE closed_at IS NULL) AS open_postings,
                       (SELECT count(*) FROM search_profile WHERE active) AS active_profiles,
                       (SELECT count(*) FROM job_match) AS matches,
                       (SELECT count(*) FROM job_match WHERE user_action IS NULL) AS unseen_matches,
                       (SELECT count(*) FROM job_match WHERE user_action = 'saved') AS saved,
                       (SELECT count(*) FROM job_match WHERE user_action = 'applied') AS applied
                """
            )
        ).one()
    return {**dict(row._mapping), "database_url": get_database_url()}


def create_or_update_profile(
    *,
    name: str,
    job_title: str,
    resume_text: str,
    level: Optional[str] = None,
    exclude: Optional[str] = None,
    metros: Optional[list[str]] = None,
    remote_ok: bool = True,
    profile_id: Optional[int] = None,
    engine=None,
) -> dict:
    engine = engine or get_engine()
    with engine.begin() as conn:
        metros_param = dump_list_param(conn, metros)
        related_param = dump_list_param(conn, [])
        if profile_id is None:
            pid = conn.execute(
                text(
                    """
                    INSERT INTO search_profile
                        (name, job_title, resume_text, level, remote_ok, metros, exclude,
                         related_titles, active, needs_backfill)
                    VALUES (:name, :job_title, :resume_text, :level, :remote_ok, :metros, :exclude,
                            :related_titles, true, true)
                    RETURNING id
                    """
                ),
                {
                    "name": name,
                    "job_title": job_title,
                    "resume_text": resume_text,
                    "level": level,
                    "remote_ok": remote_ok,
                    "metros": metros_param,
                    "exclude": exclude,
                    "related_titles": related_param,
                },
            ).scalar_one()
        else:
            updated = conn.execute(
                text(
                    """
                    UPDATE search_profile
                    SET name = :name, job_title = :job_title, resume_text = :resume_text,
                        level = :level, remote_ok = :remote_ok, metros = :metros,
                        exclude = :exclude, active = true, needs_backfill = true,
                        search_revision = search_revision + 1, updated_at = CURRENT_TIMESTAMP
                    WHERE id = :id
                    """
                ),
                {
                    "id": profile_id,
                    "name": name,
                    "job_title": job_title,
                    "resume_text": resume_text,
                    "level": level,
                    "remote_ok": remote_ok,
                    "metros": metros_param,
                    "exclude": exclude,
                },
            ).rowcount
            if not updated:
                raise ValueError(f"Profile {profile_id} not found")
            pid = profile_id
        row = conn.execute(
            text("SELECT id, name, job_title, level, remote_ok, metros, exclude, active FROM search_profile WHERE id = :id"),
            {"id": pid},
        ).one()
    d = dict(row._mapping)
    d["metros"] = parse_list(d.get("metros"))
    d["remote_ok"] = bool(d.get("remote_ok", True))
    d["active"] = bool(d.get("active", True))
    return d


def list_profiles(engine=None) -> list[dict]:
    engine = engine or get_engine()
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT id, name, job_title, level, remote_ok, metros, exclude, active,
                       length(coalesce(resume_text, '')) AS resume_chars,
                       last_search_timestamp
                FROM search_profile
                ORDER BY id
                """
            )
        ).all()
    out = []
    for r in rows:
        d = dict(r._mapping)
        d["metros"] = parse_list(d.get("metros"))
        d["remote_ok"] = bool(d.get("remote_ok", True))
        d["active"] = bool(d.get("active", True))
        out.append(d)
    return out


def add_boards(entries: list[str], engine=None) -> dict:
    refs: list[AtsJobRef] = []
    invalid: list[str] = []
    for raw in entries:
        token_str = raw.strip()
        if not token_str:
            continue
        parsed = parse_ats_url(token_str)
        if parsed:
            refs.append(parsed)
        elif ":" in token_str:
            provider, board_token = token_str.split(":", 1)
            provider = provider.strip().lower()
            board_token = board_token.strip()
            if provider in ("greenhouse", "lever", "ashby") and board_token:
                refs.append(AtsJobRef(provider=provider, board_token=board_token, job_id=None))
            else:
                invalid.append(raw)
        else:
            invalid.append(raw)
    session = get_session() if engine is None else None
    try:
        if session is not None:
            added = upsert_ats_companies(session, refs, discovered_via="manual")
        else:
            from sqlalchemy.orm import sessionmaker

            with sessionmaker(bind=engine)() as s:
                added = upsert_ats_companies(s, refs, discovered_via="manual")
    finally:
        if session is not None:
            session.close()
    return {
        "added": added,
        "boards": [f"{r.provider}:{r.board_token}" for r in refs],
        "invalid": invalid,
    }


def list_boards(engine=None) -> list[dict]:
    engine = engine or get_engine()
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT a.id, a.provider, a.board_token, a.company_name, a.active,
                       a.discovered_via, a.last_success_at,
                       coalesce(o.open_postings, 0) AS open_postings
                FROM ats_company a
                LEFT JOIN (
                    SELECT ats_provider, ats_board_token, count(*) AS open_postings
                    FROM job_posting
                    WHERE closed_at IS NULL AND ats_provider IS NOT NULL
                    GROUP BY ats_provider, ats_board_token
                ) o ON o.ats_provider = a.provider AND o.ats_board_token = a.board_token
                ORDER BY a.id
                """
            )
        ).all()
    return [dict(r._mapping) for r in rows]


def list_matches(
    *,
    profile_id: Optional[int] = None,
    only_unseen: bool = True,
    min_score: Optional[float] = None,
    limit: int = 25,
    engine=None,
) -> list[dict]:
    engine = engine or get_engine()
    where = ["j.closed_at IS NULL"]
    params: dict[str, Any] = {"limit": limit}
    if profile_id is not None:
        where.append("m.search_profile_id = :profile_id")
        params["profile_id"] = profile_id
    if only_unseen:
        where.append("m.user_action IS NULL")
    else:
        where.append("(m.user_action IS NULL OR m.user_action != 'dismissed')")
    if min_score is not None:
        where.append("m.match_score >= :min_score")
        params["min_score"] = min_score
    clause = " AND ".join(where)
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                f"""
                SELECT m.id, m.search_profile_id, m.job_posting_id,
                       j.title, j.company_name, j.location, j.is_remote,
                       j.salary_low, j.salary_high, j.date_posted,
                       m.application_url, m.application_provider,
                       m.match_score, m.match_detail, m.user_action, m.created_at
                FROM job_match m
                JOIN job_posting j ON j.id = m.job_posting_id
                WHERE {clause}
                ORDER BY m.match_score DESC NULLS LAST, m.id DESC
                LIMIT :limit
                """
            ),
            params,
        ).all()
    out = []
    for r in rows:
        d = dict(r._mapping)
        d["match_detail"] = parse_json(d.get("match_detail"))
        if d.get("is_remote") is not None:
            d["is_remote"] = bool(d["is_remote"])
        out.append(d)
    return out


def mark_match(match_id: int, action: str, engine=None) -> dict:
    if action not in ("saved", "applied", "dismissed"):
        raise ValueError("action must be one of: saved, applied, dismissed")
    engine = engine or get_engine()
    with engine.begin() as conn:
        updated = conn.execute(
            text(
                """
                UPDATE job_match
                SET user_action = :action,
                    user_action_at = CURRENT_TIMESTAMP,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = :id
                """
            ),
            {"id": match_id, "action": action},
        ).rowcount
    if not updated:
        raise ValueError(f"Match {match_id} not found")
    return {"id": match_id, "user_action": action}


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(prog="earlybird-scout", description="Agent-native job board ingestion and semantic resume matcher")
    parser.add_argument("--json", action="store_true", help="Output JSON")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("stats", help="Show database statistics")

    p_prof = sub.add_parser("profile", help="Manage search profiles")
    p_prof_sub = p_prof.add_subparsers(dest="subcmd", required=True)
    p_prof_sub.add_parser("list", help="List profiles")
    p_prof_create = p_prof_sub.add_parser("create", help="Create or update a search profile")
    p_prof_create.add_argument("--id", type=int, default=None, dest="profile_id")
    p_prof_create.add_argument("--name", required=True)
    p_prof_create.add_argument("--title", required=True)
    p_prof_create.add_argument("--resume", default=None)
    p_prof_create.add_argument("--resume-file", default=None)
    p_prof_create.add_argument("--level", default=None)
    p_prof_create.add_argument("--exclude", default=None)
    p_prof_create.add_argument("--metros", default=None, help="Comma-separated metro keys")
    p_prof_create.add_argument("--no-remote", action="store_true")

    p_board = sub.add_parser("board", help="Manage ATS company boards")
    p_board_sub = p_board.add_subparsers(dest="subcmd", required=True)
    p_board_sub.add_parser("list", help="List tracked ATS boards")
    p_board_add = p_board_sub.add_parser("add", help="Add Greenhouse/Lever/Ashby URLs or provider:token")
    p_board_add.add_argument("entries", nargs="+")

    p_poll = sub.add_parser("poll", help="Poll due ATS boards")
    p_poll.add_argument("--limit", type=int, default=50)
    p_poll.add_argument("--provider", choices=["greenhouse", "lever", "ashby"], default=None)

    p_scrape = sub.add_parser("scrape", help="Scrape jobs with JobSpy")
    p_scrape.add_argument("--title", default=None)
    p_scrape.add_argument("--location", default="United States")
    p_scrape.add_argument("--hours-old", type=int, default=24)
    p_scrape.add_argument("--results", type=int, default=25)

    p_match = sub.add_parser("match", help="Run semantic matching against stored postings")
    p_match.add_argument("--profile-id", type=int, default=None)

    p_matches = sub.add_parser("matches", help="List matched jobs")
    p_matches.add_argument("--profile-id", type=int, default=None)
    p_matches.add_argument("--all", action="store_true", help="Include saved/applied matches")
    p_matches.add_argument("--min-score", type=float, default=None)
    p_matches.add_argument("--limit", type=int, default=25)

    p_mark = sub.add_parser("mark", help="Mark a match as saved, applied, or dismissed")
    p_mark.add_argument("match_id", type=int)
    p_mark.add_argument("action", choices=["saved", "applied", "dismissed"])

    sub.add_parser("mcp", help="Run the stdio MCP server for coding agents")

    p_ui = sub.add_parser("ui", help="Start the optional local web UI")
    p_ui.add_argument("--host", default="127.0.0.1")
    p_ui.add_argument("--port", type=int, default=8000)

    args = parser.parse_args(argv)

    if args.cmd == "stats":
        _emit(get_stats(), args.json)
    elif args.cmd == "profile":
        if args.subcmd == "list":
            _emit(list_profiles(), args.json)
        elif args.subcmd == "create":
            resume = args.resume or ""
            if args.resume_file:
                resume = Path(args.resume_file).read_text(encoding="utf-8")
            metros = [m.strip() for m in args.metros.split(",") if m.strip()] if args.metros else None
            _emit(
                create_or_update_profile(
                    name=args.name,
                    job_title=args.title,
                    resume_text=resume,
                    level=args.level,
                    exclude=args.exclude,
                    metros=metros,
                    remote_ok=not args.no_remote,
                    profile_id=args.profile_id,
                ),
                args.json,
            )
    elif args.cmd == "board":
        if args.subcmd == "list":
            _emit(list_boards(), args.json)
        elif args.subcmd == "add":
            _emit(add_boards(args.entries), args.json)
    elif args.cmd == "poll":
        from earlybird_scout.ingestion import ats_boards

        poll_args = ["--limit", str(args.limit)]
        if args.provider:
            poll_args += ["--provider", args.provider]
        summary = ats_boards.main(argv=poll_args)
        _emit(summary or {"status": "ok"}, args.json)
    elif args.cmd == "scrape":
        from earlybird_scout.ingestion.jobspy import scrape_and_ingest

        result = scrape_and_ingest(
            titles=[args.title] if args.title else None,
            location=args.location,
            hours_old=args.hours_old,
            results_wanted=args.results,
        )
        _emit(result, args.json)
    elif args.cmd == "match":
        from earlybird_scout.matcher import helpers, v2

        counts = v2.run_once(helpers.engine, search_id=args.profile_id)
        _emit({"matched_by_profile": counts}, args.json)
    elif args.cmd == "matches":
        _emit(
            list_matches(
                profile_id=args.profile_id,
                only_unseen=not args.all,
                min_score=args.min_score,
                limit=args.limit,
            ),
            args.json,
        )
    elif args.cmd == "mark":
        _emit(mark_match(args.match_id, args.action), args.json)
    elif args.cmd == "mcp":
        from earlybird_scout.mcp_server import main as mcp_main

        mcp_main()
    elif args.cmd == "ui":
        import uvicorn

        uvicorn.run("earlybird_scout.ui.app:app", host=args.host, port=args.port)


if __name__ == "__main__":
    main()
