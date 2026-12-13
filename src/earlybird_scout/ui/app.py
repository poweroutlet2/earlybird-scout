from pathlib import Path
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, field_validator, model_validator
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from earlybird_scout.common.config import get_engine
from earlybird_scout.common.db import dump_list_param, is_sqlite, parse_json, parse_list

STATIC_DIR = Path(__file__).parent / "static"
LEVELS = ("internship", "entry level", "mid level", "senior level")
Level = Literal["internship", "entry level", "mid level", "senior level"]
UserAction = Literal["saved", "applied", "dismissed"]
MATCHING_FIELDS = (
    "job_title",
    "resume_text",
    "level",
    "remote_ok",
    "metros",
    "exclude",
    "related_titles",
)


def _engine(request: Request) -> Engine:
    if request.app.state.engine is None:
        request.app.state.engine = get_engine()
    return request.app.state.engine


DB = Annotated[Engine, Depends(_engine)]


def _clean_list(values) -> list[str]:
    seen = []
    for value in values:
        value = value.strip()
        if value and value not in seen:
            seen.append(value)
    return seen


def _split_csv(value: str | None) -> list[str]:
    return _clean_list(value.split(",")) if value else []


def _metro_names() -> dict[str, str]:
    from earlybird_scout.matcher.config import METROS

    return {key: metro["name"] for key, metro in METROS.items()}


class ProfileIn(BaseModel):
    name: str
    job_title: str
    resume_text: str | None = None
    level: list[Level] = []
    remote_ok: bool = True
    metros: list[str] | None = None
    exclude: list[str] | str | None = None
    related_titles: list[str] = []
    active: bool = True

    @field_validator("name", "job_title")
    @classmethod
    def _required(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value.strip()

    @field_validator("resume_text")
    @classmethod
    def _resume(cls, value: str | None) -> str | None:
        return value.strip() or None if value else None

    @field_validator("level")
    @classmethod
    def _levels(cls, value: list[str]) -> list[str]:
        return [level for level in LEVELS if level in value]

    @field_validator("exclude")
    @classmethod
    def _exclude(cls, value) -> list[str]:
        if value is None:
            return []
        return _split_csv(value) if isinstance(value, str) else _clean_list(value)

    @field_validator("related_titles")
    @classmethod
    def _related(cls, value: list[str]) -> list[str]:
        return _clean_list(value)

    @field_validator("metros")
    @classmethod
    def _metros(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        value = _clean_list(value)
        unknown = sorted(set(value) - set(_metro_names()))
        if unknown:
            raise ValueError(f"unknown metros: {', '.join(unknown)}")
        return value

    @model_validator(mode="after")
    def _remote_only_needs_remote(self):
        if self.metros == [] and not self.remote_ok:
            raise ValueError("an empty metro list means remote only, so remote_ok must be true")
        return self

    def db_params(self) -> dict:
        return {
            "name": self.name,
            "job_title": self.job_title,
            "resume_text": self.resume_text,
            "level": ", ".join(self.level) or None,
            "remote_ok": self.remote_ok,
            "metros": self.metros,
            "exclude": ", ".join(self.exclude or []) or None,
            "related_titles": self.related_titles,
            "active": self.active,
        }


class MatchUpdate(BaseModel):
    user_action: UserAction | None = None
    match_feedback: Literal[-1, 1] | None = None

    @model_validator(mode="after")
    def _not_empty(self):
        if not self.model_fields_set:
            raise ValueError("provide user_action and/or match_feedback")
        return self


class BoardIn(BaseModel):
    url: str | None = None
    provider: Literal["greenhouse", "lever", "ashby"] | None = None
    board_token: str | None = None
    company_name: str | None = None

    @field_validator("url", "board_token", "company_name")
    @classmethod
    def _strip(cls, value: str | None) -> str | None:
        return value.strip() or None if value else None

    @model_validator(mode="after")
    def _resolve_board(self):
        if self.url:
            from earlybird_scout.ingestion.utils import parse_ats_url

            ref = parse_ats_url(self.url)
            if not ref or not ref.board_token:
                raise ValueError(
                    "URL must be a Greenhouse, Lever, or Ashby board or job link"
                )
            self.provider = ref.provider
            self.board_token = ref.board_token
            return self
        if not self.provider or not self.board_token:
            raise ValueError("provide either a careers url or provider + board_token")
        if "/" in self.board_token or any(ch.isspace() for ch in self.board_token):
            raise ValueError("board token must not contain slashes or whitespace")
        return self


PROFILE_SELECT = """
SELECT p.id, p.name, p.job_title, p.resume_text, p.level, p.remote_ok, p.metros,
       p.exclude, p.related_titles, p.active, p.needs_backfill, p.search_revision,
       p.last_search_timestamp, p.created_at, p.updated_at,
       c.match_count, c.saved_count, c.applied_count,
       r.created_at AS last_run_at, r.matches AS last_run_matches, r.error AS last_run_error
FROM search_profile p
LEFT JOIN LATERAL (
    SELECT count(*) FILTER (WHERE m.match_score IS NOT NULL OR m.user_action IS NOT NULL)
               AS match_count,
           count(*) FILTER (WHERE m.user_action = 'saved') AS saved_count,
           count(*) FILTER (WHERE m.user_action = 'applied') AS applied_count
    FROM job_match m WHERE m.search_profile_id = p.id
) c ON true
LEFT JOIN LATERAL (
    SELECT created_at, matches, error FROM match_run
    WHERE search_profile_id = p.id ORDER BY id DESC LIMIT 1
) r ON true
"""

MATCH_FROM = """
FROM job_match m
JOIN job_posting j ON j.id = m.job_posting_id
JOIN search_profile p ON p.id = m.search_profile_id
"""

MATCH_SELECT = (
    """
SELECT m.id, m.search_profile_id AS profile_id, p.name AS profile_name,
       j.id AS posting_id, j.title, j.company_name, j.location, j.is_remote,
       j.date_posted, j.salary_low, j.salary_high, m.application_url, j.closed_at,
       m.match_score, m.match_detail, m.match_source, m.user_action, m.user_action_at,
       m.match_feedback, m.created_at
"""
    + MATCH_FROM
)

BOARD_SELECT = """
SELECT a.id, a.provider, a.board_token, a.company_name, a.active, a.discovered_via,
       a.last_polled_at, a.last_success_at, a.consecutive_failures,
       coalesce(o.open_postings, 0) AS open_postings
FROM ats_company a
LEFT JOIN (
    SELECT ats_provider, ats_board_token, count(*) AS open_postings
    FROM job_posting
    WHERE closed_at IS NULL AND ats_provider IS NOT NULL
    GROUP BY ats_provider, ats_board_token
) o ON o.ats_provider = a.provider AND o.ats_board_token = a.board_token
"""


def _profile_out(row) -> dict:
    data = dict(row._mapping)
    data["level"] = _split_csv(data["level"])
    data["exclude"] = _split_csv(data["exclude"])
    data["metros"] = parse_list(data.get("metros"))
    data["related_titles"] = parse_list(data.get("related_titles")) or []
    data["remote_ok"] = bool(data.get("remote_ok", True))
    data["active"] = bool(data.get("active", True))
    data["needs_backfill"] = bool(data.get("needs_backfill", False))
    return data


def _match_out(row) -> dict:
    data = dict(row._mapping)
    data["match_detail"] = parse_json(data.get("match_detail"))
    data["match_source"] = parse_list(data.get("match_source"))
    if data.get("is_remote") is not None:
        data["is_remote"] = bool(data["is_remote"])
    return data


def _fetch_profile(conn: Connection, profile_id: int) -> dict:
    row = conn.execute(text(PROFILE_SELECT + " WHERE p.id = :id"), {"id": profile_id}).first()
    if row is None:
        raise HTTPException(404, "profile not found")
    return _profile_out(row)


def _fetch_match(conn: Connection, match_id: int) -> dict:
    row = conn.execute(text(MATCH_SELECT + " WHERE m.id = :id"), {"id": match_id}).first()
    if row is None:
        raise HTTPException(404, "match not found")
    return _match_out(row)


def _matching_inputs(profile: dict) -> dict:
    return {
        "job_title": profile["job_title"],
        "resume_text": profile["resume_text"],
        "level": set(_split_csv(profile["level"])),
        "remote_ok": profile["remote_ok"],
        "metros": None if profile["metros"] is None else sorted(profile["metros"]),
        "exclude": _split_csv(profile["exclude"]),
        "related_titles": list(profile["related_titles"] or []),
    }


router = APIRouter(prefix="/api")


@router.get("/stats")
def stats(engine: DB):
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
SELECT (SELECT count(*) FROM ats_company WHERE active) AS boards,
       (SELECT count(*) FROM job_posting WHERE closed_at IS NULL) AS open_postings,
       (SELECT count(*) FROM search_profile WHERE active) AS active_profiles,
       (SELECT count(*) FROM job_match) AS matches,
       (SELECT count(*) FROM job_match WHERE user_action = 'saved') AS saved,
       (SELECT count(*) FROM job_match WHERE user_action = 'applied') AS applied
"""
            )
        ).one()
    return dict(row._mapping)


@router.get("/metros")
def metros():
    return [{"key": key, "name": name} for key, name in _metro_names().items()]


@router.get("/profiles")
def list_profiles(engine: DB):
    with engine.connect() as conn:
        rows = conn.execute(text(PROFILE_SELECT + " ORDER BY p.id")).all()
    return [_profile_out(row) for row in rows]


@router.post("/profiles", status_code=201)
def create_profile(body: ProfileIn, engine: DB):
    with engine.begin() as conn:
        params = body.db_params()
        params["metros"] = dump_list_param(conn, params["metros"])
        params["related_titles"] = dump_list_param(conn, params["related_titles"])
        profile_id = conn.execute(
            text(
                """
INSERT INTO search_profile
    (name, job_title, resume_text, level, remote_ok, metros, exclude, related_titles,
     active, needs_backfill)
VALUES (:name, :job_title, :resume_text, :level, :remote_ok, :metros, :exclude,
        :related_titles, :active, true)
RETURNING id
"""
            ),
            params,
        ).scalar_one()
        return _fetch_profile(conn, profile_id)


@router.put("/profiles/{profile_id}")
def update_profile(profile_id: int, body: ProfileIn, engine: DB):
    params = body.db_params()
    with engine.begin() as conn:
        lock_clause = "" if is_sqlite(conn) else " FOR UPDATE"
        current = conn.execute(
            text(f"SELECT * FROM search_profile WHERE id = :id{lock_clause}"),
            {"id": profile_id},
        ).first()
        if current is None:
            raise HTTPException(404, "profile not found")
        current = dict(current._mapping)
        current["metros"] = parse_list(current.get("metros"))
        current["related_titles"] = parse_list(current.get("related_titles")) or []
        current["remote_ok"] = bool(current.get("remote_ok", True))
        current["active"] = bool(current.get("active", True))
        changed = _matching_inputs(current) != _matching_inputs(params)
        reactivated = body.active and not current["active"]
        db_params = {
            **params,
            "metros": dump_list_param(conn, params["metros"]),
            "related_titles": dump_list_param(conn, params["related_titles"]),
            "id": profile_id,
            "backfill": changed or reactivated,
            "bump": int(changed),
        }
        conn.execute(
            text(
                """
UPDATE search_profile
SET name = :name, job_title = :job_title, resume_text = :resume_text, level = :level,
    remote_ok = :remote_ok, metros = :metros, exclude = :exclude,
    related_titles = :related_titles, active = :active, updated_at = CURRENT_TIMESTAMP,
    needs_backfill = needs_backfill OR :backfill,
    search_revision = search_revision + :bump
WHERE id = :id
"""
            ),
            db_params,
        )
        return _fetch_profile(conn, profile_id)


@router.delete("/profiles/{profile_id}", status_code=204)
def delete_profile(profile_id: int, engine: DB):
    with engine.begin() as conn:
        deleted = conn.execute(
            text("DELETE FROM search_profile WHERE id = :id"), {"id": profile_id}
        ).rowcount
    if not deleted:
        raise HTTPException(404, "profile not found")


@router.get("/matches")
def list_matches(
    engine: DB,
    profile_id: int | None = None,
    min_score: Annotated[float | None, Query(ge=0, le=1)] = None,
    user_action: Literal["none", "saved", "applied", "dismissed", "all"] | None = None,
    q: str | None = None,
    include_closed: bool = False,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
):
    where = ["(m.match_score IS NOT NULL OR m.user_action IS NOT NULL)"]
    params: dict = {"limit": limit, "offset": offset}
    if profile_id is not None:
        where.append("m.search_profile_id = :profile_id")
        params["profile_id"] = profile_id
    if min_score is not None:
        where.append("m.match_score >= :min_score")
        params["min_score"] = min_score
    if user_action is None:
        where.append("(m.user_action IS NULL OR m.user_action != 'dismissed')")
    elif user_action == "none":
        where.append("m.user_action IS NULL")
    elif user_action != "all":
        where.append("m.user_action = :user_action")
        params["user_action"] = user_action
    if q and q.strip():
        escaped = q.strip().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        where.append("(lower(j.title) LIKE lower(:q) ESCAPE '\\' OR lower(j.company_name) LIKE lower(:q) ESCAPE '\\')")
        params["q"] = f"%{escaped}%"
    if not include_closed:
        where.append("j.closed_at IS NULL")
    clause = " WHERE " + " AND ".join(where)
    with engine.connect() as conn:
        total = conn.execute(text("SELECT count(*)" + MATCH_FROM + clause), params).scalar_one()
        rows = conn.execute(
            text(
                MATCH_SELECT
                + clause
                + " ORDER BY m.match_score DESC NULLS LAST, m.id DESC LIMIT :limit OFFSET :offset"
            ),
            params,
        ).all()
    return {"items": [_match_out(row) for row in rows], "total": total}


@router.patch("/matches/{match_id}")
def update_match(match_id: int, body: MatchUpdate, engine: DB):
    sets = ["updated_at = CURRENT_TIMESTAMP"]
    params = {"id": match_id}
    if "user_action" in body.model_fields_set:
        sets.append(
            "user_action_at = CASE WHEN (user_action = :user_action OR (user_action IS NULL AND :user_action IS NULL))"
            " THEN user_action_at WHEN :user_action IS NULL THEN NULL ELSE CURRENT_TIMESTAMP END"
        )
        sets.append("user_action = :user_action")
        params["user_action"] = body.user_action
    if "match_feedback" in body.model_fields_set:
        sets.append("match_feedback = :match_feedback")
        params["match_feedback"] = body.match_feedback
    with engine.begin() as conn:
        updated = conn.execute(
            text(f"UPDATE job_match SET {', '.join(sets)} WHERE id = :id"), params
        ).rowcount
        if not updated:
            raise HTTPException(404, "match not found")
        return _fetch_match(conn, match_id)


@router.get("/boards")
def list_boards(engine: DB):
    with engine.connect() as conn:
        rows = conn.execute(
            text(BOARD_SELECT + " ORDER BY lower(coalesce(a.company_name, a.board_token)), a.id")
        ).all()
    return [dict(row._mapping) for row in rows]


@router.post("/boards", status_code=201)
def add_board(body: BoardIn, engine: DB):
    with engine.begin() as conn:
        board_id = conn.execute(
            text(
                """
INSERT INTO ats_company (provider, board_token, company_name, discovered_via)
VALUES (:provider, :board_token, :company_name, 'manual')
ON CONFLICT (provider, board_token) DO UPDATE
SET active = true,
    consecutive_failures = 0,
    next_poll_at = CURRENT_TIMESTAMP,
    company_name = coalesce(EXCLUDED.company_name, ats_company.company_name)
RETURNING id
"""
            ),
            body.model_dump(),
        ).scalar_one()
        row = conn.execute(text(BOARD_SELECT + " WHERE a.id = :id"), {"id": board_id}).one()
    return dict(row._mapping)


def create_app(engine: Engine | None = None) -> FastAPI:
    app = FastAPI(title="Earlybird Scout")
    app.state.engine = engine
    app.include_router(router)
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

    @app.get("/", include_in_schema=False)
    def index():
        return FileResponse(STATIC_DIR / "index.html")

    return app


app = create_app()
