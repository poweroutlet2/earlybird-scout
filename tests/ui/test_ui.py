import os
from datetime import datetime

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text

from earlybird_scout.ui.app import create_app

TEST_DB_URL = os.getenv("TEST_DATABASE_URL")


@pytest.fixture
def client():
    if not TEST_DB_URL:
        pytest.skip("TEST_DATABASE_URL not set")
    engine = create_engine(TEST_DB_URL)
    with engine.begin() as conn:
        conn.execute(
            text(
                "TRUNCATE job_match, match_run, search_embedding, job_posting_embedding, "
                "search_profile, job_posting, ats_company RESTART IDENTITY CASCADE"
            )
        )
    app = create_app(engine=engine)
    with TestClient(app) as tc:
        yield tc, engine


def test_ui_end_to_end(client):
    tc, engine = client

    res = tc.get("/")
    assert res.status_code == 200
    assert "Earlybird Scout" in res.text

    res = tc.get("/api/stats")
    assert res.status_code == 200
    assert res.json()["open_postings"] == 0

    # Add an ATS board by pasting a careers URL
    res = tc.post(
        "/api/boards",
        json={"url": "https://jobs.ashbyhq.com/modal", "company_name": "Modal"},
    )
    assert res.status_code == 201
    assert res.json()["provider"] == "ashby"
    assert res.json()["board_token"] == "modal"

    # Reject non-ATS URLs
    bad = tc.post("/api/boards", json={"url": "https://example.com/careers"})
    assert bad.status_code == 422

    # Create a search profile
    res = tc.post(
        "/api/profiles",
        json={
            "name": "Data Infra",
            "job_title": "Software Engineer",
            "resume_text": "Python Spark Databricks",
            "level": ["senior level"],
            "remote_ok": True,
        },
    )
    assert res.status_code == 201
    profile_id = res.json()["id"]

    # Seed a posting and a match row directly
    with engine.begin() as conn:
        posting_id = conn.execute(
            text(
                """
                INSERT INTO job_posting (
                    application_url, source, title, location, is_remote, date_posted,
                    application_provider, company_name, ats_provider, ats_board_token, ats_job_id
                )
                VALUES (
                    'https://jobs.ashbyhq.com/modal/1', 'ats_board',
                    'Senior Data Infra Engineer', 'Remote, US', true, :dt,
                    'ashby', 'Modal', 'ashby', 'modal', '1'
                )
                RETURNING id
                """
            ),
            {"dt": datetime(2026, 12, 10)},
        ).scalar_one()
        match_id = conn.execute(
            text(
                """
                INSERT INTO job_match (
                    job_posting_id, search_profile_id, application_url,
                    application_provider, match_score, match_source
                )
                VALUES (:jp, :sp, 'https://jobs.ashbyhq.com/modal/1', 'ashby', 0.91, ARRAY['semantic'])
                RETURNING id
                """
            ),
            {"jp": posting_id, "sp": profile_id},
        ).scalar_one()

    # Browse and update match
    res = tc.get(f"/api/matches?profile_id={profile_id}&min_score=0.5")
    assert res.status_code == 200
    body = res.json()
    assert body["total"] == 1
    assert body["items"][0]["id"] == match_id

    res = tc.patch(f"/api/matches/{match_id}", json={"user_action": "saved"})
    assert res.status_code == 200
    assert res.json()["user_action"] == "saved"

    # Delete profile
    res = tc.delete(f"/api/profiles/{profile_id}")
    assert res.status_code == 204
