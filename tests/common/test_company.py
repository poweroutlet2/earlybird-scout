import os

import pytest
from sqlalchemy import create_engine, text

from earlybird_scout.common.company import company_key, company_key_sql, normalize_company


@pytest.mark.parametrize("value", [None, "", " ", "NaN", "nan", "None", float("nan")])
def test_missing(value):
    assert normalize_company(value) is None


def test_keys():
    assert company_key(" Acme ") == "name:acme"
    assert company_key("NaN", "Ashby", "heron-power") == "board:ashby:heron-power"
    assert (
        company_key(None, url="https://jobs.lever.co/acme/123")
        == "url:jobs.lever.co/acme"
    )
    assert company_key(None, url="https://jobs.lever.co/other/123") != company_key(
        None, url="https://jobs.lever.co/acme/123"
    )


def test_sql_matches_python():
    db_url = os.getenv("TEST_DATABASE_URL")
    if not db_url:
        pytest.skip("TEST_DATABASE_URL not set")
    engine = create_engine(db_url)
    rows = [
        (" Acme ", "ashby", "a", "https://jobs.ashbyhq.com/a/1"),
        ("NaN", "ashby", "a", "https://jobs.ashbyhq.com/a/1"),
        (None, None, None, "https://jobs.lever.co/acme/1"),
    ]
    sql = company_key_sql("p")
    with engine.connect() as conn:
        for name, provider, token, url in rows:
            actual = conn.execute(
                text(
                    f"SELECT {sql} FROM ("
                    "SELECT CAST(:name AS text) AS company_name, "
                    "CAST(:provider AS text) AS application_provider, "
                    "CAST(:token AS text) AS ats_board_token, "
                    "CAST(:url AS text) AS application_url, 1 AS id"
                    ") p"
                ),
                {"name": name, "provider": provider, "token": token, "url": url},
            ).scalar()
            assert actual == company_key(name, provider, token, url, 1)
