from datetime import datetime, timedelta, timezone
from unittest import mock

import pandas as pd

from earlybird_scout.ingestion.jobspy import (
    compute_since_hours,
    generate_job_postings,
    record_jobspy_companies,
    structured_usd_salary,
)


def test_compute_since_hours_bounds():
    assert compute_since_hours(None) == 504
    recent = datetime.now(timezone.utc) - timedelta(hours=2)
    assert compute_since_hours(recent) == 24
    older = datetime.now(timezone.utc) - timedelta(hours=72)
    assert 72 <= compute_since_hours(older) <= 84


def test_structured_usd_salary():
    assert structured_usd_salary(150000, 200000, "USD", "yearly") == (150000, 200000)
    assert structured_usd_salary(100000, 120000, "EUR", "yearly") == (None, None)


def test_generate_job_postings_and_record_companies():
    df = pd.DataFrame(
        [
            {
                "title": "Senior Data Engineer",
                "company": "Acme",
                "company_industry": "Software",
                "location": "Remote, US",
                "is_remote": True,
                "date_posted": datetime(2026, 12, 1),
                "job_level": "senior",
                "min_amount": 180000,
                "max_amount": 220000,
                "currency": "USD",
                "interval": "yearly",
                "emails": "",
                "job_url": "https://indeed.com/viewjob?jk=1",
                "job_url_direct": "https://boards.greenhouse.io/acme/jobs/12345",
                "site": "indeed",
                "description": "Build Spark pipelines",
            },
            {
                "title": "Spam Role",
                "company": "Jobot",
                "company_industry": "Recruiting",
                "location": "Remote",
                "is_remote": True,
                "date_posted": datetime(2026, 12, 1),
                "job_level": None,
                "min_amount": -1,
                "max_amount": -1,
                "currency": None,
                "interval": None,
                "emails": "",
                "job_url": "https://indeed.com/viewjob?jk=2",
                "job_url_direct": "https://example.com/2",
                "site": "indeed",
                "description": "Blacklisted company",
            },
        ]
    )
    postings = generate_job_postings(df)
    assert len(postings) == 1
    assert postings[0].application_provider == "greenhouse"
    assert postings[0].salary_low == 180000

    with mock.patch("earlybird_scout.ingestion.jobspy.upsert_ats_companies", return_value=1) as up:
        assert record_jobspy_companies(mock.MagicMock(), postings) == 1
    refs = up.call_args.args[1]
    assert len(refs) == 1
    assert (refs[0].provider, refs[0].board_token) == ("greenhouse", "acme")
