from unittest.mock import Mock

import pytest

from earlybird_scout.ingestion.company_names import resolve_company_name


@pytest.mark.parametrize(
    "provider,payload,expected",
    [
        ("ashby", "<title>Heron Power</title>", "Heron Power"),
        (
            "lever",
            '<meta property="og:site_name" content="Acme &amp; Co">',
            "Acme & Co",
        ),
        ("greenhouse", None, "Green Inc"),
    ],
)
def test_resolver(monkeypatch, provider, payload, expected):
    resolve_company_name.cache_clear()
    response = Mock(text=payload, status_code=200)
    response.json.return_value = {"name": "Green Inc"}
    get = Mock(return_value=response)
    monkeypatch.setattr("earlybird_scout.ingestion.company_names.requests.get", get)
    assert resolve_company_name(provider, "sample")[0] == expected
    assert resolve_company_name(provider, "sample")[0] == expected
    assert get.call_count == 1


def test_failure_fallback(monkeypatch):
    import requests

    resolve_company_name.cache_clear()
    monkeypatch.setattr(
        "earlybird_scout.ingestion.company_names.requests.get",
        Mock(side_effect=requests.Timeout),
    )
    assert resolve_company_name("ashby", "cmr.london") == ("Cmr London", "board_token")


def test_encoded_token(monkeypatch):
    resolve_company_name.cache_clear()
    response = Mock(text="<title>Edison Scientific Jobs</title>", status_code=200)
    get = Mock(return_value=response)
    monkeypatch.setattr("earlybird_scout.ingestion.company_names.requests.get", get)
    assert resolve_company_name("ashby", "edison%20scientific")[0] == "Edison Scientific"
    assert get.call_args.args[0] == "https://jobs.ashbyhq.com/edison%20scientific"


def test_fallback_is_not_cached_and_retries(monkeypatch):
    import requests

    resolve_company_name.cache_clear()
    monkeypatch.setattr("earlybird_scout.ingestion.company_names.time.sleep", lambda s: None)
    ok = Mock(text="<title>AO Garcia Agency</title>", status_code=200)
    get = Mock(side_effect=[requests.Timeout, requests.Timeout, ok])
    monkeypatch.setattr("earlybird_scout.ingestion.company_names.requests.get", get)
    assert resolve_company_name("lever", "aogarciaagency") == ("Aogarciaagency", "board_token")
    assert resolve_company_name("lever", "aogarciaagency") == ("AO Garcia Agency", "lever_metadata")
    assert get.call_count == 3


def test_rate_limit_is_retried(monkeypatch):
    resolve_company_name.cache_clear()
    monkeypatch.setattr("earlybird_scout.ingestion.company_names.time.sleep", lambda s: None)
    limited = Mock(status_code=429)
    ok = Mock(text="<title>Kled AI</title>", status_code=200)
    monkeypatch.setattr(
        "earlybird_scout.ingestion.company_names.requests.get", Mock(side_effect=[limited, ok])
    )
    assert resolve_company_name("ashby", "kled-ai") == ("Kled AI", "ashby_metadata")


def test_uuid_titles_fall_back_but_token_named_companies_resolve(monkeypatch):
    resolve_company_name.cache_clear()
    uuid = "f7d8749a-72d6-407c-bf98-292ea630c73a"
    response = Mock(text=f"<title>{uuid} Jobs</title>", status_code=200)
    monkeypatch.setattr(
        "earlybird_scout.ingestion.company_names.requests.get", Mock(return_value=response)
    )
    assert resolve_company_name("ashby", uuid)[1] == "board_token"
    response.text = "<title>Wayve</title>"
    assert resolve_company_name("ashby", "wayve") == ("Wayve", "ashby_metadata")
