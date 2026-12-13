from earlybird_scout.ingestion.utils import (
    AtsJobRef,
    detect_is_remote,
    parse_ats_url,
    process_ashby_url,
    process_lever_url,
    set_application_provider,
)


class TestParseAtsUrl:
    def test_greenhouse_path_form(self):
        assert parse_ats_url("https://job-boards.greenhouse.io/stripe/jobs/5553078") == AtsJobRef(
            provider="greenhouse", board_token="stripe", job_id="5553078"
        )

    def test_greenhouse_regional_hosts(self):
        for url, token in (
            ("https://boards.greenhouse.io/acme/jobs/123", "acme"),
            ("https://job-boards.eu.greenhouse.io/acmeeu/jobs/456", "acmeeu"),
            ("https://job-boards.anz.greenhouse.io/AcmeAnz/jobs/789", "acmeanz"),
        ):
            assert parse_ats_url(url).board_token == token

    def test_greenhouse_embed_with_for(self):
        ref = parse_ats_url(
            "https://boards.greenhouse.io/embed/job_app?for=seatgeek&token=1234567"
        )
        assert ref == AtsJobRef(
            provider="greenhouse", board_token="seatgeek", job_id="1234567"
        )

    def test_greenhouse_embed_without_for_has_no_token(self):
        ref = parse_ats_url("https://boards.greenhouse.io/embed/job_app?token=7099565")
        assert ref == AtsJobRef(
            provider="greenhouse", board_token=None, job_id="7099565"
        )

    def test_greenhouse_gh_jid_form(self):
        ref = parse_ats_url("https://boards.greenhouse.io/offerfit?gh_jid=4472546005")
        assert ref == AtsJobRef(
            provider="greenhouse", board_token="offerfit", job_id="4472546005"
        )

    def test_greenhouse_board_root(self):
        assert parse_ats_url("https://job-boards.greenhouse.io/centessapharma") == AtsJobRef(
            provider="greenhouse", board_token="centessapharma"
        )

    def test_greenhouse_rejects_unknown_paths(self):
        assert parse_ats_url("https://app5.greenhouse.io/sdash/4403355005") is None

    def test_lever_forms(self):
        assert parse_ats_url(
            "https://jobs.lever.co/palantir/4fc9603b-95c6-4d05-8d5a-4247fa108418"
        ) == AtsJobRef(
            provider="lever",
            board_token="palantir",
            job_id="4fc9603b-95c6-4d05-8d5a-4247fa108418",
        )
        assert parse_ats_url(
            "https://jobs.lever.co/aircall/7eec7634-230e-4f21-a0b4-0e2da7e78f7f/apply?lever-source=LinkedIn"
        ) == AtsJobRef(
            provider="lever",
            board_token="aircall",
            job_id="7eec7634-230e-4f21-a0b4-0e2da7e78f7f",
        )
        assert parse_ats_url("https://jobs.eu.lever.co/company/abcd1234-95c6-4d05-8d5a-4247fa108418").board_token == "company"
        assert parse_ats_url("https://jobs.lever.co/palantir") == AtsJobRef(
            provider="lever", board_token="palantir"
        )

    def test_ashby_forms(self):
        assert parse_ats_url(
            "https://jobs.ashbyhq.com/Lorikeet/551c481b-b278-4e8f-9458-4d8c9d82b407"
        ) == AtsJobRef(
            provider="ashby",
            board_token="lorikeet",
            job_id="551c481b-b278-4e8f-9458-4d8c9d82b407",
        )
        assert parse_ats_url(
            "https://jobs.ashbyhq.com/Lorikeet/551c481b-b278-4e8f-9458-4d8c9d82b407/application"
        ) == AtsJobRef(
            provider="ashby",
            board_token="lorikeet",
            job_id="551c481b-b278-4e8f-9458-4d8c9d82b407",
        )
        assert parse_ats_url("https://jobs.ashbyhq.com/openai") == AtsJobRef(
            provider="ashby", board_token="openai"
        )

    def test_rejects_non_ats_urls(self):
        for url in (
            "https://www.google.com/search?q=x",
            "https://www.crossriver.com/greenhouse?gh_jid=6682943003",
            "https://example.com/jobs/123",
            "",
            None,
        ):
            assert parse_ats_url(url) is None


class TestProcessLeverUrl:
    def test_canonical_job_url(self):
        url = "https://jobs.lever.co/loopreturns/4fc9603b-95c6-4d05-8d5a-4247fa108418"
        assert process_lever_url(url) == url

    def test_strips_apply_suffix_and_query(self):
        url = (
            "https://jobs.lever.co/aircall/7eec7634-230e-4f21-a0b4-0e2da7e78f7f"
            "/apply?lever-source=LinkedIn"
        )
        assert (
            process_lever_url(url)
            == "https://jobs.lever.co/aircall/7eec7634-230e-4f21-a0b4-0e2da7e78f7f"
        )

    def test_accepts_eu_host(self):
        url = "https://jobs.eu.lever.co/company/4fc9603b-95c6-4d05-8d5a-4247fa108418"
        assert process_lever_url(url) == url

    def test_rejects_non_lever_and_incomplete(self):
        assert process_lever_url("https://boards.greenhouse.io/foo/jobs/1") is None
        assert process_lever_url("https://jobs.lever.co/only-company") is None
        assert process_lever_url("") is None


class TestProcessAshbyUrl:
    def test_canonical_job_url(self):
        url = (
            "https://jobs.ashbyhq.com/Lorikeet/"
            "551c481b-b278-4e8f-9458-4d8c9d82b407"
        )
        assert process_ashby_url(url) == url

    def test_strips_application_suffix_and_query(self):
        url = (
            "https://jobs.ashbyhq.com/Lorikeet/"
            "551c481b-b278-4e8f-9458-4d8c9d82b407"
            "/application?utm_source=yxGAZp8Mp7"
        )
        assert (
            process_ashby_url(url)
            == "https://jobs.ashbyhq.com/Lorikeet/"
            "551c481b-b278-4e8f-9458-4d8c9d82b407"
        )

    def test_strips_apply_suffix(self):
        url = (
            "https://jobs.ashbyhq.com/Lorikeet/"
            "551c481b-b278-4e8f-9458-4d8c9d82b407/apply"
        )
        assert (
            process_ashby_url(url)
            == "https://jobs.ashbyhq.com/Lorikeet/"
            "551c481b-b278-4e8f-9458-4d8c9d82b407"
        )

    def test_rejects_non_ashby_and_incomplete(self):
        assert process_ashby_url("https://jobs.lever.co/foo/bar") is None
        assert process_ashby_url("https://jobs.ashbyhq.com/only-company") is None
        assert process_ashby_url("") is None


class TestDetectIsRemote:
    def test_spacex_remote_work_not_considered(self):
        assert detect_is_remote(
            location="Bastrop, TX", title="Data Engineer, Application Software",
            description="This position is based in Bastrop, TX (Austin area) and "
            "requires being on-site; hybrid or remote work not considered",
        ) is False

    def test_structured_bool_is_authoritative(self):
        assert detect_is_remote(structured_is_remote=True) is True
        assert (
            detect_is_remote(structured_is_remote=False, title="Remote Engineer")
            is False
        )

    def test_workplace_type_remote(self):
        assert detect_is_remote(workplace_type="Remote", location="Austin") is True
        assert detect_is_remote(workplace_type="remote") is True
        assert detect_is_remote(workplace_type="Fully Remote") is True

    def test_workplace_type_non_remote_wins_over_description(self):
        for workplace in ("Hybrid", "OnSite", "on-site", "On site", "Hybrid (US)"):
            assert (
                detect_is_remote(
                    workplace_type=workplace,
                    description="This is a fully remote position.",
                )
                is False
            )

    def test_unknown_workplace_type_falls_through_to_text(self):
        assert detect_is_remote(workplace_type="Mars", title="Engineer") is False
        assert detect_is_remote(workplace_type="", title="Remote Engineer") is True

    def test_remote_flag_true_short_circuits(self):
        assert detect_is_remote(is_remote_flag=True, location="New York") is True

    def test_remote_flag_false_still_uses_text(self):
        assert detect_is_remote(is_remote_flag=False, title="Remote Engineer") is True
        assert detect_is_remote(is_remote_flag=False) is False

    def test_us_remote_location_variants(self):
        for loc in ["Remote - USA", "Remote (US)", "US Remote", "Remote, United States",
                    "Remote - North America", "North America", "Americas",
                    "Anywhere in the United States", "U.S. Remote"]:
            assert detect_is_remote(location=loc) is True, loc

    def test_description_negation_does_not_beat_remote_location(self):
        desc = "This is not a remote-optional role; pay transparency applies."
        assert detect_is_remote(location="Remote - USA", description=desc) is True
        assert detect_is_remote(location="Austin, TX", description=desc) is False

    def test_location_negation_and_hybrid_still_win(self):
        assert detect_is_remote(location="Not remote - New York") is False
        assert detect_is_remote(location="Remote/Hybrid if local to Maryland") is False
        assert detect_is_remote(location="Anywhere in France") is False

    def test_location_and_title_remote_markers(self):
        assert detect_is_remote(location="Remote - US") is True
        assert detect_is_remote(location="US / Remote") is True
        assert detect_is_remote(location="Remote") is True
        assert detect_is_remote(title="Remote Support Engineer") is True

    def test_location_and_title_without_remote(self):
        assert detect_is_remote(location="Dublin", title="Abuse Investigator") is False

    def test_short_field_with_hybrid_and_remote_is_ambiguous(self):
        assert detect_is_remote(location="New York (Remote/Hybrid)") is False

    def test_description_negations_are_not_remote(self):
        for text in (
            "This is not a remote position.",
            "No remote work allowed.",
            "Remote not available for this role.",
            "This is a non-remote role.",
            "Not a remote role.",
            "Remote work is not available.",
            "This job cannot be done remotely.",
            "The role is not remote.",
        ):
            assert detect_is_remote(title="Engineer", description=text) is False, text

    def test_negation_overrides_remote_text_elsewhere(self):
        assert (
            detect_is_remote(
                title="Engineer",
                location="Austin, TX",
                description="Please note: this is not a remote position.",
            )
            is False
        )

    def test_description_only_requires_explicit_phrases(self):
        for text in (
            "This is a remote position based anywhere in the US.",
            "This is a fully remote role.",
            "We are 100% remote.",
            "You can work from home every day.",
            "Enjoy remote work every day.",
            "Working from home is the norm here.",
            "This is a remote (US) opportunity.",
            "Remote job with occasional travel.",
        ):
            assert detect_is_remote(title="Engineer", description=text) is True, text

    def test_incidental_remote_mentions_are_not_remote(self):
        for text in (
            "Join our remote-friendly culture.",
            "You will work with remote teams across the globe.",
            "You will manage remote workers.",
            "The office is not remote accessible.",
            "You will support our remote engineering teams.",
        ):
            assert detect_is_remote(title="Engineer", description=text) is False, text

    def test_no_signals_returns_false(self):
        assert detect_is_remote() is False
        assert (
            detect_is_remote(
                location="New York, NY",
                title="Software Engineer",
                description="We build software.",
            )
            is False
        )


class TestSetApplicationProvider:
    def test_lever(self):
        assert (
            set_application_provider(
                "https://jobs.lever.co/loopreturns/4fc9603b-95c6-4d05-8d5a-4247fa108418"
            )
            == "lever"
        )

    def test_ashby(self):
        assert (
            set_application_provider(
                "https://jobs.ashbyhq.com/Lorikeet/"
                "551c481b-b278-4e8f-9458-4d8c9d82b407"
            )
            == "ashby"
        )

    def test_greenhouse_unchanged(self):
        assert (
            set_application_provider(
                "https://boards.greenhouse.io/embed/job_app?token=123"
            )
            == "greenhouse"
        )


class TestBoardTokenNormalization:
    def test_normalize_board_token(self):
        from earlybird_scout.ingestion.utils import normalize_board_token

        assert normalize_board_token(" 8090%20Solutions%20Inc ") == "8090 solutions inc"
        assert normalize_board_token("  ") is None
        assert normalize_board_token(None) is None

    def test_parse_ats_url_decodes_ashby_token(self):
        from earlybird_scout.ingestion.utils import parse_ats_url

        ref = parse_ats_url("https://jobs.ashbyhq.com/Applied%20Compute/ABC-1")
        assert ref.board_token == "applied compute"
