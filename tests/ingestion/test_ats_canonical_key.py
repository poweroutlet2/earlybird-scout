"""Contracts for ATS canonical-key upsert and single-head migration."""

from pathlib import Path

from earlybird_scout.common.models import JobPosting
from earlybird_scout.ingestion.ats_boards import _ADOPT_LEGACY_SQL, _UPSERT_JOBS_SQL

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
ALEMBIC_INI = REPO_ROOT / "alembic.ini"


class TestUpsertUniqueKeyContracts:
    def test_adoption_fills_null_ats_keys_on_url_match(self):
        sql = str(_ADOPT_LEGACY_SQL)
        assert "jp.application_url_hash = digest(v.application_url" in sql
        assert "jp.ats_job_id IS DISTINCT FROM v.ats_job_id" in sql
        assert "ats_job_id = v.ats_job_id" in sql

    def test_upsert_conflicts_on_canonical_key_and_skips_unchanged(self):
        sql = str(_UPSERT_JOBS_SQL)
        assert (
            "ON CONFLICT (ats_provider, ats_job_id) WHERE ats_job_id IS NOT NULL"
            " DO UPDATE" in sql
        )
        assert "IS DISTINCT FROM" in sql

    def test_model_declares_unique_partial_canonical_index(self):
        indexes = [
            i
            for i in JobPosting.__table__.indexes
            if i.name == "uq_job_posting_ats_provider_job_id"
        ]
        assert indexes, "missing uq_job_posting_ats_provider_job_id on JobPosting"
        index = indexes[0]
        assert index.unique is True
        assert [c.name for c in index.columns] == ["ats_provider", "ats_job_id"]
        assert (
            str(index.dialect_options["postgresql"]["where"])
            == "ats_job_id IS NOT NULL"
        )


def test_single_alembic_head():
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    script = ScriptDirectory.from_config(Config(str(ALEMBIC_INI)))
    assert len(script.get_heads()) == 1
