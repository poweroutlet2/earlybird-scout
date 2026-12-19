import os
from dataclasses import dataclass

from dotenv import load_dotenv

if os.getenv("REALISTIC_MODE") != "1":
    if os.getenv("PYTHON_DOTENV_DISABLED") != "1":
        load_dotenv()


@dataclass(frozen=True)
class Config:
    embedding_model: str = os.getenv("MATCH_EMBEDDING_MODEL", "mongodb/voyage-4-lite")
    dims: int = int(os.getenv("MATCH_EMBEDDING_DIMS", "256"))
    job_text_length: int = int(os.getenv("MATCH_JOB_TEXT_LENGTH", "1200"))
    semantic_threshold: float = float(os.getenv("MATCH_SEMANTIC_THRESHOLD", "0.48"))
    top_k: int = int(os.getenv("MATCH_BACKFILL_TOP_K", "150"))
    chunk_size: int = int(os.getenv("MATCH_JOB_CHUNK_SIZE", "2000"))
    batch_size: int = int(os.getenv("MATCH_EMBEDDING_BATCH_SIZE", "64"))
    max_search_failures: int = int(os.getenv("MATCH_MAX_SEARCH_FAILURES", "3"))
    max_resume_chars: int = int(os.getenv("MATCH_MAX_RESUME_CHARS", "20000"))
    max_posting_chars: int = int(os.getenv("MATCH_MAX_POSTING_CHARS", "25000"))
    max_scored_backfill: int = int(os.getenv("MATCH_MAX_SCORED_BACKFILL", "1500"))
    daily_budget: float = float(os.getenv("MATCH_DAILY_BUDGET_USD", "5"))
    daily_budget_per_search: float = float(
        os.getenv("MATCH_DAILY_BUDGET_PER_SEARCH_USD", "0.10")
    )
    owner_daily_budget: float = float(
        os.getenv(
            "MATCH_OWNER_DAILY_BUDGET_USD",
            os.getenv("MATCH_USER_DAILY_BUDGET_USD", "2"),
        )
    )
    jev_concurrency: int = max(1, min(16, int(os.getenv("MATCH_JEV_CONCURRENCY", "4"))))
    fast_slice_seconds: float = float(os.getenv("MATCH_FAST_SLICE_SECONDS", "20"))
    jev_model: str = "jev-1.14.0"
    question_version: str = "noul-v1"

    @property
    def user_daily_budget(self) -> float:
        return self.owner_daily_budget


CONFIG = Config()
