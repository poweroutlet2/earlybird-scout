import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from earlybird_scout.common.db import configure_sqlite_engine, ensure_sqlite_schema

if os.getenv("PYTHON_DOTENV_DISABLED") != "1":
    load_dotenv(override=False)

DEFAULT_DATA_DIR = Path(os.getenv("EARLYBIRD_SCOUT_HOME", Path.home() / ".earlybird-scout"))
DEFAULT_SQLITE_PATH = DEFAULT_DATA_DIR / "scout.db"


def default_database_url() -> str:
    return f"sqlite:///{DEFAULT_SQLITE_PATH}"


DATABASE_URL = os.getenv("DATABASE_URL") or default_database_url()


def get_database_url() -> str:
    return os.getenv("DATABASE_URL") or default_database_url()


def _prepare_sqlite_path(url: str) -> None:
    if url.startswith("sqlite:///") and not url.startswith("sqlite:///:memory:"):
        db_path = Path(url.removeprefix("sqlite:///"))
        db_path.parent.mkdir(parents=True, exist_ok=True)


def get_engine(
    db_url: str | None = None,
    pool_size: int = 10,
    max_overflow: int = 20,
    ensure_schema: bool = True,
):
    url = db_url or get_database_url()
    if url.startswith("sqlite"):
        _prepare_sqlite_path(url)
        engine = create_engine(url, connect_args={"check_same_thread": False})
        configure_sqlite_engine(engine)
        if ensure_schema:
            ensure_sqlite_schema(engine)
        return engine
    return create_engine(
        url,
        pool_size=pool_size,
        max_overflow=max_overflow,
    )


def get_session(db_url: str | None = None, pool_size: int | None = None):
    url = db_url or get_database_url()
    if url.startswith("sqlite"):
        engine = get_engine(db_url=url)
    else:
        pool_args = {"pool_size": pool_size, "max_overflow": 0} if pool_size else {}
        engine = create_engine(url, **pool_args)
    Session = sessionmaker(
        bind=engine,
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
    )
    return Session()
