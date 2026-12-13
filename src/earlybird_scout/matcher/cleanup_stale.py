"""Remove stale un-actioned matches for closed postings."""

from sqlalchemy import text

from earlybird_scout.common.logging import get_logger
from earlybird_scout.matcher.helpers import engine

logger = get_logger("earlybird_scout-cleanup-stale")


def cleanup_stale_matches(conn=None) -> int:
    sql = text(
        """
        DELETE FROM job_match jm
        USING job_posting jp
        WHERE jm.job_posting_id = jp.id
          AND jp.closed_at IS NOT NULL
          AND jm.user_action IS NULL
        """
    )
    if conn is not None:
        return conn.execute(sql).rowcount or 0
    with engine.begin() as c:
        return c.execute(sql).rowcount or 0


if __name__ == "__main__":
    removed = cleanup_stale_matches()
    logger.info("Removed %s stale job_match rows", removed)
