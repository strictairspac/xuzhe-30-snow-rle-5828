from sqlalchemy import select
from sqlalchemy.dialects.mysql import insert

from src.encoding import now_ms

from src.domain.archive import page_repairs


DAMAGED = "damaged"
RESTORED = "restored"


def _line(connection, address: tuple[str, int, str], status: str, source_run_id: str | None):
    line_id, pitch, digest = address
    statement = insert(page_repairs).values(
        line_id=line_id, sample_pitch_mm=pitch, digest=digest,
        status=status, source_run_id=source_run_id, attempts=1,
        first_at_ms=now_ms(), last_at_ms=now_ms(),
    )
    statement = statement.on_duplicate_key_update(
        status=statement.inserted.status,
        source_run_id=statement.inserted.source_run_id,
        attempts=page_repairs.c.attempts + 1,
        last_at_ms=statement.inserted.last_at_ms,
    )
    connection.execute(statement)
    return connection.execute(select(page_repairs.c.attempts, page_repairs.c.first_at_ms).where(
        page_repairs.c.line_id == line_id,
        page_repairs.c.sample_pitch_mm == pitch,
        page_repairs.c.digest == digest,
    )).one()


def mark_damaged(connection, address: tuple[str, int, str]) -> int:
    attempts, _ = _line(connection, address, DAMAGED, None)
    return attempts


def mark_restored(connection, address: tuple[str, int, str], source_run_id: str) -> int:
    attempts, _ = _line(connection, address, RESTORED, source_run_id)
    return attempts
