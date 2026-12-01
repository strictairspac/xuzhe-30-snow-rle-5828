from hashlib import sha256

from sqlalchemy import (
    BigInteger, Column, Connection, Integer, SmallInteger, String, Table, func, select,
)
from sqlalchemy.dialects.mysql import LONGBLOB, insert

from src.encoding import now_ms
from src.models import metadata

from .inputs import Sweep


class PageDamaged(RuntimeError):
    """数据库回读的编码页与原地址摘要不一致。"""


cold_pages = Table(
    "snow_cold_pages", metadata,
    Column("line_id", String(16, collation="ascii_bin"), primary_key=True),
    Column("sample_pitch_mm", SmallInteger, primary_key=True),
    Column("digest", String(64, collation="ascii_bin"), primary_key=True),
    Column("content", LONGBLOB, nullable=False),
    mysql_engine="InnoDB",
    mysql_charset="ascii",
)

# 地址台账：记录每个曾经归档过的地址。页内容可以丢失或损坏，台账不受影响，
# 因此能区分“从未归档”（查无此页）与“归档过但页丢了/读坏了”（可修复或坏档）。
cold_page_catalog = Table(
    "snow_cold_page_catalog", metadata,
    Column("line_id", String(16, collation="ascii_bin"), primary_key=True),
    Column("sample_pitch_mm", SmallInteger, primary_key=True),
    Column("digest", String(64, collation="ascii_bin"), primary_key=True),
    Column("archived_at_ms", BigInteger, nullable=False),
    mysql_engine="InnoDB",
    mysql_charset="ascii",
)

# 修复记录按地址唯一。重复成功修复只更新同一行，不追加重复记录。
page_repairs = Table(
    "snow_page_repairs", metadata,
    Column("line_id", String(16, collation="ascii_bin"), primary_key=True),
    Column("sample_pitch_mm", SmallInteger, primary_key=True),
    Column("digest", String(64, collation="ascii_bin"), primary_key=True),
    Column("status", String(16), nullable=False),
    Column("source_run_id", String(36)),
    Column("attempts", Integer, nullable=False),
    Column("first_at_ms", BigInteger, nullable=False),
    Column("last_at_ms", BigInteger, nullable=False),
    mysql_engine="InnoDB",
    mysql_charset="ascii",
)


def store(connection: Connection, sweep: Sweep, content: bytes) -> str:
    digest = sha256(content).hexdigest()
    statement = insert(cold_pages).values(
        line_id=sweep.line_id,
        sample_pitch_mm=sweep.sample_pitch_mm,
        digest=digest,
        content=func.unhex(content.hex()),
    )
    connection.execute(statement.on_duplicate_key_update(digest=cold_pages.c.digest))
    _remember(connection, sweep.line_id, sweep.sample_pitch_mm, digest)
    return digest


def _remember(connection: Connection, line_id: str, pitch: int, digest: str) -> None:
    statement = insert(cold_page_catalog).values(
        line_id=line_id,
        sample_pitch_mm=pitch,
        digest=digest,
        archived_at_ms=now_ms(),
    )
    connection.execute(statement.on_duplicate_key_update(
        archived_at_ms=cold_page_catalog.c.archived_at_ms,
    ))


def row_present(connection: Connection, line_id: str, pitch: int, digest: str) -> bool:
    """页行是否仍在（内容可能损坏），用于区分“归档过但读坏了”和“从未归档”。"""
    statement = select(cold_pages.c.content).where(
        cold_pages.c.line_id == line_id,
        cold_pages.c.sample_pitch_mm == pitch,
        cold_pages.c.digest == digest,
    )
    return connection.execute(statement).first() is not None


def was_archived(connection: Connection, line_id: str, pitch: int, digest: str,
                 lock: bool = False) -> bool:
    statement = select(cold_page_catalog.c.digest).where(
        cold_page_catalog.c.line_id == line_id,
        cold_page_catalog.c.sample_pitch_mm == pitch,
        cold_page_catalog.c.digest == digest,
    )
    if lock:
        statement = statement.with_for_update()
    return connection.execute(statement).first() is not None


def restore(connection: Connection, line_id: str, pitch: int, digest: str, content: bytes) -> None:
    """把重建出的页写回原地址，覆盖丢失或损坏的内容。"""
    if sha256(content).hexdigest() != digest:
        raise ValueError("重建页摘要与原地址不符")
    hexed = content.hex()
    statement = insert(cold_pages).values(
        line_id=line_id,
        sample_pitch_mm=pitch,
        digest=digest,
        content=func.unhex(hexed),
    )
    connection.execute(statement.on_duplicate_key_update(content=func.unhex(hexed)))


def read(connection: Connection, line_id: str, pitch: int, digest: str) -> bytes | None:
    statement = select(cold_pages.c.content).where(
        cold_pages.c.line_id == line_id,
        cold_pages.c.sample_pitch_mm == pitch,
        cold_pages.c.digest == digest,
    )
    row = connection.execute(statement).one_or_none()
    if row is None:
        return None
    data = bytes(row.content)
    if sha256(data).hexdigest() != digest:
        raise PageDamaged("数据库回读页校验和不一致")
    return data
