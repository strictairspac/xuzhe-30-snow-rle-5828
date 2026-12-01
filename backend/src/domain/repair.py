from hashlib import sha256

from sqlalchemy import Connection, select

from src.constants import Status
from src.models import inputs, results, runs
from src.repositories import repairs

from . import archive
from .codec import encode
from .inputs import Payload


INTACT = "intact"
RESTORED = "restored"
DAMAGED = "damaged"
NOT_ARCHIVED = "not_archived"


def _references_page(evidence, line_id: str, pitch: int, digest: str) -> bool:
    if not isinstance(evidence, dict):
        return False
    for sweep in evidence.get("sweeps", []):
        page = sweep.get("page") if isinstance(sweep, dict) else None
        if not isinstance(page, dict):
            continue
        if (sweep.get("line_id") == line_id
                and page.get("sample_pitch_mm") == pitch
                and page.get("sha256") == digest):
            return True
    return False


def _source_content(connection: Connection, input_id: str, line_id: str,
                    pitch: int, digest: str) -> bytes | None:
    """从已完成交班引用的原始测线重建编码页；摘要对得上才返回。"""
    payload = connection.execute(
        select(inputs.c.payload).where(inputs.c.id == input_id)
    ).scalar_one()
    for sweep in Payload.model_validate(payload).sweeps:
        if sweep.line_id != line_id or sweep.sample_pitch_mm != pitch:
            continue
        content = encode(sweep)
        if sha256(content).hexdigest() == digest:
            return content
    return None


def _search(connection: Connection, line_id: str, pitch: int, digest: str):
    """只扫描确实引用该页的已完成交班，返回(内容或None, run_id或None, 是否被引用)。"""
    query = select(runs.c.id, runs.c.input_id, results.c.evidence).select_from(
        runs.join(results, runs.c.id == results.c.run_id)
    ).where(runs.c.status == Status.SUCCEEDED).order_by(runs.c.created_at_ms, runs.c.id)
    referenced = False
    for run_id, input_id, evidence in connection.execute(query):
        if not _references_page(evidence, line_id, pitch, digest):
            continue
        referenced = True
        content = _source_content(connection, input_id, line_id, pitch, digest)
        if content is not None:
            return content, run_id, True
    return None, None, referenced


def repair(connection: Connection, line_id: str, pitch: int, digest: str) -> dict:
    base = {"line_id": line_id, "sample_pitch_mm": pitch, "digest": digest}

    try:
        current = archive.read(connection, line_id, pitch, digest)
    except archive.PageDamaged:
        current = None
    if current is not None:
        return {**base, "status": INTACT, "repaired": False,
                "source_run_id": None, "attempts": 0}

    # 丢失或损坏：该地址必须曾被归档过，否则仍按“从未归档”报查无此页。
    content, source_run_id, referenced = _search(connection, line_id, pitch, digest)
    archived = (
        referenced                                  # 有已完成交班引用它
        or archive.row_present(connection, line_id, pitch, digest)  # 页还在（但内容不一致）
        or archive.was_archived(connection, line_id, pitch, digest, lock=True)  # 台账记过
    )
    if not archived:
        return {**base, "status": NOT_ARCHIVED, "repaired": False,
                "source_run_id": None, "attempts": 0}

    if content is None:
        attempts = repairs.mark_damaged(connection, (line_id, pitch, digest))
        return {**base, "status": DAMAGED, "repaired": False,
                "source_run_id": None, "attempts": attempts}

    archive.restore(connection, line_id, pitch, digest, content)
    if archive.read(connection, line_id, pitch, digest) != content:
        raise archive.PageDamaged("修复后回读页仍校验不过")
    attempts = repairs.mark_restored(connection, (line_id, pitch, digest), source_run_id)
    return {**base, "status": RESTORED, "repaired": True,
            "source_run_id": source_run_id, "attempts": attempts}
