from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Response

from src.database import engine
from src.domain import archive, repair
from src.security.access import Actor, actor, can_write


router = APIRouter(prefix="/api/cold-pages", tags=["cold archives"])

LineId = Annotated[str, Path(pattern=r"^[A-Z0-9][A-Z0-9_-]{0,15}$")]
Pitch = Annotated[int, Path(ge=5, le=100)]
Digest = Annotated[str, Path(pattern=r"^[0-9a-f]{64}$")]


@router.get("/{line_id}/{pitch}/{digest}", dependencies=[Depends(actor)])
def download_page(line_id: LineId, pitch: Pitch, digest: Digest):
    try:
        with engine.connect() as connection:
            data = archive.read(connection, line_id, pitch, digest)
    except archive.PageDamaged as error:
        raise HTTPException(500, "Archive page failed checksum verification") from error
    if data is None:
        raise HTTPException(404, "Encoded sweep page not found")
    return Response(data, media_type="application/octet-stream", headers={
        "ETag": f'"{digest}"',
        "Content-Disposition": f'attachment; filename="{line_id}-{pitch}.ice1"',
    })


@router.post("/{line_id}/{pitch}/{digest}/repair")
def repair_page(line_id: LineId, pitch: Pitch, digest: Digest,
                _current: Actor = Depends(can_write)):
    try:
        with engine.begin() as connection:
            outcome = repair.repair(connection, line_id, pitch, digest)
    except archive.PageDamaged as error:
        raise HTTPException(500, "Archive readback failed after repair") from error
    if outcome["status"] == repair.NOT_ARCHIVED:
        raise HTTPException(404, "Encoded sweep page not found")
    if outcome["status"] == repair.DAMAGED:
        raise HTTPException(409, {
            "detail": "No completed handoff references this page; archive remains damaged",
            "repair": outcome,
        })
    return outcome
