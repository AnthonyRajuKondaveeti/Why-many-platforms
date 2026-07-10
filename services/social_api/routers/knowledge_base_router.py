"""Knowledge base router — document upload, listing, and deletion.

Routes
──────
POST   /social/knowledge-base/upload          Upload and index a document
GET    /social/knowledge-base/documents        List org's indexed documents
DELETE /social/knowledge-base/documents/{id}  Delete document and its chunks

Upload lifecycle
────────────────
1. Accept multipart file upload.
2. Insert kb_documents row with status='processing'.
3. Return 201 immediately — indexing runs as a FastAPI BackgroundTask.
4. Background: extract text → chunk → embed → store chunks → mark indexed.
5. Publish TOPIC_KB_DOC_STATUS at each status transition so the WebSocket
   server can push doc_status_update to the tenant's browser room.

Text extraction
───────────────
TXT / MD / CSV / JSON   Read bytes directly.
PDF                     PyMuPDF (fitz) — import attempted at runtime; falls back
                        to error status if not installed.
DOCX                    python-docx — same runtime import pattern.

Chunking
────────
Word-based sliding window: 200-word chunks with 20-word overlap. This keeps
chunks small enough for the IVFFlat index and large enough to carry context.

RLS
───
Every DB operation runs inside a session where SET LOCAL app.current_org_id
has already been executed by the get_authed_session dependency.  Chunk inserts
use raw SQL (not ORM) to bulk-insert without N+1 round-trips.
"""

from __future__ import annotations

import json
import logging
import uuid
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request, UploadFile
from pydantic import BaseModel, ConfigDict

from shared.auth.middleware import JWTClaims, get_authed_session
from shared.auth.rbac import Permission, require_permission
from shared.core.eventbus.schemas import TOPIC_KB_DOC_STATUS, PycoreEvent
from shared.db.rls import set_rls_context
from shared.db.session import get_async_session
from shared.rag.embeddings import embed_text
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)

router = APIRouter(tags=["knowledge-base"])

_CHUNK_WORDS = 200
_CHUNK_OVERLAP = 20
_MAX_FILE_BYTES = 10 * 1024 * 1024  # 10 MB

_ALLOWED_TYPES = {
    "txt": "text/plain",
    "md": "text/markdown",
    "csv": "text/csv",
    "json": "application/json",
    "pdf": "application/pdf",
    "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
}


# ── Pydantic schemas ───────────────────────────────────────────────────────────

class DocumentOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    name: str
    type: str
    size: int
    status: str
    chunkCount: int
    uploadedAt: str
    indexedAt: str | None = None

    @classmethod
    def from_row(cls, row: Any) -> "DocumentOut":
        return cls(
            id=row.id,
            name=row.name,
            type=row.file_type,
            size=row.size,
            status=row.status,
            chunkCount=row.chunk_count,
            uploadedAt=row.created_at.isoformat(),
            indexedAt=row.indexed_at.isoformat() if row.indexed_at else None,
        )


class UploadResponse(BaseModel):
    success: bool
    document: DocumentOut


class ListResponse(BaseModel):
    documents: list[DocumentOut]


# ── Text extraction ────────────────────────────────────────────────────────────

def _extract_text(content: bytes, ext: str) -> str:
    """Extract plain text from file bytes. Raises ValueError on failure."""
    if ext in ("txt", "md", "csv", "json"):
        return content.decode("utf-8", errors="replace")

    if ext == "pdf":
        try:
            import fitz  # PyMuPDF  # noqa: PLC0415
        except ImportError:
            raise ValueError("PDF extraction requires PyMuPDF (pip install pymupdf)")
        doc = fitz.open(stream=content, filetype="pdf")
        return "\n".join(page.get_text() for page in doc)

    if ext == "docx":
        import io  # noqa: PLC0415
        try:
            import docx  # python-docx  # noqa: PLC0415
        except ImportError:
            raise ValueError("DOCX extraction requires python-docx (pip install python-docx)")
        doc = docx.Document(io.BytesIO(content))
        return "\n".join(p.text for p in doc.paragraphs)

    raise ValueError(f"Unsupported file type: {ext}")


def _chunk_text(text_body: str) -> list[str]:
    """Split text into overlapping word-based chunks."""
    words = text_body.split()
    if not words:
        return []
    chunks: list[str] = []
    start = 0
    while start < len(words):
        end = min(start + _CHUNK_WORDS, len(words))
        chunks.append(" ".join(words[start:end]))
        if end == len(words):
            break
        start += _CHUNK_WORDS - _CHUNK_OVERLAP
    return chunks


# ── Background indexing task ──────────────────────────────────────────────────

async def _index_document(
    org_id: str,
    doc_id: str,
    file_content: bytes,
    file_ext: str,
    event_bus: Any,
) -> None:
    """Run in background: extract → chunk → embed → store → publish status."""

    async def _publish(status: str, chunk_count: int = 0, error_msg: str | None = None) -> None:
        try:
            await event_bus.publish(
                TOPIC_KB_DOC_STATUS,
                PycoreEvent(
                    event_type=TOPIC_KB_DOC_STATUS,
                    org_id=org_id,
                    payload={
                        "id": doc_id,
                        "status": status,
                        "chunkCount": chunk_count,
                        "error": error_msg,
                    },
                ),
                partition_key=org_id,
            )
        except Exception as exc:
            logger.error(
                "kb: status publish failed doc_id=%s status=%s error=%s",
                doc_id, status, type(exc).__name__,
            )

    async def _set_status(status: str, chunk_count: int = 0, error_msg: str | None = None) -> None:
        try:
            async with get_async_session() as session:
                await set_rls_context(session, org_id)
                if status == "indexed":
                    await session.execute(
                        text("""
                            UPDATE kb_documents
                            SET status = :status,
                                chunk_count = :cc,
                                indexed_at = NOW(),
                                updated_at = NOW()
                            WHERE id = CAST(:id AS UUID)
                              AND org_id = CAST(:org_id AS UUID)
                        """),
                        {"status": status, "cc": chunk_count, "id": doc_id, "org_id": org_id},
                    )
                else:
                    await session.execute(
                        text("""
                            UPDATE kb_documents
                            SET status = :status,
                                error_msg = :err,
                                updated_at = NOW()
                            WHERE id = CAST(:id AS UUID)
                              AND org_id = CAST(:org_id AS UUID)
                        """),
                        {"status": status, "err": error_msg, "id": doc_id, "org_id": org_id},
                    )
        except Exception as exc:
            logger.error(
                "kb: status DB update failed doc_id=%s status=%s error=%s",
                doc_id, status, type(exc).__name__,
            )

    # ── 1. Text extraction ────────────────────────────────────────────────────
    try:
        raw_text = _extract_text(file_content, file_ext)
    except ValueError as exc:
        logger.warning("kb: extraction failed doc_id=%s error=%s", doc_id, exc)
        await _set_status("error", error_msg=str(exc))
        await _publish("error", error_msg=str(exc))
        return

    # ── 2. Chunking ───────────────────────────────────────────────────────────
    chunks = _chunk_text(raw_text)
    if not chunks:
        msg = "Document appears to be empty or contains no extractable text."
        await _set_status("error", error_msg=msg)
        await _publish("error", error_msg=msg)
        return

    logger.info("kb: extracted doc_id=%s words=%d chunks=%d", doc_id, len(raw_text.split()), len(chunks))

    # ── 3. Embed + store chunks ───────────────────────────────────────────────
    stored = 0
    try:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            for i, chunk_text in enumerate(chunks):
                vector = await embed_text(chunk_text)
                vec_json = json.dumps(vector)
                await session.execute(
                    text("""
                        INSERT INTO kb_document_chunks
                            (id, org_id, document_id, chunk_index, content, embedding)
                        VALUES (
                            gen_random_uuid(),
                            CAST(:org_id AS UUID),
                            CAST(:doc_id AS UUID),
                            :idx,
                            :content,
                            CAST(:embedding AS vector)
                        )
                        ON CONFLICT (document_id, chunk_index) DO UPDATE
                            SET content   = EXCLUDED.content,
                                embedding = EXCLUDED.embedding
                    """),
                    {
                        "org_id": org_id,
                        "doc_id": doc_id,
                        "idx": i,
                        "content": chunk_text,
                        "embedding": vec_json,
                    },
                )
                stored += 1
    except Exception as exc:
        logger.error("kb: chunk store failed doc_id=%s error=%s", doc_id, type(exc).__name__)
        await _set_status("error", error_msg=f"Indexing failed: {type(exc).__name__}")
        await _publish("error", error_msg=f"Indexing failed: {type(exc).__name__}")
        return

    # ── 4. Mark indexed ───────────────────────────────────────────────────────
    await _set_status("indexed", chunk_count=stored)
    await _publish("indexed", chunk_count=stored)
    logger.info("kb: indexed doc_id=%s chunks=%d org_id=%s", doc_id, stored, org_id)


# ── Routes ─────────────────────────────────────────────────────────────────────

@router.post(
    "/social/knowledge-base/upload",
    response_model=UploadResponse,
    status_code=201,
)
async def upload_document(
    file: UploadFile,
    background_tasks: BackgroundTasks,
    request: Request,
    claims: JWTClaims = Depends(require_permission(Permission.MANAGE_KNOWLEDGE_BASE)),
    session: AsyncSession = Depends(get_authed_session),
) -> UploadResponse:
    """Upload a document and trigger background indexing."""
    if not file.filename:
        raise HTTPException(status_code=400, detail="Filename required")

    ext = (file.filename.rsplit(".", 1)[-1] if "." in file.filename else "").lower()
    if ext not in _ALLOWED_TYPES:
        raise HTTPException(
            status_code=415,
            detail=f"File type '{ext}' not supported. Allowed: {', '.join(_ALLOWED_TYPES)}",
        )

    content = await file.read()
    if len(content) > _MAX_FILE_BYTES:
        raise HTTPException(status_code=413, detail="File exceeds 10 MB limit")

    org_id = str(claims.org_id)
    doc_id = str(uuid.uuid4())

    # Insert document row — status starts as 'processing'
    await session.execute(
        text("""
            INSERT INTO kb_documents
                (id, org_id, name, file_type, size, status)
            VALUES (
                CAST(:id AS UUID),
                CAST(:org_id AS UUID),
                :name,
                :file_type,
                :size,
                'processing'
            )
        """),
        {
            "id": doc_id,
            "org_id": org_id,
            "name": file.filename,
            "file_type": ext,
            "size": len(content),
        },
    )

    # Fetch the row back to build the response
    row = (await session.execute(
        text("SELECT * FROM kb_documents WHERE id = CAST(:id AS UUID)"),
        {"id": doc_id},
    )).fetchone()

    background_tasks.add_task(
        _index_document,
        org_id=org_id,
        doc_id=doc_id,
        file_content=content,
        file_ext=ext,
        event_bus=request.app.state.event_bus,
    )

    doc_out = DocumentOut(
        id=uuid.UUID(doc_id),
        name=file.filename,
        type=ext,
        size=len(content),
        status="processing",
        chunkCount=0,
        uploadedAt=row.created_at.isoformat() if row else datetime.now(UTC).isoformat(),
    )
    return UploadResponse(success=True, document=doc_out)


@router.get("/social/knowledge-base/documents", response_model=ListResponse)
async def list_documents(
    claims: JWTClaims = Depends(require_permission(Permission.MANAGE_KNOWLEDGE_BASE)),
    session: AsyncSession = Depends(get_authed_session),
) -> ListResponse:
    """List all knowledge base documents for the org."""
    rows = (await session.execute(
        text("""
            SELECT id, name, file_type, size, status, chunk_count, created_at, indexed_at
            FROM kb_documents
            ORDER BY created_at DESC
        """)
    )).fetchall()

    docs = [
        DocumentOut(
            id=r.id,
            name=r.name,
            type=r.file_type,
            size=r.size,
            status=r.status,
            chunkCount=r.chunk_count,
            uploadedAt=r.created_at.isoformat(),
            indexedAt=r.indexed_at.isoformat() if r.indexed_at else None,
        )
        for r in rows
    ]
    return ListResponse(documents=docs)


@router.delete("/social/knowledge-base/documents/{doc_id}", status_code=204)
async def delete_document(
    doc_id: uuid.UUID,
    claims: JWTClaims = Depends(require_permission(Permission.MANAGE_KNOWLEDGE_BASE)),
    session: AsyncSession = Depends(get_authed_session),
) -> None:
    """Delete a document and all its chunks (CASCADE handled by DB FK)."""
    result = await session.execute(
        text("""
            DELETE FROM kb_documents
            WHERE id = CAST(:id AS UUID)
              AND org_id = CAST(:org_id AS UUID)
        """),
        {"id": str(doc_id), "org_id": str(claims.org_id)},
    )
    if result.rowcount == 0:
        raise HTTPException(status_code=404, detail="Document not found")
