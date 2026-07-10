"""SQLAlchemy models for the knowledge base feature.

KnowledgeBaseDocument — one row per uploaded file.
KnowledgeBaseChunk    — one text chunk derived from a document, with embedding.
"""

from __future__ import annotations

import uuid
from datetime import datetime

import sqlalchemy as sa
from sqlalchemy import Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from shared.db.base import Base, UUIDPrimaryKeyMixin


class KnowledgeBaseDocument(Base, UUIDPrimaryKeyMixin):
    __tablename__ = "kb_documents"

    org_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(Text, nullable=False)
    file_type: Mapped[str] = mapped_column(Text, nullable=False)
    size: Mapped[int] = mapped_column(sa.BigInteger, nullable=False, default=0)
    status: Mapped[str] = mapped_column(Text, nullable=False, default="processing")
    chunk_count: Mapped[int] = mapped_column(sa.Integer, nullable=False, default=0)
    error_msg: Mapped[str | None] = mapped_column(Text, nullable=True)
    indexed_at: Mapped[datetime | None] = mapped_column(
        sa.DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True),
        server_default=sa.func.now(),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True),
        server_default=sa.func.now(),
        onupdate=sa.func.now(),
        nullable=False,
    )

    chunks: Mapped[list[KnowledgeBaseChunk]] = relationship(
        back_populates="document", cascade="all, delete-orphan"
    )


class KnowledgeBaseChunk(Base, UUIDPrimaryKeyMixin):
    __tablename__ = "kb_document_chunks"

    org_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), nullable=False, index=True
    )
    document_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        sa.ForeignKey("kb_documents.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    chunk_index: Mapped[int] = mapped_column(sa.Integer, nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True),
        server_default=sa.func.now(),
        nullable=False,
    )

    document: Mapped[KnowledgeBaseDocument] = relationship(back_populates="chunks")

    __table_args__ = (
        sa.UniqueConstraint("document_id", "chunk_index", name="uq_kb_chunks_doc_idx"),
    )
