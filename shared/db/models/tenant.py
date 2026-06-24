"""Tenant — organisation record (read-only in worker context)."""

from __future__ import annotations

import uuid
from datetime import datetime

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from shared.db.base import Base, TimestampMixin, UUIDPrimaryKeyMixin


class Tenant(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "tenants"

    name: Mapped[str] = mapped_column(sa.Text, nullable=False)
    plan: Mapped[str] = mapped_column(sa.Text, nullable=False, server_default="starter")
    is_active: Mapped[bool] = mapped_column(sa.Boolean, nullable=False, server_default="true")
