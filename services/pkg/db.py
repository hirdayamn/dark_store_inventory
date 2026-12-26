"""Postgres connection helper shared by services."""

import os
from typing import Optional

from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker, DeclarativeBase


class Base(DeclarativeBase):
    pass


_engine = None
_session_factory = None


def database_url(service_name: str) -> str:
    return os.getenv(
        f"{service_name.upper().replace('-', '_')}_DATABASE_URL",
        "postgresql+asyncpg://blinkut:blinkut@postgres:5432/blinkut",
    )


def get_engine(service_name: str):
    global _engine
    if _engine is None:
        _engine = create_async_engine(database_url(service_name), pool_pre_ping=True)
    return _engine


def get_session_factory(service_name: str):
    global _session_factory
    if _session_factory is None:
        _session_factory = sessionmaker(
            get_engine(service_name), class_=AsyncSession, expire_on_commit=False
        )
    return _session_factory


async def get_session(service_name: str) -> AsyncSession:
    factory = get_session_factory(service_name)
    async with factory() as session:
        yield session
