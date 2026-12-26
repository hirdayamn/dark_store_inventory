"""Database session setup for the payment mock service."""

import os
from typing import AsyncGenerator

from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker, DeclarativeBase

from services.pkg.db import Base


DATABASE_URL = os.getenv(
    "PAYMENT_DATABASE_URL",
    "postgresql+asyncpg://blinkut:blinkut@postgres:5432/blinkut",
)

engine = create_async_engine(DATABASE_URL, pool_pre_ping=True)

SessionLocal = sessionmaker(
    engine, class_=AsyncSession, expire_on_commit=False
)


async def get_session() -> AsyncGenerator[AsyncSession, None]:
    async with SessionLocal() as session:
        yield session
