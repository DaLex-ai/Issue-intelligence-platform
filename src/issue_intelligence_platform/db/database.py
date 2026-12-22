import ssl

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from issue_intelligence_platform.core.config import settings
from issue_intelligence_platform.pipeline.store import Base

engine = create_async_engine(
    settings.database_url,
    pool_pre_ping=True,
    connect_args={"ssl": ssl.create_default_context(cafile=settings.database_tls_ca)}
    if settings.database_tls_ca
    else {},
)


session_factory = async_sessionmaker(engine, expire_on_commit=False)


async def initialize_schema() -> None:
    if not settings.database_initialize_schema:
        return
    async with engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            # Multiple worker replicas and API instances may boot concurrently.
            # Transaction-scoped lock serializes the create_all check + DDL.
            await connection.execute(text("SELECT pg_advisory_xact_lock(820004)"))
        await connection.run_sync(Base.metadata.create_all)
        if connection.dialect.name == "postgresql":
            await connection.execute(
                text(
                    "ALTER TABLE inference_tasks ADD COLUMN IF NOT EXISTS owner varchar(64)"
                )
            )
