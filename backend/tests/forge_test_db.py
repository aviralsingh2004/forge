"""Guard every SQLAlchemy test checkout and migrate on the validated connection."""

import asyncio
from contextlib import contextmanager
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import event
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import create_async_engine

from forge_test_safety import validate_postgres_connection


class _ConnectionAdapter:
    def __init__(self, dbapi_connection):
        self.connection = dbapi_connection
        self.info = dbapi_connection.driver_connection.info

    @contextmanager
    def cursor(self):
        cursor = self.connection.cursor()
        try:
            yield cursor
        finally:
            cursor.close()


def validate_sqlalchemy_connection(connection):
    validate_postgres_connection(_ConnectionAdapter(connection.connection.dbapi_connection))


def validate_checkout(dbapi_connection, _record, _proxy):
    validate_postgres_connection(_ConnectionAdapter(dbapi_connection))


def install_checkout_guard():
    if not event.contains(Engine, "checkout", validate_checkout):
        event.listen(Engine, "checkout", validate_checkout)


def migrate_on_connection(connection, direction):
    if direction not in ("upgrade", "downgrade"):
        raise ValueError("Unknown migration direction")
    validate_sqlalchemy_connection(connection)
    root = Path(__file__).resolve().parents[2]
    config = Config(str(root / "alembic.ini"))
    config.attributes["connection"] = connection
    if direction == "upgrade":
        command.upgrade(config, "head")
    else:
        command.downgrade(config, "base")


async def _run_migration(url, direction):
    engine = create_async_engine(url)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(migrate_on_connection, direction)
    finally:
        await engine.dispose()


def run_migration(url, direction):
    asyncio.run(_run_migration(url, direction))


async def validate_session(session):
    connection = await session.connection()
    await connection.run_sync(validate_sqlalchemy_connection)
