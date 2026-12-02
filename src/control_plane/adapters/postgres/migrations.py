"""Lightweight ordered SQL migration runner."""

from __future__ import annotations

import asyncio
from pathlib import Path

from psycopg import AsyncConnection


def _load_sql_migrations(migrations_dir: Path) -> list[tuple[str, str]]:
    return [
        (sql_file.name, sql_file.read_text(encoding="utf-8"))
        for sql_file in sorted(migrations_dir.glob("*.sql"))
    ]


async def apply_migrations(conn: AsyncConnection, migrations_dir: Path) -> list[str]:
    """Apply pending .sql migration files in lexical order within transactions."""
    await conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version TEXT PRIMARY KEY,
            applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        """
    )
    await conn.commit()

    migrations = await asyncio.to_thread(_load_sql_migrations, migrations_dir)
    applied: list[str] = []
    for version, sql in migrations:
        async with conn.transaction():
            row = await (
                await conn.execute(
                    "SELECT version FROM schema_migrations WHERE version = %s",
                    (version,),
                )
            ).fetchone()
            if row is not None:
                continue
            await conn.execute(sql)
            await conn.execute(
                "INSERT INTO schema_migrations (version) VALUES (%s)",
                (version,),
            )
            applied.append(version)
    return applied
