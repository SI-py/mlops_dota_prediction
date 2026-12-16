"""Idempotent local metadata DB setup; each tool owns separate credentials."""

from psycopg import sql

from .config import Settings
from .storage import Storage


def main():
    storage = Storage(Settings.from_env().database_url)
    with storage.connect(autocommit=True) as c:
        for name, password in [("airflow", "airflow_local"), ("mlflow", "mlflow_local")]:
            if not c.execute("SELECT 1 FROM pg_roles WHERE rolname=%s", (name,)).fetchone():
                c.execute(
                    sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                        sql.Identifier(name), sql.Literal(password)
                    )
                )
            if not c.execute("SELECT 1 FROM pg_database WHERE datname=%s", (name,)).fetchone():
                c.execute(
                    sql.SQL("CREATE DATABASE {} OWNER {}").format(
                        sql.Identifier(name), sql.Identifier(name)
                    )
                )


if __name__ == "__main__":
    main()
