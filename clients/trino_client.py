"""Trino/Starburst client with environment-aware connection management.

Supports multiple environments (dev/uat/prod) with different auth strategies:
- dev: OAuth2 (browser-based, for local development)
- uat: BasicAuth via CI environment variables
- prod: BasicAuth via CI env vars or AWS Secrets Manager fallback
"""

import logging
import os
from typing import Any, Dict, List, Optional

import pandas as pd
from trino.auth import BasicAuthentication, OAuth2Authentication
from trino.dbapi import Connection, connect

logger = logging.getLogger(__name__)


class TrinoClient:
    """Manages a connection to a Trino/Starburst cluster.

    Environment-aware: resolves credentials and hostname based on
    where the code is running (local dev, CI, production Airflow).
    """

    VALID_ENVS = ("dev", "uat", "prod")

    def __init__(self, env: str = "prod", timeout: int = 120) -> None:
        if env not in self.VALID_ENVS:
            raise ValueError(f"env must be one of {self.VALID_ENVS}")

        self.env = env
        self.timeout = timeout
        self.host = os.environ.get("TRINO_HOST", "trino.example.com")
        self.port = int(os.environ.get("TRINO_PORT", "8443"))
        self.connection: Optional[Connection] = None
        self.username: Optional[str] = None

    def connect(self) -> None:
        """Establish connection using environment-appropriate credentials."""
        auth = self._resolve_auth()

        logger.info(f"Connecting to Trino: env={self.env} host={self.host} port={self.port} user={self.username}")
        self.connection = connect(
            host=self.host,
            port=self.port,
            auth=auth,
            http_scheme="https",
            request_timeout=self.timeout,
        )
        logger.info("Trino connection established.")

    def _resolve_auth(self):
        """Pick the right auth strategy based on environment."""
        if self.env == "prod":
            user = os.environ.get("TRINO_PROD_USER") or os.environ.get("TRINO_USER")
            password = os.environ.get("TRINO_PROD_PASSWORD") or os.environ.get("TRINO_PASSWORD")
            if not user or not password:
                # Fallback: resolve from secrets manager
                user, password = self._get_credentials_from_secrets()
            self.username = user
            return BasicAuthentication(user, password)

        elif self.env == "uat":
            user = os.environ.get("TRINO_UAT_USER", "")
            password = os.environ.get("TRINO_UAT_PASSWORD", "")
            if not user or not password:
                raise ValueError("TRINO_UAT_USER and TRINO_UAT_PASSWORD must be set for UAT")
            self.username = user
            return BasicAuthentication(user, password)

        else:  # dev
            self.username = os.getenv("USER", "oauth2")
            return OAuth2Authentication()

    @staticmethod
    def _get_credentials_from_secrets() -> tuple:
        """Resolve credentials from a secrets manager (AWS, Vault, etc).

        Override this method for your secrets backend.
        """
        raise NotImplementedError(
            "No TRINO_USER/TRINO_PASSWORD env vars set and secrets manager not configured. "
            "Set environment variables or implement _get_credentials_from_secrets()."
        )

    # ─────────────────────────────────────────────────────────────
    # Query execution
    # ─────────────────────────────────────────────────────────────

    def execute(self, query: str, params: Optional[tuple] = None) -> List[List[Any]]:
        """Execute a query and return all rows."""
        if not self.connection:
            raise RuntimeError("Not connected. Call connect() first.")
        cursor = self.connection.cursor()
        cursor.execute(query, params)
        rows = cursor.fetchall()
        logger.debug(f"Query returned {len(rows)} rows")
        return rows

    def fetch_dataframe(self, query: str, params: Optional[tuple] = None) -> pd.DataFrame:
        """Execute a query and return results as a DataFrame with column headers."""
        if not self.connection:
            raise RuntimeError("Not connected. Call connect() first.")
        cursor = self.connection.cursor()
        cursor.execute(query, params)
        rows = cursor.fetchall()
        columns = [desc[0] for desc in cursor.description]
        cursor.close()
        return pd.DataFrame(rows, columns=columns)

    # ─────────────────────────────────────────────────────────────
    # DataFrame writing
    # ─────────────────────────────────────────────────────────────

    def write_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        target_schema: str,
        catalog: str,
        chunksize: int = 500,
    ) -> None:
        """Append a DataFrame to a Trino table in batches.

        Values are sanitized (single quotes escaped) and inserted as VARCHAR literals.
        For type-safe inserts, use parameterized queries instead.
        """
        if df.empty:
            return

        columns = ", ".join([f'"{c}"' for c in df.columns])
        full_path = f'"{catalog}"."{target_schema}"."{table_name}"'
        total_rows = len(df)

        for i in range(0, total_rows, chunksize):
            batch = df.iloc[i : i + chunksize]
            values_list = []
            for _, row in batch.iterrows():
                row_values = []
                for v in row:
                    if pd.isnull(v):
                        row_values.append("NULL")
                    else:
                        sanitized = str(v).replace("'", "''")
                        row_values.append(f"'{sanitized}'")
                values_list.append(f"({', '.join(row_values)})")

            insert_sql = f"INSERT INTO {full_path} ({columns}) VALUES {', '.join(values_list)}"
            self.execute(insert_sql)
            logger.info(
                f"Inserted {len(batch)} rows into {full_path} "
                f"(batch {i // chunksize + 1}/{(total_rows + chunksize - 1) // chunksize})"
            )

    # ─────────────────────────────────────────────────────────────
    # Table management
    # ─────────────────────────────────────────────────────────────

    def table_exists(self, catalog: str, schema: str, table: str) -> bool:
        """Check if a table exists via information_schema."""
        sql = (
            f"SELECT 1 FROM \"{catalog}\".information_schema.tables "
            f"WHERE table_schema = '{schema}' AND table_name = '{table}'"
        )
        rows = self.execute(sql)
        return len(rows) > 0

    def get_row_count(self, full_table_path: str) -> int:
        """Get row count for a table."""
        rows = self.execute(f"SELECT COUNT(*) FROM {full_table_path}")
        return rows[0][0] if rows else 0

    # ─────────────────────────────────────────────────────────────
    # Context manager
    # ─────────────────────────────────────────────────────────────

    def close(self) -> None:
        """Close the connection."""
        if self.connection:
            self.connection.close()
            self.connection = None
            logger.info("Trino connection closed.")

    def __enter__(self) -> "TrinoClient":
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
