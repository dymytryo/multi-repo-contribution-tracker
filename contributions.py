"""Collect merge request contribution metrics from multiple GitLab repositories.

Runs on a cron schedule. Reads high-water mark from the target table,
fetches new merged MRs, parses diffs, and appends rows incrementally.
"""

import logging
import os
import socket
from datetime import datetime, timezone
from typing import Dict, Optional, Tuple

import pandas as pd

from clients.gitlab_client import GitLabClient
from clients.trino_client import TrinoClient

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

# Target table
TARGET_CATALOG = "analytics"
TARGET_SCHEMA = "metadata"
TARGET_TABLE = "contributions"
FULL_TABLE = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Repositories to track. Add entries to monitor more repos.
REPOS = [
    {
        "project_id": 2690,
        "repo_name": "backend-models",
        "path_prefix": "models/",
    },
    {
        "project_id": "platform/plugins",
        "repo_name": "plugins",
        "path_prefix": "plugins/",
    },
]

# Fallback start date when table is empty (first run)
INITIAL_SINCE = "2024-01-01T00:00:00+00:00"

DDL = f"""CREATE TABLE IF NOT EXISTS {FULL_TABLE} (
    repo_name VARCHAR,
    mr_iid VARCHAR,
    mr_title VARCHAR,
    mr_web_url VARCHAR,
    author_username VARCHAR,
    author_name VARCHAR,
    merged_at VARCHAR,
    directory VARCHAR,
    subdirectory VARCHAR,
    files_changed VARCHAR,
    lines_added VARCHAR,
    lines_deleted VARCHAR,
    net_lines VARCHAR,
    collected_at VARCHAR
)"""


def parse_diff_stats(diff_text: str) -> Tuple[int, int]:
    """Count added/deleted lines from a unified diff string."""
    added = 0
    deleted = 0
    if not diff_text:
        return added, deleted
    for line in diff_text.split("\n"):
        if line.startswith("+") and not line.startswith("+++"):
            added += 1
        elif line.startswith("-") and not line.startswith("---"):
            deleted += 1
    return added, deleted


def extract_directory_parts(path: str, prefix: str) -> Tuple[Optional[str], Optional[str]]:
    """Extract top-level directory and subdirectory from a path under the prefix."""
    parts = path.removeprefix(prefix).split("/")
    directory = parts[0] if parts else None
    subdirectory = parts[1] if len(parts) > 1 else None
    return directory, subdirectory


def collect_contributions(gl: GitLabClient, since: Optional[str] = None) -> pd.DataFrame:
    """Fetch merged MRs touching tracked paths across all configured repos."""
    if not since:
        since = INITIAL_SINCE

    all_rows = []
    for repo in REPOS:
        project_id = repo["project_id"]
        repo_name = repo["repo_name"]
        prefix = repo["path_prefix"]

        logger.info(f"[{repo_name}] Fetching merged MRs since {since}")
        project = (
            gl.get_project_by_id(project_id)
            if isinstance(project_id, int)
            else gl.get_project_by_namespace(project_id)
        )
        mrs = project.mergerequests.list(
            state="merged",
            updated_after=since,
            get_all=True,
        )
        logger.info(f"[{repo_name}] Found {len(mrs)} merged MRs")

        for mr in mrs:
            try:
                changes = mr.changes()
            except Exception as e:
                logger.warning(f"[{repo_name}] Could not fetch changes for MR !{mr.iid}: {e}")
                continue

            file_changes = changes.get("changes", [])

            dir_stats: Dict[Tuple[Optional[str], Optional[str]], dict] = {}
            for change in file_changes:
                path = change.get("new_path") or change.get("old_path") or ""
                if prefix and not path.startswith(prefix):
                    continue
                directory, subdirectory = extract_directory_parts(path, prefix)
                if not directory:
                    continue
                key = (directory, subdirectory)
                if key not in dir_stats:
                    dir_stats[key] = {"files": 0, "added": 0, "deleted": 0}
                dir_stats[key]["files"] += 1
                added, deleted = parse_diff_stats(change.get("diff", ""))
                dir_stats[key]["added"] += added
                dir_stats[key]["deleted"] += deleted

            if not dir_stats:
                continue

            for (directory, subdirectory), stats in dir_stats.items():
                all_rows.append({
                    "repo_name": repo_name,
                    "mr_iid": mr.iid,
                    "mr_title": mr.title,
                    "mr_web_url": mr.web_url,
                    "author_username": mr.author.get("username", ""),
                    "author_name": mr.author.get("name", ""),
                    "merged_at": mr.merged_at,
                    "directory": directory,
                    "subdirectory": subdirectory,
                    "files_changed": stats["files"],
                    "lines_added": stats["added"],
                    "lines_deleted": stats["deleted"],
                    "net_lines": stats["added"] - stats["deleted"],
                })

    df = pd.DataFrame(all_rows)
    if not df.empty:
        df["collected_at"] = datetime.now(timezone.utc).isoformat()
    mr_count = len(set((r["repo_name"], r["mr_iid"]) for r in all_rows)) if all_rows else 0
    logger.info(f"Collected {len(df)} rows from {mr_count} MRs across {len(REPOS)} repos")
    return df


def get_trino_connection() -> TrinoClient:
    """Create a Trino client with network verification."""
    host = os.environ.get("TRINO_HOST", "trino.example.com")
    client = TrinoClient(env="prod")
    client.host = host
    logger.info(f"Connecting to Trino at {client.host}:{client.port}")

    try:
        sock = socket.create_connection((client.host, client.port), timeout=10)
        sock.close()
        logger.info(f"TCP connection to {client.host}:{client.port} succeeded")
    except Exception as e:
        logger.error(f"TCP connection to {client.host}:{client.port} FAILED: {e}")
        raise

    client.connect()
    return client


def get_high_water_mark(client: TrinoClient) -> Optional[str]:
    """Get the max merged_at from the existing table."""
    try:
        rows = client.execute(f"SELECT MAX(merged_at) FROM {FULL_TABLE}")
        val = rows[0][0] if rows and rows[0][0] else None
        logger.info(f"High-water mark: {val}")
        return val
    except Exception as e:
        logger.info(f"Could not read high-water mark (table may not exist): {e}")
        return None


def get_existing_mr_iids(client: TrinoClient, repo_name: str) -> set:
    """Get mr_iids already in the table for a specific repo."""
    try:
        rows = client.execute(
            f"SELECT DISTINCT mr_iid FROM {FULL_TABLE} WHERE repo_name = '{repo_name}'"
        )
        return set(str(r[0]) for r in rows)
    except Exception:
        return set()


def write_to_trino(df: pd.DataFrame, client: TrinoClient) -> None:
    """Append new contribution rows to the Trino table."""
    if df.empty:
        logger.info("No new data to write.")
        return

    logger.info("Ensuring table exists...")
    client.execute(DDL)
    logger.info(f"Inserting {len(df)} rows...")
    client.write_dataframe(
        df=df,
        table_name=TARGET_TABLE,
        target_schema=TARGET_SCHEMA,
        catalog=TARGET_CATALOG,
        chunksize=500,
    )
    logger.info(f"Done. Appended {len(df)} rows to {FULL_TABLE}")


def main():
    client = get_trino_connection()
    try:
        since = get_high_water_mark(client)

        gl = GitLabClient()
        df = collect_contributions(gl, since=since)

        # Deduplicate per repo
        if not df.empty:
            before = len(df)
            keep = []
            for repo_name in df["repo_name"].unique():
                existing = get_existing_mr_iids(client, repo_name)
                repo_df = df[df["repo_name"] == repo_name]
                new_rows = repo_df[~repo_df["mr_iid"].astype(str).isin(existing)]
                keep.append(new_rows)
            df = pd.concat(keep, ignore_index=True) if keep else pd.DataFrame()
            skipped = before - len(df)
            if skipped:
                logger.info(f"Skipped {skipped} rows (MRs already in table)")

        write_to_trino(df, client)
    finally:
        client.close()


if __name__ == "__main__":
    main()
