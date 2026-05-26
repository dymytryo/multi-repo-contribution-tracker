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

from common.clients import GitLabClient, StarburstClient
from common.utils import setup_logger

logger = setup_logger()

PROJECT_ID = GitLabClient.ProjectIds.EDWH_DBT
TARGET_CATALOG = "bdc_redshift"
TARGET_SCHEMA = "elementary"
TARGET_TABLE = "data_products_contributions"
FULL_TABLE = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
DATA_PRODUCTS_PREFIX = "data_products/domains/"

# Repos to track contributions for
REPOS = [
    {
        "project_id": GitLabClient.ProjectIds.EDWH_DBT,
        "repo_name": "edwh-dbt",
        "path_prefix": "data_products/domains/",
    },
    {
        "project_id": "dev-tools/claude-cowork-plugins",
        "repo_name": "claude-cowork-plugins",
        "path_prefix": "plugins/",
    },
]

DDL = f"""CREATE OR REPLACE TABLE {FULL_TABLE} (
    repo_name VARCHAR,
    mr_iid VARCHAR,
    mr_title VARCHAR,
    mr_web_url VARCHAR,
    author_username VARCHAR,
    author_name VARCHAR,
    merged_at VARCHAR,
    domain VARCHAR,
    data_product VARCHAR,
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


def extract_domain_product(path: str, prefix: str) -> Tuple[Optional[str], Optional[str]]:
    """Extract domain and data_product from a file path under the given prefix."""
    # prefix/<domain>/<product>/...
    parts = path.removeprefix(prefix).split("/")
    domain = parts[0] if parts else None
    product = parts[1] if len(parts) > 1 else None
    return domain, product


def collect_contributions(gl: GitLabClient, since_by_repo: Dict[str, Optional[str]]) -> pd.DataFrame:
    """Fetch merged MRs touching tracked paths across all repos."""
    default_since = datetime(2026, 4, 1, tzinfo=timezone.utc).isoformat()

    all_rows = []
    for repo in REPOS:
        project_id = repo["project_id"]
        repo_name = repo["repo_name"]
        prefix = repo["path_prefix"]
        since = since_by_repo.get(repo_name) or default_since

        logger.info(f"[{repo_name}] Fetching merged MRs since {since}")
        project = gl.get_project_by_id(project_id) if isinstance(project_id, int) else gl.get_project_by_namespace(project_id)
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

            domain_stats: Dict[Tuple[Optional[str], Optional[str]], dict] = {}
            for change in file_changes:
                path = change.get("new_path") or change.get("old_path") or ""
                if not path.startswith(prefix):
                    continue
                domain, product = extract_domain_product(path, prefix)
                if not domain:
                    continue
                key = (domain, product)
                if key not in domain_stats:
                    domain_stats[key] = {"files": 0, "added": 0, "deleted": 0}
                domain_stats[key]["files"] += 1
                added, deleted = parse_diff_stats(change.get("diff", ""))
                domain_stats[key]["added"] += added
                domain_stats[key]["deleted"] += deleted

            if not domain_stats:
                continue

            for (domain, product), stats in domain_stats.items():
                all_rows.append({
                    "repo_name": repo_name,
                    "mr_iid": mr.iid,
                    "mr_title": mr.title,
                    "mr_web_url": mr.web_url,
                    "author_username": mr.author.get("username", ""),
                    "author_name": mr.author.get("name", ""),
                    "merged_at": mr.merged_at,
                    "domain": domain,
                    "data_product": product,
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


def get_starburst_connection() -> StarburstClient:
    """Create a StarburstClient pointed at the external host."""
    os.environ["STARBURST_HOST"] = "starburst.lakeprod.billdot.io"
    sb = StarburstClient(env="prod")
    sb.host = "starburst.lakeprod.billdot.io"
    logger.info(f"Connecting to Starburst at {sb.host}:{sb.port}")

    try:
        sock = socket.create_connection((sb.host, sb.port), timeout=10)
        sock.close()
        logger.info(f"TCP connection to {sb.host}:{sb.port} succeeded")
    except Exception as e:
        logger.error(f"TCP connection to {sb.host}:{sb.port} FAILED: {e}")
        raise

    sb._connect()
    return sb


def get_high_water_mark(sb: StarburstClient, repo_name: str) -> Optional[str]:
    """Get the max merged_at for a specific repo. Returns None if no rows exist."""
    try:
        rows = sb.execute(
            f"SELECT MAX(merged_at) FROM {FULL_TABLE} WHERE repo_name = '{repo_name}'"
        )
        val = rows[0][0] if rows and rows[0][0] else None
        logger.info(f"[{repo_name}] High-water mark: {val}")
        return val
    except Exception as e:
        logger.info(f"Could not read high-water mark (table may not exist): {e}")
        return None


def get_existing_mr_iids(sb: StarburstClient, repo_name: str) -> set:
    """Get set of mr_iids already in the table for a specific repo."""
    try:
        rows = sb.execute(
            f"SELECT DISTINCT mr_iid FROM {FULL_TABLE} WHERE repo_name = '{repo_name}'"
        )
        return set(str(r[0]) for r in rows)
    except Exception:
        return set()


def is_table_healthy(sb: StarburstClient) -> bool:
    """Check if all repos have data. If any repo is missing, table needs rebuild."""
    try:
        rows = sb.execute(
            f"SELECT repo_name, COUNT(*) FROM {FULL_TABLE} GROUP BY 1"
        )
        if not rows:
            return False
        loaded_repos = set(r[0] for r in rows)
        expected_repos = set(r["repo_name"] for r in REPOS)
        if not expected_repos.issubset(loaded_repos):
            missing = expected_repos - loaded_repos
            logger.info(f"Missing repos in table: {missing} - triggering rebuild")
            return False
        return True
    except Exception:
        return False


def write_to_starburst(df: pd.DataFrame, sb: StarburstClient) -> None:
    """Append contributions to Starburst table."""
    if df.empty:
        logger.info("No new data to write.")
        return

    logger.info(f"Inserting {len(df)} rows...")
    sb.write_dataframe(
        df=df,
        table_name=TARGET_TABLE,
        target_schema=TARGET_SCHEMA,
        catalog=TARGET_CATALOG,
        mode="append",
        chunksize=500,
    )
    logger.info(f"Done. Appended {len(df)} rows to {FULL_TABLE}")


def main():
    sb = get_starburst_connection()
    try:
        # Self-healing: if any repo is missing data, wipe and rebuild
        if not is_table_healthy(sb):
            logger.info("Table unhealthy or missing repos - rebuilding from scratch")
            sb.execute(f"DROP TABLE IF EXISTS {FULL_TABLE}")
            sb.execute(DDL.replace("CREATE OR REPLACE TABLE", "CREATE TABLE IF NOT EXISTS"))
            since_by_repo = {repo["repo_name"]: None for repo in REPOS}
        else:
            since_by_repo = {}
            for repo in REPOS:
                since_by_repo[repo["repo_name"]] = get_high_water_mark(sb, repo["repo_name"])

        # Collect from GitLab
        gl = GitLabClient(local_repository_path=".")
        df = collect_contributions(gl, since_by_repo=since_by_repo)

        # Deduplicate per repo against what's already in the table, write per repo
        if not df.empty:
            for repo_name in df["repo_name"].unique():
                existing = get_existing_mr_iids(sb, repo_name)
                repo_df = df[df["repo_name"] == repo_name]
                new_rows = repo_df[~repo_df["mr_iid"].astype(str).isin(existing)]
                if not new_rows.empty:
                    logger.info(f"[{repo_name}] Writing {len(new_rows)} new rows")
                    write_to_starburst(new_rows, sb)
                else:
                    logger.info(f"[{repo_name}] No new rows")
        else:
            logger.info("No contributions found")
    finally:
        sb.close()


if __name__ == "__main__":
    main()
