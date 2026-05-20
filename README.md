# Multi-Repo Contribution Tracker

A data pipeline that collects merge request contribution metrics from N GitLab repositories, computes per-author line-level statistics, and writes them incrementally to a Trino analytics table.

## Problem Statement

Engineering organizations need visibility into contribution patterns across multiple repositories:
- Who is contributing the most MRs to which repos
- Lines added/deleted/net per merge request per contributor
- Which areas of the codebase are most active
- Contribution velocity trends over time

Manual tracking doesn't scale. GitLab's built-in analytics are per-project and don't aggregate across repos or filter to specific paths.

## Solution

A Python pipeline that:
1. Connects to the GitLab API to fetch merged MRs from a configurable list of repositories
2. Filters to files under tracked path prefixes (configurable per repo)
3. Parses unified diffs to compute per-author, per-directory line statistics
4. Writes results incrementally to a Trino table (append-only with deduplication)
5. Dual trigger: CD step for the primary repo + cron schedule (every 6h) for all repos

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         Trigger Strategy                                  │
│                                                                          │
│  ┌─────────────────────────────┐    ┌────────────────────────────────┐  │
│  │  CD Step (on merge to main) │    │  Cron Schedule (0 */6 * * *)   │  │
│  │  Primary repo only           │    │  ALL repos (backfill + catch-up)│  │
│  │  Immediate feedback          │    │  Self-healing (fills gaps)      │  │
│  └──────────────┬──────────────┘    └───────────────┬────────────────┘  │
│                 │                                    │                    │
│                 └────────────────┬───────────────────┘                   │
│                                  ▼                                        │
└─────────────────────────────────────────────────────────────────────────┘
                                   │
                                   ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                        contributions.py                                   │
│                                                                          │
│  ┌──────────────┐     ┌──────────────────────────────────────────────┐  │
│  │ Trino Client │────▶│ 1. Read high-water mark: MAX(merged_at)      │  │
│  └──────────────┘     │ 2. Query existing mr_iids per repo (dedup)   │  │
│                        └──────────────────────────────────────────────┘  │
│                                                                          │
│  ┌──────────────┐     ┌──────────────────────────────────────────────┐  │
│  │ GitLab API   │────▶│ 3. For each repo in REPOS[]:                 │  │
│  └──────────────┘     │    - List merged MRs since high-water mark   │  │
│                        │    - GET /merge_requests/:iid/changes         │  │
│                        │    - Filter files by path_prefix             │  │
│                        │    - Parse unified diff (+/- line counts)    │  │
│                        │    - Group by directory/subdirectory          │  │
│                        └──────────────────────────────────────────────┘  │
│                                                                          │
│  ┌──────────────┐     ┌──────────────────────────────────────────────┐  │
│  │ Trino Client │────▶│ 4. INSERT INTO (append only, no overwrites)  │  │
│  └──────────────┘     └──────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
                                   │
    ┌──────────────────┬───────────┼───────────┬──────────────────┐
    ▼                  ▼           ▼           ▼                  ▼
┌────────────┐  ┌────────────┐  ┌────────────┐  ┌────────────────┐
│ dbt        │  │ data-      │  │ data-      │  │ plugins        │
│ (primary)  │  │ products   │  │ platform   │  │                │
│ CD + Sched │  │ Sched only │  │ Sched only │  │ Sched only     │
│ models/    │  │ domains/   │  │ glue/jobs/ │  │ plugins/       │
└────────────┘  └────────────┘  └────────────┘  └────────────────┘
```

## Dual Trigger Design

The primary repo (where this pipeline lives) gets **both** triggers:

| Trigger | Scope | Latency | Purpose |
|---------|-------|---------|---------|
| CD step (on merge) | Primary repo only | Immediate | Real-time tracking for the most active repo |
| Cron (every 6 hours) | All repos | Up to 6h | Catches secondary repos + heals any CD failures |

This means:
- The primary repo's contributions appear in the table within seconds of merge
- Secondary repos are picked up within 6 hours
- If the CD step fails (Trino down, network issue), the next cron run backfills automatically

## Credentials & Environment

```
┌─────────────────────────────────────────────────────────────┐
│                    CI/CD Variables                            │
│                                                              │
│  GITLAB_TOKEN ─────────────▶ GitLab API (read MRs/diffs)    │
│  TRINO_USER ───────────────▶ Trino auth (BasicAuth)         │
│  TRINO_PASSWORD ───────────▶ Trino auth (BasicAuth)         │
│  TRINO_HOST ───────────────▶ External hostname override     │
│                                                              │
│  Set in: GitLab > Settings > CI/CD > Variables (masked)      │
└─────────────────────────────────────────────────────────────┘
```

**Important:** CI runners typically cannot reach internal service hostnames. The script forces the external hostname:

```python
os.environ["TRINO_HOST"] = "trino.external.example.com"
client = TrinoClient(env="prod")
client.host = "trino.external.example.com"  # override after init
```

## Sample Output

After running against 2 repositories over ~7 weeks:

```
Pipeline run: 74 MRs processed, 203 rows written
- dbt: 478 total merged MRs scanned, 37 touched tracked paths
- data-products: 112 total merged MRs scanned, 22 touched tracked paths
- data-platform: 89 total merged MRs scanned, 8 touched tracked paths
- plugins: 20 total merged MRs scanned, 7 touched tracked paths
```

### Contributor Leaderboard

```
┌─────────────────┬──────┬───────┬─────────┬──────┐
│ author          │ mrs  │ added │ deleted │ net  │
├─────────────────┼──────┼───────┼─────────┼──────┤
│ alice.w         │   13 │ 1,073 │     536 │  537 │
│ bob.k           │   12 │ 1,397 │     395 │ 1002 │
│ carol.s         │    9 │ 2,296 │     333 │ 1963 │
│ dave.m          │    3 │   777 │       7 │  770 │
│ eve.c           │    3 │   583 │     142 │  441 │
│ frank.r         │    3 │   822 │       2 │  820 │
│ grace.i         │    3 │   532 │      27 │  505 │
│ hank.d          │    1 │   332 │       0 │  332 │
│ iris.t          │    1 │   277 │       0 │  277 │
│ jack.s          │    1 │    14 │      10 │    4 │
└─────────────────┴──────┴───────┴─────────┴──────┘
```

### Repo Activity

```
┌──────────────────┬──────┬──────────────┬───────────┐
│ repo             │ mrs  │ contributors │ net_lines │
├──────────────────┼──────┼──────────────┼───────────┤
│ dbt              │   37 │            8 │     3,102 │
│ data-products    │   22 │            6 │     2,840 │
│ data-platform    │    8 │            3 │     1,413 │
│ plugins          │    7 │            5 │       948 │
└──────────────────┴──────┴──────────────┴───────────┘
```

### Directory Hotspots

```
┌──────────────────┬──────────────────────────┬──────┬──────┐
│ repo             │ directory                │ mrs  │ net  │
├──────────────────┼──────────────────────────┼──────┼──────┤
│ dbt              │ marts                    │   14 │ 2854 │
│ data-products    │ analytics                │    8 │ 1240 │
│ dbt              │ staging                  │    7 │ 1105 │
│ data-products    │ reporting                │    5 │  866 │
│ data-platform    │ glue-jobs                │    4 │  712 │
│ plugins          │ core-plugin              │    4 │  621 │
│ data-platform    │ airflow-dags             │    3 │  401 │
│ dbt              │ intermediate             │    3 │  218 │
│ plugins          │ extensions               │    2 │  321 │
│ data-products    │ shared                   │    2 │   43 │
└──────────────────┴──────────────────────────┴──────┴──────┘
```

### Weekly Trend

```
┌────────────┬──────────────────┬──────┬──────────────┐
│ week       │ repo             │ mrs  │ contributors │
├────────────┼──────────────────┼──────┼──────────────┤
│ 2024-05-19 │ dbt              │    4 │            3 │
│ 2024-05-19 │ data-products    │    5 │            4 │
│ 2024-05-19 │ plugins          │    2 │            2 │
│ 2024-05-12 │ dbt              │   12 │            5 │
│ 2024-05-12 │ data-products    │    6 │            4 │
│ 2024-05-12 │ data-platform    │    3 │            2 │
│ 2024-05-05 │ dbt              │   14 │            4 │
│ 2024-05-05 │ data-products    │    8 │            3 │
│ 2024-05-05 │ data-platform    │    4 │            3 │
│ 2024-05-05 │ plugins          │    3 │            3 │
└────────────┴──────────────────┴──────┴──────────────┘
```

## Key Design Decisions

### Incremental with Self-Healing

```
Run 1 (success):  Writes MRs merged Apr 1 - May 15
Run 2 (FAILS):    Would have written May 15 - May 16 (Trino down)
Run 3 (success):  Reads MAX(merged_at) = May 15, backfills May 15 - May 17
                  No gap. No manual intervention.
```

### Per-Repo Deduplication

```sql
-- Before insert, query existing IDs for each repo independently
SELECT DISTINCT mr_iid FROM contributions WHERE repo_name = 'dbt'
SELECT DISTINCT mr_iid FROM contributions WHERE repo_name = 'data-products'
SELECT DISTINCT mr_iid FROM contributions WHERE repo_name = 'data-platform'
SELECT DISTINCT mr_iid FROM contributions WHERE repo_name = 'plugins'
```

This prevents:
- Cross-repo ID collisions (MR #15 in repo A vs MR #15 in repo B)
- Double-inserts on retry or overlapping schedule windows

### Configurable Repo List

Adding a new repository requires one dict entry:

```python
REPOS = [
    {"project_id": 1234, "repo_name": "dbt", "path_prefix": "models/"},
    {"project_id": 2345, "repo_name": "data-products", "path_prefix": "domains/"},
    {"project_id": "org/data-platform", "repo_name": "data-platform", "path_prefix": "glue/jobs/"},
    {"project_id": "org/plugins", "repo_name": "plugins", "path_prefix": "plugins/"},
]
```

## Files

```
├── README.md                  # This file
├── contributions.py           # Main pipeline script
├── clients/
│   ├── __init__.py
│   ├── gitlab_client.py       # GitLab API client (python-gitlab wrapper)
│   └── trino_client.py        # Trino connection and batch writer
├── gitlab-ci.yml              # CI job definition (dual trigger)
└── queries/
    └── analytics.sql          # Contribution analytics queries
```

## Output Schema

| Column | Type | Description |
|--------|------|-------------|
| repo_name | VARCHAR | Source repository identifier |
| mr_iid | VARCHAR | Merge request internal ID |
| mr_title | VARCHAR | MR title |
| mr_web_url | VARCHAR | Link to the MR |
| author_username | VARCHAR | GitLab username |
| author_name | VARCHAR | Display name |
| merged_at | VARCHAR | ISO timestamp when merged |
| directory | VARCHAR | Top-level directory within the tracked prefix |
| subdirectory | VARCHAR | Second-level path (nullable) |
| files_changed | VARCHAR | Files touched in this directory |
| lines_added | VARCHAR | Lines added (from unified diff) |
| lines_deleted | VARCHAR | Lines removed (from unified diff) |
| net_lines | VARCHAR | added - deleted |
| collected_at | VARCHAR | When this row was generated |

## QA Process

1. **Row count verification** - Compared total MRs returned by GitLab API against rows written. Confirmed 1:1 mapping for MRs with relevant file changes.

2. **Diff accuracy** - Spot-checked line counts against GitLab UI diff stats for individual MRs.

3. **Deduplication** - Ran the pipeline twice over the same window. Second run correctly skipped all existing MRs (logged "Skipped 139 rows").

4. **Incremental correctness** - Merged a new MR, triggered CD step. Confirmed only the new MR's rows were appended.

5. **Network failure recovery** - Killed a run mid-insert, re-ran via schedule. High-water mark picked up the gap and backfilled.

6. **Cross-repo isolation** - Verified MR #15 in repo A and MR #15 in repo B both exist in the table without collision.

## Deployment

1. Set GitLab CI variables (masked): `TRINO_USER`, `TRINO_PASSWORD`, `GITLAB_TOKEN`, `TRINO_HOST`
2. Add pipeline schedule: cron `0 */6 * * *`, variable `RUN_CONTRIBUTIONS=true`, branch `main`
3. First run backfills from `INITIAL_SINCE` date
4. Subsequent runs are incremental (typically 0-5 new MRs per 6h cycle)

## Lessons Learned

1. **CI runners have different network access than production services.** Always verify connectivity with a socket check before assuming a hostname works.

2. **Environment variable precedence is tricky.** When multiple env vars control the same setting, a direct attribute override after object initialization is the only guarantee.

3. **Python version constraints in CI cause runtime errors, not import errors.** `str | None` syntax works at import time on 3.9 but fails at function definition.

4. **Pure event-driven pipelines create gaps on failure.** Reading a high-water mark and backfilling is more robust than "process only the current event."

5. **All-VARCHAR tables are pragmatic for metadata pipelines.** When the writer doesn't handle type casting and the data volume is small, fighting the type system isn't worth it. Use `CAST()` in queries.
