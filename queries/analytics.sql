-- Contributor leaderboard across all repos
SELECT
    author_username,
    author_name,
    COUNT(DISTINCT CONCAT(repo_name, '-', mr_iid)) AS total_mrs,
    COUNT(DISTINCT repo_name) AS repos_contributed,
    SUM(CAST(lines_added AS INTEGER)) AS total_added,
    SUM(CAST(lines_deleted AS INTEGER)) AS total_deleted,
    SUM(CAST(net_lines AS INTEGER)) AS total_net,
    SUM(CAST(files_changed AS INTEGER)) AS total_files
FROM analytics.metadata.contributions
GROUP BY 1, 2
ORDER BY total_mrs DESC;


-- Repo activity comparison
SELECT
    repo_name,
    COUNT(DISTINCT mr_iid) AS mrs,
    COUNT(DISTINCT author_username) AS contributors,
    SUM(CAST(net_lines AS INTEGER)) AS net_lines
FROM analytics.metadata.contributions
GROUP BY 1
ORDER BY mrs DESC;


-- Directory hotspots: where is the most activity
SELECT
    repo_name,
    directory,
    COUNT(DISTINCT mr_iid) AS mrs,
    COUNT(DISTINCT author_username) AS contributors,
    SUM(CAST(net_lines AS INTEGER)) AS net_lines
FROM analytics.metadata.contributions
GROUP BY 1, 2
ORDER BY mrs DESC;


-- Weekly contribution trend
SELECT
    DATE_TRUNC('week', CAST(merged_at AS TIMESTAMP)) AS week,
    repo_name,
    COUNT(DISTINCT mr_iid) AS mrs,
    COUNT(DISTINCT author_username) AS contributors
FROM analytics.metadata.contributions
GROUP BY 1, 2
ORDER BY 1 DESC;


-- Cross-repo contributors: who works across multiple repos
SELECT
    author_username,
    author_name,
    COUNT(DISTINCT repo_name) AS repos,
    COUNT(DISTINCT CONCAT(repo_name, '-', mr_iid)) AS total_mrs
FROM analytics.metadata.contributions
GROUP BY 1, 2
HAVING COUNT(DISTINCT repo_name) > 1
ORDER BY total_mrs DESC;


-- Average MR size by contributor
SELECT
    author_username,
    COUNT(DISTINCT CONCAT(repo_name, '-', mr_iid)) AS mrs,
    ROUND(AVG(CAST(lines_added AS DOUBLE)), 0) AS avg_added,
    ROUND(AVG(CAST(lines_deleted AS DOUBLE)), 0) AS avg_deleted,
    ROUND(AVG(CAST(net_lines AS DOUBLE)), 0) AS avg_net
FROM analytics.metadata.contributions
GROUP BY 1
ORDER BY mrs DESC;
