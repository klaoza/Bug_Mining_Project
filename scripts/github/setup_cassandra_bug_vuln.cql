CREATE KEYSPACE IF NOT EXISTS devops
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'};

DROP TABLE IF EXISTS devops.bug_vuln_issues;

CREATE TABLE devops.bug_vuln_issues (
    id text PRIMARY KEY,
    repository text,
    title text,
    body text,
    label text,       -- "bug" or "vulnerability"
    severity text,    -- "low" | "medium" | "high"
    url text
);
