CREATE TABLE jira_connector_issues (
    source_id VARCHAR(255) NOT NULL,
    issue_key VARCHAR(255) NOT NULL,
    project_key VARCHAR(255),
    summary TEXT,
    status VARCHAR(255),
    status_category VARCHAR(255),
    assignee VARCHAR(500),
    priority VARCHAR(255),
    sprint VARCHAR(500),
    issue_type VARCHAR(255),
    reporter VARCHAR(500),
    description TEXT,
    url TEXT,
    updated_ts BIGINT NOT NULL DEFAULT 0,
    updated_at VARCHAR(64) NOT NULL,
    PRIMARY KEY (source_id, issue_key)
);
CREATE INDEX jira_connector_issues_key_idx ON jira_connector_issues(issue_key);
CREATE INDEX jira_connector_issues_project_idx ON jira_connector_issues(project_key);

CREATE TABLE jira_connector_comments (
    source_id VARCHAR(255) NOT NULL,
    issue_key VARCHAR(255) NOT NULL,
    comment_id VARCHAR(255) NOT NULL,
    author VARCHAR(500),
    body TEXT NOT NULL,
    created_ts BIGINT NOT NULL,
    updated_ts BIGINT NOT NULL,
    event_id VARCHAR(255) NOT NULL,
    updated_at VARCHAR(64) NOT NULL,
    PRIMARY KEY (source_id, issue_key, comment_id)
);
CREATE INDEX jira_connector_comments_issue_idx ON jira_connector_comments(source_id, issue_key, created_ts);
