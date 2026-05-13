CREATE KEYSPACE IF NOT EXISTS wiki
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE wiki;

-- ===========================================================================
-- A3: Per-domain per-minute activity metrics (already implemented)
-- ===========================================================================
CREATE TABLE IF NOT EXISTS language_activity (
    domain text,
    minute_bucket timestamp,
    pages_created int,
    unique_authors int,
    avg_title_length double,
    PRIMARY KEY (domain, minute_bucket)
) WITH CLUSTERING ORDER BY (minute_bucket DESC);

-- ===========================================================================
-- A2: Bot vs human activity per domain per minute
-- ===========================================================================
CREATE TABLE IF NOT EXISTS bot_activity_metrics (
    domain text,
    minute_bucket timestamp,
    bot_pages int,
    human_pages int,
    total_pages int,
    bot_percent double,
    top_bots list<text>,
    top_humans list<text>,
    PRIMARY KEY (domain, minute_bucket)
) WITH CLUSTERING ORDER BY (minute_bucket DESC);

-- ===========================================================================
-- A1, A2, A4: Persisted alerts for audit and historical view
-- ===========================================================================
CREATE TABLE IF NOT EXISTS alerts (
    alert_date date,
    alert_time timestamp,
    alert_id uuid,
    alert_type text,
    severity text,
    domain text,
    payload text,
    PRIMARY KEY (alert_date, alert_time, alert_id)
) WITH CLUSTERING ORDER BY (alert_time DESC, alert_id ASC);

-- ===========================================================================
-- C2: Pages created by a specific user
-- ===========================================================================
CREATE TABLE IF NOT EXISTS pages_by_user (
    user_id bigint,
    created_at timestamp,
    page_id bigint,
    page_title text,
    domain text,
    is_bot boolean,
    PRIMARY KEY (user_id, created_at, page_id)
) WITH CLUSTERING ORDER BY (created_at DESC, page_id ASC);

-- ===========================================================================
-- C3: Page details by page_id
-- ===========================================================================
CREATE TABLE IF NOT EXISTS pages_by_id (
    page_id bigint,
    page_title text,
    domain text,
    created_at timestamp,
    user_id bigint,
    user_text text,
    is_bot boolean,
    rev_len int,
    PRIMARY KEY (page_id)
);

-- ===========================================================================
-- C4 (range queries) and B1 (batch input):
-- Pages in a domain within a time range, bucketed by hour
-- ===========================================================================
CREATE TABLE IF NOT EXISTS pages_by_domain_time (
    domain text,
    hour_bucket timestamp,
    created_at timestamp,
    page_id bigint,
    page_title text,
    user_id bigint,
    user_text text,
    is_bot boolean,
    PRIMARY KEY ((domain, hour_bucket), created_at, page_id)
) WITH CLUSTERING ORDER BY (created_at DESC, page_id ASC);

-- ===========================================================================
-- B1: Hourly aggregated reports per domain
-- ===========================================================================
CREATE TABLE IF NOT EXISTS hourly_reports (
    domain text,
    hour_start timestamp,
    pages_created int,
    unique_authors int,
    bot_pages int,
    human_pages int,
    bot_percent double,
    top_authors list<frozen<map<text, text>>>,
    PRIMARY KEY (domain, hour_start)
) WITH CLUSTERING ORDER BY (hour_start DESC);

-- ===========================================================================
-- B2: Editor behavior patterns (point lookup by user_id)
-- ===========================================================================
CREATE TABLE IF NOT EXISTS editor_patterns (
    user_id bigint,
    user_text text,
    is_bot boolean,
    total_pages int,
    avg_seconds_between_pages double,
    active_hours_utc list<int>,
    domains_count int,
    primary_domain text,
    primary_domain_share double,
    last_calculated timestamp,
    PRIMARY KEY (user_id)
);


-- ===========================================================================
-- A1: 5-minute window counts per domain, used as baseline for spike detection
-- ===========================================================================
CREATE TABLE IF NOT EXISTS five_min_window_counts (
    domain text,
    window_start timestamp,
    pages_count int,
    PRIMARY KEY (domain, window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);