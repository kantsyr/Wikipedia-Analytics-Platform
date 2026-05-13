# Data Schemas & Contracts

Single source of truth for all data structures flowing between
components: Wikimedia source, Kafka topics, Cassandra tables,
Parquet lake, and REST API.


---

## 1. Source: Wikimedia EventStreams

Public SSE feed of `page-create` events from all Wikimedia projects.

- **URL:** `https://stream.wikimedia.org/v2/stream/page-create`
- **Protocol:** Server-Sent Events (SSE)
- **Format:** JSON per event
- **Volume observed:** ~3-15 events/sec (varies by time of day)
- **Authentication:** none, but a descriptive `User-Agent` header is
  required (see ADR-008).

### Sample raw event (truncated)

```json
{
  "$schema": "/mediawiki/revision/create/2.0.0",
  "meta": {
    "domain": "commons.wikimedia.org",
    "stream": "mediawiki.page-create",
    "dt": "2026-05-10T10:41:28.346Z",
    "id": "02dc96c8-fdcd-4275-8d7c-32bf533c8296"
  },
  "page_id": 191721742,
  "page_title": "File:Dop20rgbi_32_682_5649.tif",
  "page_namespace": 6,
  "rev_len": 1234,
  "performer": {
    "user_text": "PantheraLeo1359531",
    "user_id": 7498417,
    "user_is_bot": false,
    "user_edit_count": 9874125,
    "user_registration_dt": "2018-11-02T09:21:20Z"
  }
}
```

### Fields we use

| Field                            | Used for                                   |
|----------------------------------|--------------------------------------------|
| `meta.domain`                    | Domain partitioning, A1-A4, B1 grouping    |
| `meta.dt`                        | Event time (used for windowing)            |
| `meta.id`                        | Deduplication, alert event_id              |
| `page_id`                        | API endpoint C2 (page lookup)              |
| `page_title`                     | A1 keyword burst, A4 spam patterns         |
| `rev_len`                        | Content size, quality proxy                |
| `performer.user_id`              | API endpoints C2, C4; B2 profiles          |
| `performer.user_text`            | A2 top authors, B1 top authors             |
| `performer.user_is_bot`          | A2 bot/human split                         |
| `performer.user_edit_count`      | A4 spam (new vs experienced user)          |
| `performer.user_registration_dt` | A4 cross-wiki new-user detection           |

Fields we ignore: `comment`, `parsedcomment`, `rev_sha1`,
`rev_slots`, `page_is_redirect` — not needed.

---

## 2. Kafka Topics

All topics are auto-created by producers on first write.

### `wiki-events-raw`

Raw events from Wikimedia, one message per page-create.

- **Partitions:** 3 (parallelism for Spark consumers)
- **Replication factor:** 1 (single-broker dev)
- **Retention:** 24 hours (transport, not storage)
- **Key:** `meta.domain` (UTF-8) — same domain → same partition →
  preserves per-domain order.
- **Value:** raw JSON event as bytes (no transformation).
- **Producer:** `ingestion` service.
- **Consumers:** all 4 Spark streaming jobs.

### `breaking-news-alerts` (A1 output)

Spike detection and keyword burst alerts.

- **Partitions:** 1
- **Key:** `alert_type` (`activity_spike` | `keyword_burst`)
- **Value:** JSON, see Cassandra `alerts` payload examples below.

### `bot-alerts` (A2 output)

Bot dominance and per-bot abuse alerts.

- **Partitions:** 1
- **Value:** JSON.

### `spam-alerts` (A4 output)

Spam/vandalism alerts with severity (low/medium/high).

- **Partitions:** 1
- **Value:** JSON.

---

## 3. Cassandra Schema

Keyspace: `wiki` (replication factor 1, SimpleStrategy — dev only).

All tables follow query-driven design:
**partition key = the dimension we always filter by**,
**clustering key = the dimension we sort/range by**.

### `language_activity` — A3 streaming output

Per-domain per-minute activity, populated by spark-a3.

```sql
CREATE TABLE language_activity (
    domain text,
    minute_bucket timestamp,
    pages_created int,
    unique_authors int,
    avg_title_length double,
    PRIMARY KEY (domain, minute_bucket)
) WITH CLUSTERING ORDER BY (minute_bucket DESC);
```

- **Reader:** API `GET /api/v1/trending`.
- **Volume:** ~50 active domains × 60 buckets/hour = ~3000 rows/hour.
- **Note:** `unique_authors` uses HyperLogLog (`approx_count_distinct`),
  ~5% relative error. See ADR-016.

#### `bot_activity_metrics` — A2 streaming output

Per-domain per-minute bot/human breakdown.

```sql
CREATE TABLE bot_activity_metrics (
    domain text,
    minute_bucket timestamp,
    bot_pages int,
    human_pages int,
    total_pages int,
    bot_percent double,
    top_bots list,
    top_humans list,
    PRIMARY KEY (domain, minute_bucket)
) WITH CLUSTERING ORDER BY (minute_bucket DESC);
```

- **Reader:** API `/api/v1/alerts` (bot_dominance, bot_abuse alert types).
- A2 alerts (bot_dominance, bot_abuse) are written to the shared
  `alerts` table, not a separate table.



### `five_min_window_counts` — A1 baseline

5-minute rolling counts per domain, used by spark-a1 spike detector
to compute baseline (12 most recent buckets per domain).

```sql
CREATE TABLE five_min_window_counts (
    domain text,
    window_start timestamp,
    pages_count int,
    PRIMARY KEY (domain, window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);
```

- **Volume:** ~50 domains × 12 buckets/hour = 600 rows/hour.
- **Note:** spike detection requires ≥6 buckets per domain
  (30-min warm-up). See ADR-015.

### `alerts` — unified alert log (A1, A2, A4)

Audit trail of all alerts across types. Primary delivery is via
Kafka topics; this table is for historical review and the API.

```sql
CREATE TABLE alerts (
    alert_date date,
    alert_time timestamp,
    alert_id uuid,
    alert_type text,
    severity text,
    domain text,
    payload text,
    PRIMARY KEY (alert_date, alert_time, alert_id)
) WITH CLUSTERING ORDER BY (alert_time DESC, alert_id ASC);
```

- **Partition key:** `alert_date` — one partition per day,
  bounded growth.
- **`payload text`** holds the per-type JSON. Different alert types
  have different shapes; storing as text avoids per-type tables.

#### Sample payloads by alert_type

`activity_spike`:
```json
{"current_count": 47, "baseline_avg": 8.3, "spike_ratio": 5.66,
 "window_start": "2026-05-10T13:35:00Z"}
```

`keyword_burst`:
```json
{"keyword": "dpla", "occurrences": 29,
 "domains": ["commons.wikimedia.org"],
 "sample_pages": ["File:Running_Gear_for_Motor_Vehicles..."]}
```

`bot_dominance`:
```json
{"bot_pages": 286, "total_pages": 286, "bot_share": 1.0,
 "top_bot": "SuperGrey-bot"}
```

`bot_abuse`:
```json
{"user_text": "DPLA bot", "pages_in_10min": 103,
 "domains": ["commons.wikimedia.org"]}
```

`suspicious_title`:
```json
{"page_title": "Asdfqwer123", "user_text": "1.2.3.4",
 "rule": "all_random_chars"}
```

`aggressive_user`:
```json
{"user_text": "Jlgay38", "pages_in_5min": 6,
 "user_edit_count": 12, "user_age_days": 1}
```

### `pages_by_id` — page lookup (C2)

Source for `GET /api/v1/pages/{page_id}`.

```sql
CREATE TABLE pages_by_id (
    page_id bigint PRIMARY KEY,
    created_at timestamp,
    domain text,
    is_bot boolean,
    page_title text,
    rev_len int,
    user_id bigint,
    user_text text
);
```

- Pure point-lookup table, one row per partition.
- Writer: streaming fan-out from spark-a3 (ADR-022).

### `pages_by_user` — pages by user (C2)

Source for `GET /api/v1/users/{user_id}/pages`.

```sql
CREATE TABLE pages_by_user (
    user_id bigint,
    created_at timestamp,
    page_id bigint,
    domain text,
    is_bot boolean,
    page_title text,
    PRIMARY KEY (user_id, created_at, page_id)
) WITH CLUSTERING ORDER BY (created_at DESC, page_id ASC);
```

- Single-partition lookup per user; recent pages first.
- Writer: fan-out from spark-a3, skipping null user_id.

### `pages_by_domain_time` — pages by domain+hour (C2)

Source for `GET /api/v1/domains/{domain}/pages?hour=...`.

```sql
CREATE TABLE pages_by_domain_time (
    domain text,
    hour_bucket timestamp,
    created_at timestamp,
    page_id bigint,
    is_bot boolean,
    page_title text,
    user_id bigint,
    user_text text,
    PRIMARY KEY ((domain, hour_bucket), created_at, page_id)
) WITH CLUSTERING ORDER BY (created_at DESC, page_id ASC);
```

- **Composite partition key** `(domain, hour_bucket)` — busy domains
  like Commons split across many partitions instead of one
  unbounded one.
- Writer: fan-out from spark-a3 with `hour_bucket = date_trunc("hour", event_time)`.

### `hourly_reports` — B1 output

Per-domain per-hour aggregates, populated by `hourly_report_job.py`.

```sql
CREATE TABLE hourly_reports (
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
```

- **Reader:** `GET /api/v1/reports/hourly?hour=...`,
  `GET /api/v1/reports/hourly/{domain}`.
- **`top_authors`** is a list of `map<text, text>` with keys
  `user_text` and `pages_count` (stored as string due to map type
  constraint).
- Volume: ~40-50 domains × 24 hours = ~1200 rows/day.

### `editor_patterns` — B2 output

Per-user behavioral profile, populated by `editor_patterns_job.py`.

```sql
CREATE TABLE editor_patterns (
    user_id bigint PRIMARY KEY,
    user_text text,
    is_bot boolean,
    total_pages int,
    domains_count int,
    primary_domain text,
    primary_domain_share double,
    avg_seconds_between_pages double,
    active_hours_utc list<int>,
    last_calculated timestamp
);
```

- **Reader:** `GET /api/v1/editors/{user_id}`,
  `GET /api/v1/editors/top`.
- **Snapshot semantics:** each batch run overwrites prior rows.
- Threshold: `total_pages >= 3` filtered before write (ADR-019).

---

## 4. Parquet Lake

Raw events streamed from spark-a3 into local Parquet files.

- **Path inside container:** `/data/lake/raw_events/`
- **Volume on host:** Docker named volume `parquet-lake`.
- **Partitioning:**
  `event_year=YYYY/event_month=M/event_day=D/event_hour=H/`
- **Compression:** snappy (Spark default)
- **Schema:** all parsed event fields (`domain`, `event_id`,
  `page_id`, `page_title`, `user_id`, `user_text`, `is_bot`,
  `rev_len`, `event_time`) plus partition columns.
- **Writer:** spark-a3 streaming query, trigger every 60s.
- **Readers:** B1 and B2 batch jobs use Spark partition pruning to
  scan only relevant partitions.

---

## 5. REST API (FastAPI)

Base URL: `http://localhost:8000`. Interactive docs at `/docs`.
All responses are JSON.

### Service-level

| Endpoint    | Description                                  |
|-------------|----------------------------------------------|
| `GET /`     | Service info + endpoint directory            |
| `GET /health` | Liveness + Cassandra connectivity check    |

### C1 — live trending

| Endpoint                                    | Description                          |
|---------------------------------------------|--------------------------------------|
| `GET /api/v1/trending?minutes=N&limit=K`    | Top K domains in last N minutes      |
| `GET /api/v1/language-activity/{domain}?minutes=N` | A3: per-minute history with trend for one domain |
| `GET /api/v1/domains?sort=pages\|name` | All domains with last-hour stats |
### C2 — page lookup

| Endpoint                                              | Description                                    |
|-------------------------------------------------------|------------------------------------------------|
| `GET /api/v1/pages/{page_id}`                         | Single page details                            |
| `GET /api/v1/users/{user_id}/pages?limit=N`           | Recent pages by user, newest first             |
| `GET /api/v1/domains/{domain}/pages?hour=YYYY-MM-DDTHH&limit=N` | Pages in a domain during a given UTC hour |

### C3 — alerts feed

| Endpoint                                                                                | Description                                  |
|-----------------------------------------------------------------------------------------|----------------------------------------------|
| `GET /api/v1/alerts?minutes=N&severity=&alert_type=&limit=K`                            | Recent alerts with optional filters          |
| `GET /api/v1/alerts/{alert_id}?date=YYYY-MM-DD`                                         | Single alert details                         |

### C4 + B2 — editor profiles

| Endpoint                                              | Description                                     |
|-------------------------------------------------------|-------------------------------------------------|
| `GET /api/v1/editors/top?sort_by=&bot=&limit=N`       | Top editors by total_pages or fastest_pace      |
| `GET /api/v1/editors/{user_id}`                       | Single editor profile                           |

### B1 — hourly reports

| Endpoint                                                  | Description                                       |
|-----------------------------------------------------------|---------------------------------------------------|
| `GET /api/v1/reports/hourly?hour=YYYY-MM-DDTHH&limit=N`   | All domains for a specific UTC hour               |
| `GET /api/v1/reports/hourly/{domain}?limit=N`             | Hourly history for one domain, newest first       |

