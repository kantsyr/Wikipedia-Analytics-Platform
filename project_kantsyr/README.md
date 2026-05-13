# Wikipedia Analytics Platform
 
Real-time analytics over the Wikimedia EventStreams `page-create` feed.
Detects breaking news, bot activity, spam patterns, and surfaces
pre-computed batch reports through a REST API.
 
Built as a final project for the "Обробка великих даних" course.
 
---
 
## Architecture at a glance
 
```mermaid
flowchart LR
    WMF[Wikimedia<br/>EventStreams<br/>SSE] --> Ingest[Ingestion<br/>Python]
    Ingest --> Kafka[(Kafka<br/>KRaft)]
    Kafka --> A1[Spark A1<br/>breaking news]
    Kafka --> A2[Spark A2<br/>bot vs human]
    Kafka --> A3[Spark A3<br/>language activity<br/>+ fan-out<br/>+ parquet dump]
    Kafka --> A4[Spark A4<br/>spam detector]
    A1 --> Cass[(Cassandra)]
    A2 --> Cass
    A3 --> Cass
    A4 --> Cass
    A3 --> Lake[(Parquet lake)]
    Lake --> B1[Spark batch B1<br/>hourly report]
    Lake --> B2[Spark batch B2<br/>editor patterns]
    B1 --> Cass
    B2 --> Cass
    Cass --> API[FastAPI]
    API --> Client[clients]
```
 
Three-tier storage:
- **Kafka** — transport layer, 24-hour retention.
- **Parquet** — cold lake on local volume for batch reprocessing.
- **Cassandra** — serving layer with query-driven schemas.

 
---
 
## What's implemented
 
### Streaming jobs (real-time, < 1 minute latency)
 
| Job | Detector                                                         | Output                                            |
|-----|------------------------------------------------------------------|---------------------------------------------------|
| A1  | Breaking news (statistical spike + multilingual keyword burst)   | `alerts`, Kafka `breaking-news-alerts`            |
| A2  | Bot vs human ratio + per-domain top-5 contributors               | `bot_activity_metrics`, Kafka `bot-alerts`        |
| A3  | Per-domain per-minute activity (pages, authors, title length)    | `language_activity` + Parquet lake + page fan-out |
| A4  | Spam patterns (4 rules, severity-tagged)                         | `alerts`, Kafka `spam-alerts`                     |
 
### Batch jobs (run periodically)
 
| Job | Output                                          |
|-----|-------------------------------------------------|
| B1  | Hourly report per domain → `hourly_reports`     |
| B2  | Editor behavioral profiles → `editor_patterns`  |
 
### REST API
 
13 endpoints over Cassandra serving layer. Full interactive docs at
`/docs` (Swagger UI).
 
---
 
## Prerequisites
 
- Docker Desktop with at least **8 GB RAM** allocated.
- 5 GB free disk space (Parquet lake + Cassandra data grow over time).
- macOS or Linux. Windows works through WSL2.
- Optional: `python3` on the host for `json.tool` formatting in tests.
Verify Docker has enough resources:
 
```bash
docker info | grep -i memory
```
 
If less than 8 GB — increase in Docker Desktop → Settings → Resources.
 
---
 
## Quick start
 
### 1. Clone and configure
 
```bash
git clone <repo-url>
cd wikipedia-analytics
```
 
The `.env` file is included in the repository with sensible defaults
for local development (Kafka host, Cassandra host, keyspace name, and
the Wikimedia SSE endpoint). No editing is required to run locally.


 
### 2. Bring up the full stack
 
```bash
docker compose up -d --build
```
 
This starts 8 containers:
- `cassandra` — serving database
- `kafka` — event broker (KRaft mode)
- `ingestion` — SSE → Kafka
- `spark-a1`, `spark-a2`, `spark-a3`, `spark-a4` — streaming jobs
- `api` — FastAPI HTTP service
First start takes ~3 minutes (Cassandra needs to initialize, Spark
downloads dependencies). Subsequent starts are ~30 seconds.
 
### 3. Verify everything is healthy
 
```bash
docker compose ps
```
 
All 8 services should show `Up`. Cassandra and Kafka should report
`(healthy)`.
 
```bash
curl http://localhost:8000/health
# {"status":"ok","cassandra":"ok"}
```
 
### 4. Open the API docs
 
Open <http://localhost:8000/docs> in a browser. Interactive Swagger UI
with all endpoints.
 
### 5. Watch the data flow in
 
Wait ~2–3 minutes for events to accumulate, then:
 
```bash
# Are events arriving?
docker compose exec cassandra cqlsh -e \
  "SELECT COUNT(*) FROM wiki.language_activity;"
 
# Are alerts firing?
docker compose exec cassandra cqlsh -e \
  "SELECT alert_type, COUNT(*) FROM wiki.alerts GROUP BY alert_type ALLOW FILTERING;"
```
 
---
 
## Running batch reports
 
The streaming jobs run continuously. The batch jobs (B1 hourly,
B2 editor patterns) need to be triggered by an external scheduler.
For local development, run them manually:
 
```bash
# B1: per-domain per-hour aggregates for the previous full hour
./scripts/run_batch_jobs.sh hourly
 
# B2: per-editor behavior profiles for today (UTC)
./scripts/run_batch_jobs.sh daily
```
 
Both are idempotent — re-running for the same period overwrites the
same Cassandra rows.
 
Output is appended to `logs/batch.log`.
 
### Production scheduling (host cron)
 
Streaming components run continuously in Docker. Batch reports are
designed to be triggered externally via the host's cron — not by a
scheduler container. This avoids docker-in-docker complications and
matches typical production deployments where orchestrators
(Airflow, Argo, Kubernetes CronJob) live outside the application stack.
 
To enable automatic scheduling, add to your user's crontab
(`crontab -e`):
 
```
# B1 hourly report at minute 5 of every hour
5 * * * * /absolute/path/to/wikipedia-analytics/scripts/run_batch_jobs.sh hourly
 
# B2 editor profiles at 02:15 UTC daily
15 2 * * * /absolute/path/to/wikipedia-analytics/scripts/run_batch_jobs.sh daily
```
 
Replace `/absolute/path/...` with your actual project directory.
The script handles `cd` to the project root internally.
 
### Time semantics
 
- B1 runs at HH:05 and processes the **previous full hour** by default
  (e.g. at 14:05 UTC, processes hour=13). Five minutes is enough buffer
  for streaming to finish flushing late events into parquet.
- B2 runs at 02:15 UTC and processes **the current UTC day so far**.
---
 
## API endpoints
 
Full interactive docs: <http://localhost:8000/docs>.
 
| Endpoint                                         | Description                                   |
|--------------------------------------------------|-----------------------------------------------|
| `GET /health`                                    | Liveness + Cassandra connectivity check       |
| `GET /api/v1/trending?minutes=N&limit=K`         | C1: top domains in last N minutes             |
| `GET /api/v1/domains?sort=pages\|name`           | C1: all domains with last-hour stats          |
| `GET /api/v1/language-activity/{domain}`         | A3: per-minute history with trend             |
| `GET /api/v1/pages/{page_id}`                    | C3: page detail                               |
| `GET /api/v1/users/{user_id}/pages`              | C2: pages by user                             |
| `GET /api/v1/domains/{domain}/pages`             | C4: pages by domain (`hour=` or `from/to=`)   |
| `GET /api/v1/alerts?minutes=&severity=&type=`    | Active alerts feed                            |
| `GET /api/v1/alerts/{alert_id}?date=`            | One alert detail                              |
| `GET /api/v1/editors/top?sort_by=&bot=`          | B2: top editors snapshot                      |
| `GET /api/v1/editors/{user_id}`                  | B2: one editor profile                        |
| `GET /api/v1/reports/hourly?hour=`               | B1: all-domain snapshot for one hour          |
| `GET /api/v1/reports/hourly/{domain}?hours=`     | B1: hourly history for one domain             |
 
---
 
## Project structure
 
```
wikipedia-analytics/
├── docker-compose.yml           # all services
├── .env                         # config template
├── README.md                    # this file
├── scripts/
│   └── run_batch_jobs.sh        # cron wrapper for B1/B2
├── ingestion/                   # SSE → Kafka
│   ├── ingestion.py
│   ├── Dockerfile
│   └── requirements.txt
├── spark/                       # streaming + batch jobs
│   ├── common.py                # shared helpers
│   ├── breaking_news_job.py     # A1
│   ├── bot_activity_job.py      # A2
│   ├── language_activity_job.py # A3 (+ Parquet dump + page fan-out)
│   ├── spam_detector_job.py     # A4
│   ├── hourly_report_job.py     # B1
│   ├── editor_patterns_job.py   # B2
│   ├── Dockerfile
│   └── requirements.txt
├── api/                         # FastAPI
│   ├── main.py
│   ├── Dockerfile
│   └── requirements.txt
├── cassandra/
│   └── init.cql                 # all DDL
├── docs/
│   ├── schemas.md               # data contracts
│   ├── todo.md                  # development log kept during implementation;
│   │                            #   not a deliverable, but shows the incremental
│   │                            #   build order and decision points along the way
│   └── screenshots/             # captures for the report
└── logs/
    └── batch.log
```
 
---
 
## Common operations
 
### Restart a single streaming job
 
```bash
docker compose restart spark-a1
docker compose logs -f spark-a1
```
 
### Reset everything (destroys data)
 
```bash
docker compose down -v        # -v also removes volumes
docker compose up -d --build
```
 
### Inspect Cassandra
 
```bash
docker compose exec cassandra cqlsh
```
 
```sql
USE wiki;
DESCRIBE TABLES;
SELECT COUNT(*) FROM alerts;
```
 
### Inspect Kafka
 
```bash
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic breaking-news-alerts \
  --from-beginning --max-messages 5
```
 
### Inspect the Parquet lake
 
```bash
docker compose exec spark-a3 \
  find /data/lake/raw_events -type d
```
 
---
 
## Validation
 
The system was run continuously for **3.5+ hours** during validation.
Approximate row counts after the run:
 
| Cassandra table              | Rows           |
|------------------------------|----------------|
| language_activity            | ~3,300         |
| five_min_window_counts       | ~600           |
| alerts                       | ~10,400        |
| pages_by_id                  | ~14,500        |
| hourly_reports               | 42 (one hour)  |
| editor_patterns              | 25             |
 
Sample outputs from each API endpoint and Kafka topic are in
[`docs/samples/`](docs/samples/).
 
---
 
## Troubleshooting
 
### Docker build hangs or fails to pull base images
 
```
ERROR: failed to fetch oauth token: dial tcp: lookup auth.docker.io: i/o timeout
```
 
Restart Docker Desktop, then retry:
 
```bash
docker compose build --no-cache
docker compose up -d
```
 
### Code change not visible in a running container
 
Streaming jobs run code that was copied into the image at build time.
Editing `spark/*.py` on the host does **not** affect the running
container until you rebuild:
 
```bash
docker compose up -d --build spark-a1
```
 
### Cassandra connection refused
 
First boot may take 60–90 seconds for Cassandra to accept connections.
Wait, then check:
 
```bash
docker compose logs cassandra | grep "Starting listening"
```
 
### API returns 503 on `/health`
 
API was started before Cassandra finished initializing. Restart:
 
```bash
docker compose restart api
```
 
### Spark jobs in restart loop
 
Check the logs:
 
```bash
docker compose logs spark-a1 --tail 50
```
 
Most common cause is a Python syntax error in the job file. Fix and
rebuild:
 
```bash
docker compose up -d --build spark-a1
```
 
### Out of memory
 
Streaming jobs together use ~4 GB. If your machine has less than 8 GB
allocated to Docker, stop one streaming service:
 
```bash
docker compose stop spark-a4
```
 
### No `breaking-news-alerts` for 30+ minutes
 
Spike detection requires a 30-minute baseline warm-up (see ADR-15).
Keyword burst alerts fire sooner. If keyword burst alerts are also
missing after 15 minutes, check that spark-a1 is processing batches:
 
```bash
docker compose logs spark-a1 --tail 30 | grep "==="
```
 
---
 
## What's not in scope
 
The following are intentionally outside the project scope:
 
- No UI dashboard. Only OpenAPI docs at `/docs`.
- No user authentication on the API.
- No Slack / PagerDuty integration; alerts only land in Cassandra
  and Kafka topics.
- No long-term data retention policy. Old partitions accumulate
  indefinitely.
- Single-node Cassandra; no replication or HA.
- Only `page-create` events are processed; `revision-create` is
  excluded by design.
See [`docs/limitations.md`](docs/limitations.md) for a full list of
known limitations and their rationale.
 
---
 
## Documentation
 
- **Architecture:** [`docs/DESIGN.md`](docs/DESIGN.md)
- **Decision rationale:** [`docs/decisions.md`](docs/decisions.md) — 22 ADRs
- **Data contracts:** [`docs/schemas.md`](docs/schemas.md)
- **Known limitations:** [`docs/limitations.md`](docs/limitations.md)
- **Sample outputs:** [`docs/samples/`](docs/samples/)
- **Screenshots:** [`docs/screenshots/`](docs/screenshots/)
 