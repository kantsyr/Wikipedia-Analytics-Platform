# Project TODO


## Phase 1 — Vertical slice (skeleton end-to-end)

Goal: SSE → Kafka → Spark → Cassandra → API healthcheck. One metric (A3).

- [x] 1.1 Inspect real Wikipedia events, save sample
- [x] 1.2 Fill `docs/schemas.md`, `decisions.md`, `todo.md`
- [x] 1.3 Stand up infrastructure: Kafka (KRaft) + Cassandra
- [x] 1.4 Write ingestion service (SSE → Kafka)
- [x] 1.5 Write Spark job for A3 (language_activity → Cassandra)
- [x] 1.6 Write API skeleton with `/health`
- [x] 1.7 Verify end-to-end: rows in `language_activity`, API responds

---

## Phase 2 — Cassandra modeling for all access patterns

- [x] 2.1 Design table for A2 (bot_activity_metrics)
- [x] 2.2 Design table for A4 alerts persistence (if any)
- [x] 2.3 Design tables for C2 (pages_by_user)
- [x] 2.4 Design tables for C3 (pages_by_id)
- [x] 2.5 Design tables for C4 (pages_by_domain_time, with hour bucket)
- [x] 2.6 Design tables for B1 (hourly_reports)
- [x] 2.7 Design tables for B2 (editor_patterns)
- [x] 2.8 Update `init.cql` with all DDL
- [x] 2.9 Document each table in `schemas.md` with PK rationale

---

## Phase 3 — Streaming metrics (A1–A4)

Order: easiest first, hardest last. Each must produce sample output.
- [x] Refactor: extract common.py, rename to spark-a3, command in compose
- [x] 3.1 A2 — Bot vs Human Activity Monitor
  - [x] Streaming aggregation
  - [x] Cassandra write
  - [x] Alert producer for >80% bot or >50 pages/10min per bot
- [x] 3.2 A4 — Spam & Vandalism Detector
  - [x] Rule: >10 pages / 5 min per non-bot user
  - [x] Rule: title regex (phone, URL, digit ratio)
  - [x] Rule: new user creating across multiple domains
  - [x] Rule: title length anomaly
  - [x] Severity scoring + Kafka alerts
- [x] 3.3 A1 — Breaking News Detector
  - [x] Spike detection (5 min vs 1 hour baseline, foreachBatch state)
  - [x] Keyword burst (multilingual stopword filtering)
  - [x] Kafka alerts to `breaking-news-alerts`

---

## Phase 4 — Batch jobs (B1, B2)

- [x] 4.1 Streaming dump to Parquet (separate query in any streaming app)
- [x] 4.2 B1 — Hourly Activity Report (Spark batch)
- [x] 4.3 B2 — Editor Behavior Patterns (Spark batch)
- [x] 4.4 Scheduling (cron container or sleep loop)

---

## Phase 5 — REST API endpoints

- [x] 5.1 C1 — `GET /api/domains`
- [x] 5.2 C2 — `GET /api/users/{user_id}/pages`
- [x] 5.3 C3 — `GET /api/pages/{page_id}`
- [x] 5.4 C4 — `GET /api/domains/{domain}/pages`
- [x] 5.5 B1 endpoint — `GET /api/reports/hourly`
- [x] 5.6 B2 endpoint — `GET /api/v1/editors/top` + `GET /api/v1/editors/{user_id}`
      (Замість одного `/analytics/editor-patterns` — розділили на REST-style
      list + retrieve)
- [x] 5.7 Pydantic response models for all of the above

---

## Phase 6 — Run, collect samples, write up

- [x] 6.1 Run system continuously for 4+ hours
- [x] 6.2 Capture sample JSON for every alert type
- [x] 6.3 Capture sample response for every API endpoint
- [x] 6.4 Write Design Document (lift from `decisions.md` + diagrams)
- [x] 6.5 Write data flow diagram (excalidraw or mermaid)
- [x] 6.6 Write data model diagram (Cassandra tables)
- [x] 6.7 README with `docker compose up` instructions
- [x] 6.8 Verify all deliverables present per spec

---