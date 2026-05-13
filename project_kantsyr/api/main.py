"""
Wikipedia Analytics API.

Reads pre-computed metrics and alerts from Cassandra.
Cassandra is the serving layer; streaming jobs (A1-A4) and batch jobs
(B1, B2) populate the tables this API reads.

Endpoints:
    /                       service info
    /health                 liveness probe
    /api/v1/trending        C1: top domains in last N minutes
"""
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional

import json
import uuid
from cassandra.cluster import Cluster
from cassandra.query import dict_factory
from fastapi import FastAPI, HTTPException, Query, Path
from pydantic import BaseModel, Field



CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "wiki")

cluster: Optional[Cluster] = None
session = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Open Cassandra session on startup, close on shutdown."""
    global cluster, session
    cluster = Cluster([CASSANDRA_HOST])
    session = cluster.connect(CASSANDRA_KEYSPACE)
    session.row_factory = dict_factory
    print(f"[api] connected to Cassandra at {CASSANDRA_HOST}, keyspace={CASSANDRA_KEYSPACE}")
    yield
    if cluster is not None:
        cluster.shutdown()
        print("[api] Cassandra connection closed")


app = FastAPI(
    title="Wikipedia Analytics API",
    description="Real-time analytics over Wikimedia EventStreams.",
    version="0.2.0",
    lifespan=lifespan,
)


@app.get("/")
def root():
    return {
        "service": "Wikipedia Analytics API",
        "version": app.version,
        "docs": "/docs",
        "endpoints": {
            "trending": "/api/v1/trending",
            "domains_list": "/api/v1/domains",
            "language_activity": "/api/v1/language-activity/{domain}",
            "page_by_id": "/api/v1/pages/{page_id}",
            "user_pages": "/api/v1/users/{user_id}/pages",
            "domain_pages": "/api/v1/domains/{domain}/pages",
            "alerts_list": "/api/v1/alerts",
            "alert_by_id": "/api/v1/alerts/{alert_id}?date=YYYY-MM-DD",
            "top_editors": "/api/v1/editors/top",
            "editor_profile": "/api/v1/editors/{user_id}",
            "hourly_snapshot": "/api/v1/reports/hourly?hour=YYYY-MM-DDTHH",
            "domain_history": "/api/v1/reports/hourly/{domain}",
        },
    }


@app.get("/health")
def health():
    """Returns 200 if Cassandra is reachable, 503 otherwise."""
    try:
        session.execute("SELECT now() FROM system.local")
        return {"status": "ok", "cassandra": "ok"}
    except Exception as e:
        raise HTTPException(status_code=503,
                            detail=f"cassandra unreachable: {e}")


# ---------------------------------------------------------------------------
# C1 — trending domains in the last N minutes
#
# ---------------------------------------------------------------------------
class TrendingDomain(BaseModel):
    domain: str
    pages_created: int
    unique_authors: int


class TrendingResponse(BaseModel):
    window_minutes: int = Field(..., description="Lookback window in minutes")
    generated_at: datetime
    domains: list[TrendingDomain]


@app.get("/api/v1/trending", response_model=TrendingResponse)
def trending(
    minutes: int = Query(5, ge=1, le=60,
                         description="Lookback window in minutes (1-60)"),
    limit: int = Query(10, ge=1, le=100,
                       description="Max domains to return"),
):
    """
    Returns top domains by pages created in the last N minutes.

    Source: `language_activity` table (1-minute windows from streaming job A3).
    """
    cutoff = datetime.now(timezone.utc) - timedelta(minutes=minutes)

    query = """
        SELECT domain, minute_bucket, pages_created, unique_authors
        FROM language_activity
    """
    rows = list(session.execute(query))


    recent = [r for r in rows if r["minute_bucket"].replace(tzinfo=timezone.utc) >= cutoff]


    by_domain: dict[str, dict] = {}
    for r in recent:
        d = r["domain"]
        if d not in by_domain:
            by_domain[d] = {"pages_created": 0, "unique_authors": 0}
        by_domain[d]["pages_created"] += r["pages_created"]
        by_domain[d]["unique_authors"] = max(
            by_domain[d]["unique_authors"], r["unique_authors"])


    sorted_domains = sorted(
        by_domain.items(),
        key=lambda x: x[1]["pages_created"],
        reverse=True,
    )[:limit]

    return TrendingResponse(
        window_minutes=minutes,
        generated_at=datetime.now(timezone.utc),
        domains=[
            TrendingDomain(
                domain=d,
                pages_created=v["pages_created"],
                unique_authors=v["unique_authors"],
            )
            for d, v in sorted_domains
        ],
    )

# ---------------------------------------------------------------------------
# C2 models
# ---------------------------------------------------------------------------
class PageDetail(BaseModel):
    page_id: int
    page_title: str
    domain: str
    user_id: Optional[int] = None
    user_text: Optional[str] = None
    is_bot: bool
    rev_len: Optional[int] = None
    created_at: datetime


class PageSummary(BaseModel):
    """Lighter view used in lists (no rev_len, less verbose)."""
    page_id: int
    page_title: str
    domain: str
    is_bot: bool
    created_at: datetime
    user_text: Optional[str] = None


class UserPagesResponse(BaseModel):
    user_id: int
    count: int
    pages: list[PageSummary]


class DomainPagesResponse(BaseModel):
    domain: str
    hour_bucket: datetime
    count: int
    pages: list[PageSummary]


# ---------------------------------------------------------------------------
# C2 — Page lookup by id, by user, by domain+hour
# ---------------------------------------------------------------------------
@app.get("/api/v1/pages/{page_id}", response_model=PageDetail)
def get_page(
    page_id: int = Path(..., description="Wikipedia page numeric id"),
):
    """Returns details for one page. 404 if not found."""
    row = session.execute(
        "SELECT page_id, page_title, domain, user_id, user_text, "
        "is_bot, rev_len, created_at "
        "FROM pages_by_id WHERE page_id = %s",
        (page_id,),
    ).one()
    if row is None:
        raise HTTPException(status_code=404,
                            detail=f"page_id={page_id} not found in our window")
    return PageDetail(**row)


@app.get("/api/v1/users/{user_id}/pages", response_model=UserPagesResponse)
def get_user_pages(
    user_id: int = Path(..., description="Wikipedia user numeric id"),
    limit: int = Query(50, ge=1, le=500,
                       description="Max pages to return (most recent first)"),
):
    """
    Returns recent pages created by a user, newest first.

    Uses `pages_by_user` (PK = user_id, clustering by created_at DESC)
    so this is a single-partition lookup — very fast.
    """
    rows = list(session.execute(
        "SELECT page_id, page_title, domain, is_bot, created_at "
        "FROM pages_by_user WHERE user_id = %s LIMIT %s",
        (user_id, limit),
    ))
    if not rows:
        raise HTTPException(status_code=404,
                            detail=f"no pages found for user_id={user_id}")
    return UserPagesResponse(
        user_id=user_id,
        count=len(rows),
        pages=[PageSummary(**r) for r in rows],
    )


@app.get("/api/v1/domains/{domain}/pages", response_model=DomainPagesResponse)
def get_domain_pages(
    domain: str = Path(..., description="Wikipedia domain, e.g. en.wikipedia.org"),
    hour: Optional[str] = Query(
        None,
        description="UTC hour bucket as YYYY-MM-DDTHH (e.g. 2026-05-10T13). "
                    "Mutually exclusive with from/to. "
                    "Defaults to the current UTC hour if neither is given.",
    ),
    range_from: Optional[str] = Query(
        None,
        alias="from",
        description="Start of UTC time range, ISO format "
                    "(YYYY-MM-DDTHH:MM:SS or YYYY-MM-DDTHH:MM). "
                    "Use together with `to`.",
    ),
    range_to: Optional[str] = Query(
        None,
        alias="to",
        description="End of UTC time range (exclusive). Use together with `from`.",
    ),
    limit: int = Query(100, ge=1, le=500,
                       description="Max pages to return"),
):
    """
    Returns pages created in a domain.

    Two query modes:
    1. Single-hour mode (`hour=YYYY-MM-DDTHH`): one Cassandra partition.
    2. Range mode (`from=...&to=...`): fan-out across all hour partitions
       in the range, results merged and bounded by `limit`.

    Uses `pages_by_domain_time` (PK = (domain, hour_bucket)).
    """
    if (range_from is not None) ^ (range_to is not None):
        raise HTTPException(
            status_code=400,
            detail="`from` and `to` must be provided together",
        )
    range_mode = range_from is not None

    if range_mode and hour is not None:
        raise HTTPException(
            status_code=400,
            detail="cannot combine `hour` with `from`/`to`",
        )

    if range_mode:
        try:
            ts_from = _parse_iso_utc(range_from)
            ts_to = _parse_iso_utc(range_to)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

        if ts_to <= ts_from:
            raise HTTPException(
                status_code=400,
                detail="`to` must be greater than `from`",
            )


        bucket = ts_from.replace(minute=0, second=0, microsecond=0)
        end = ts_to.replace(minute=0, second=0, microsecond=0)
        hour_buckets = []
        while bucket <= end:
            hour_buckets.append(bucket)
            bucket += timedelta(hours=1)


        rows = []
        for hb in hour_buckets:
            chunk = list(session.execute(
                "SELECT page_id, page_title, domain, is_bot, user_text, "
                "created_at "
                "FROM pages_by_domain_time "
                "WHERE domain = %s AND hour_bucket = %s "
                "  AND created_at >= %s AND created_at < %s",
                (domain, hb, ts_from, ts_to),
            ))
            rows.extend(chunk)


        rows.sort(key=lambda r: r["created_at"], reverse=True)
        rows = rows[:limit]

        if not rows:
            raise HTTPException(
                status_code=404,
                detail=f"no pages found for domain={domain} "
                       f"between {ts_from.isoformat()} and {ts_to.isoformat()}",
            )

        return DomainPagesResponse(
            domain=domain,
            hour_bucket=hour_buckets[0],
            count=len(rows),
            pages=[PageSummary(**r) for r in rows],
        )


    if hour is None:
        target_hour = datetime.now(timezone.utc).replace(
            minute=0, second=0, microsecond=0)
    else:
        try:
            target_hour = datetime.strptime(hour, "%Y-%m-%dT%H").replace(
                tzinfo=timezone.utc)
        except ValueError:
            raise HTTPException(
                status_code=400,
                detail="invalid hour format; expected YYYY-MM-DDTHH",
            )

    rows = list(session.execute(
        "SELECT page_id, page_title, domain, is_bot, user_text, created_at "
        "FROM pages_by_domain_time "
        "WHERE domain = %s AND hour_bucket = %s LIMIT %s",
        (domain, target_hour, limit),
    ))
    if not rows:
        raise HTTPException(
            status_code=404,
            detail=f"no pages found for domain={domain} "
                   f"hour={target_hour.isoformat()}",
        )
    return DomainPagesResponse(
        domain=domain,
        hour_bucket=target_hour,
        count=len(rows),
        pages=[PageSummary(**r) for r in rows],
    )
def _parse_iso_utc(s: str) -> datetime:
    """
    Parse an ISO-like UTC timestamp. Accepts:
      YYYY-MM-DDTHH:MM:SS
      YYYY-MM-DDTHH:MM
      YYYY-MM-DDTHH:MM:SS.ffffff
      Trailing 'Z' is allowed.
    """
    s = s.strip()
    if s.endswith("Z"):
        s = s[:-1]
    formats = [
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M",
    ]
    for fmt in formats:
        try:
            return datetime.strptime(s, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    raise ValueError(
        f"invalid timestamp '{s}'; expected ISO-like "
        "YYYY-MM-DDTHH:MM[:SS[.ffffff]]"
    )

# ---------------------------------------------------------------------------
# C3 models
# ---------------------------------------------------------------------------
class Alert(BaseModel):
    alert_id: str
    alert_date: str  # YYYY-MM-DD
    alert_time: datetime
    alert_type: str
    severity: str
    domain: Optional[str] = None
    payload: dict


class AlertsListResponse(BaseModel):
    count: int
    filters: dict
    alerts: list[Alert]




# ---------------------------------------------------------------------------
# C3 — Active alerts feed
# ---------------------------------------------------------------------------
def _alert_date_str(d):
    """
    Cassandra returns DATE columns as cassandra.util.Date, not datetime.date.
    Both produce a YYYY-MM-DD string, but via different methods.
    """
    if hasattr(d, "isoformat"):
        return d.isoformat()
    return str(d)


@app.get("/api/v1/alerts", response_model=AlertsListResponse)
def list_alerts(
    minutes: int = Query(60, ge=1, le=1440,
                         description="Lookback window in minutes (1-1440)"),
    severity: Optional[str] = Query(
        None,
        description="Filter by severity: low, medium, or high",
    ),
    alert_type: Optional[str] = Query(
        None,
        description="Filter by alert_type, e.g. bot_dominance, suspicious_title",
    ),
    limit: int = Query(100, ge=1, le=500,
                       description="Max alerts to return"),
):
    """
    Returns recent alerts, newest first.

    Reads `alerts` table (PK = (alert_date, alert_time, alert_id)).
    Lookback window may span up to 24 hours; if it crosses UTC midnight,
    yesterday's partition is also queried.
    """
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(minutes=minutes)

    today = now.date()
    yesterday = (now - timedelta(days=1)).date()


    if cutoff.date() < today:
        partitions = [yesterday, today]
    else:
        partitions = [today]

 
    rows = []
    for d in partitions:
        chunk = list(session.execute(
            "SELECT alert_date, alert_time, alert_id, alert_type, "
            "severity, domain, payload "
            "FROM alerts WHERE alert_date = %s",
            (d,),
        ))
        rows.extend(chunk)


    rows = [r for r in rows
            if r["alert_time"].replace(tzinfo=timezone.utc) >= cutoff]


    if severity:
        rows = [r for r in rows if r["severity"] == severity]
    if alert_type:
        rows = [r for r in rows if r["alert_type"] == alert_type]


    rows.sort(key=lambda r: r["alert_time"], reverse=True)
    rows = rows[:limit]

    alerts = []
    for r in rows:
        try:
            payload = json.loads(r["payload"]) if r["payload"] else {}
        except (json.JSONDecodeError, TypeError):
            payload = {"_raw": r["payload"]}
        alerts.append(Alert(
            alert_id=str(r["alert_id"]),
            alert_date=_alert_date_str(r["alert_date"]),
            alert_time=r["alert_time"],
            alert_type=r["alert_type"],
            severity=r["severity"],
            domain=r["domain"],
            payload=payload,
        ))

    return AlertsListResponse(
        count=len(alerts),
        filters={
            "minutes": minutes,
            "severity": severity,
            "alert_type": alert_type,
            "limit": limit,
        },
        alerts=alerts,
    )


@app.get("/api/v1/alerts/{alert_id}", response_model=Alert)
def get_alert(
    alert_id: str = Path(..., description="UUID of the alert"),
    date: str = Query(
        ...,
        description="UTC date when the alert was created (YYYY-MM-DD). "
                    "Required because alerts are partitioned by date.",
    ),
):
    """
    Returns one alert by its UUID. The `date` query parameter is required
    so we can target a single Cassandra partition without a full scan.
    """
    try:
        target_date = datetime.strptime(date, "%Y-%m-%d").date()
    except ValueError:
        raise HTTPException(status_code=400,
                            detail="invalid date format; expected YYYY-MM-DD")

    try:
        target_uuid = uuid.UUID(alert_id)
    except ValueError:
        raise HTTPException(status_code=400,
                            detail="invalid alert_id; expected UUID format")

    rows = list(session.execute(
        "SELECT alert_date, alert_time, alert_id, alert_type, "
        "severity, domain, payload "
        "FROM alerts WHERE alert_date = %s AND alert_id = %s ALLOW FILTERING",
        (target_date, target_uuid),
    ))
    if not rows:
        raise HTTPException(
            status_code=404,
            detail=f"alert_id={alert_id} not found on {date}",
        )

    r = rows[0]
    try:
        payload = json.loads(r["payload"]) if r["payload"] else {}
    except (json.JSONDecodeError, TypeError):
        payload = {"_raw": r["payload"]}

    return Alert(
        alert_id=str(r["alert_id"]),
        alert_date=_alert_date_str(r["alert_date"]),
        alert_time=r["alert_time"],
        alert_type=r["alert_type"],
        severity=r["severity"],
        domain=r["domain"],
        payload=payload,
    )


# ---------------------------------------------------------------------------
# C4 / B2 models — editor profiles
# ---------------------------------------------------------------------------
class EditorProfile(BaseModel):
    user_id: int
    user_text: str
    is_bot: bool
    total_pages: int
    domains_count: int
    primary_domain: Optional[str] = None
    primary_domain_share: Optional[float] = None
    avg_seconds_between_pages: Optional[float] = None
    active_hours_utc: list[int] = Field(default_factory=list)
    last_calculated: Optional[datetime] = None


class TopEditorsResponse(BaseModel):
    count: int
    sort_by: str
    editors: list[EditorProfile]


# ---------------------------------------------------------------------------
# C4 — Editor profile lookup
# 5.6 — Top editors (B2 read API)
# ---------------------------------------------------------------------------
def _profile_from_row(r):
    """Convert a cassandra dict row into an EditorProfile model."""
    return EditorProfile(
        user_id=r["user_id"],
        user_text=r.get("user_text") or "",
        is_bot=bool(r.get("is_bot")),
        total_pages=r.get("total_pages") or 0,
        domains_count=r.get("domains_count") or 0,
        primary_domain=r.get("primary_domain"),
        primary_domain_share=r.get("primary_domain_share"),
        avg_seconds_between_pages=r.get("avg_seconds_between_pages"),
        active_hours_utc=list(r.get("active_hours_utc") or []),
        last_calculated=r.get("last_calculated"),
    )



@app.get("/api/v1/editors/top", response_model=TopEditorsResponse)
def top_editors(
    sort_by: str = Query(
        "total_pages",
        description="Field to sort by: 'total_pages' (default) or 'fastest_pace'",
        pattern="^(total_pages|fastest_pace)$",
    ),
    bot: Optional[bool] = Query(
        None,
        description="Filter by is_bot. Omit to include both bots and humans.",
    ),
    limit: int = Query(20, ge=1, le=200),
):
    """
    Returns top editors from the latest B2 snapshot.

    Sort modes:
        - 'total_pages': editors with most pages created (default)
        - 'fastest_pace': editors with smallest avg gap between pages
                          (useful for spotting bot-like behavior)

    The full table is small (typically <200 rows) so we do a full scan
    and sort/filter in Python.
    """
    rows = list(session.execute(
        "SELECT user_id, user_text, is_bot, total_pages, domains_count, "
        "primary_domain, primary_domain_share, avg_seconds_between_pages, "
        "active_hours_utc, last_calculated "
        "FROM editor_patterns"
    ))

    if bot is not None:
        rows = [r for r in rows if bool(r["is_bot"]) == bot]

    if sort_by == "total_pages":
        rows.sort(key=lambda r: r["total_pages"] or 0, reverse=True)
    elif sort_by == "fastest_pace":

        rows = [r for r in rows
                if r.get("avg_seconds_between_pages") is not None
                and (r.get("total_pages") or 0) >= 5]
        rows.sort(key=lambda r: r["avg_seconds_between_pages"])

    rows = rows[:limit]

    return TopEditorsResponse(
        count=len(rows),
        sort_by=sort_by,
        editors=[_profile_from_row(r) for r in rows],
    )


@app.get("/api/v1/editors/{user_id}", response_model=EditorProfile)
def get_editor(
    user_id: int = Path(..., description="Wikipedia numeric user_id"),
):
    """
    Returns one editor's behavioral profile from the latest B2 batch run.

    Profile includes total pages, domain breadth, primary domain share,
    average pace, active hours, and last calculation timestamp. Profile
    is computed daily by the editor_patterns batch job — small editors
    (<3 pages) are excluded by design.
    """
    row = session.execute(
        "SELECT user_id, user_text, is_bot, total_pages, domains_count, "
        "primary_domain, primary_domain_share, avg_seconds_between_pages, "
        "active_hours_utc, last_calculated "
        "FROM editor_patterns WHERE user_id = %s",
        (user_id,),
    ).one()
    if row is None:
        raise HTTPException(
            status_code=404,
            detail=f"no profile for user_id={user_id} "
                   f"(profile is computed for editors with >= 3 pages)",
        )
    return _profile_from_row(row)



# ---------------------------------------------------------------------------
# B1 read API models — hourly reports
# ---------------------------------------------------------------------------
class TopAuthor(BaseModel):
    user_text: str
    pages_count: int


class HourlyReport(BaseModel):
    domain: str
    hour_start: datetime
    pages_created: int
    bot_pages: int
    human_pages: int
    bot_percent: float
    unique_authors: int
    top_authors: list[TopAuthor] = Field(default_factory=list)


class DomainHistoryResponse(BaseModel):
    domain: str
    hours: list[HourlyReport]


class HourSnapshotResponse(BaseModel):
    hour_start: datetime
    count: int
    domains: list[HourlyReport]




# ---------------------------------------------------------------------------
# B1 read API — hourly reports
# ---------------------------------------------------------------------------
def _report_from_row(r):
    """Convert a cassandra row from hourly_reports into HourlyReport model."""
    raw_authors = r.get("top_authors") or []
    authors = []
    for entry in raw_authors:

        try:
            authors.append(TopAuthor(
                user_text=entry.get("user_text", ""),
                pages_count=int(entry.get("pages_count", 0)),
            ))
        except (ValueError, AttributeError):
            continue
    return HourlyReport(
        domain=r["domain"],
        hour_start=r["hour_start"],
        pages_created=r.get("pages_created") or 0,
        bot_pages=r.get("bot_pages") or 0,
        human_pages=r.get("human_pages") or 0,
        bot_percent=r.get("bot_percent") or 0.0,
        unique_authors=r.get("unique_authors") or 0,
        top_authors=authors,
    )



@app.get("/api/v1/reports/hourly", response_model=HourSnapshotResponse)
def hourly_snapshot(
    hour: str = Query(
        ...,
        description="UTC hour bucket as YYYY-MM-DDTHH (e.g. 2026-05-10T13).",
    ),
    limit: int = Query(50, ge=1, le=500,
                       description="Max domains to return"),
    sort_by_pages: bool = Query(
        True,
        description="If true, sort domains by pages_created descending.",
    ),
):
    """
    Returns one row per domain for a specific UTC hour, from the latest
    B1 batch run.

    Source: `hourly_reports` (PK = (domain, hour_start)). This endpoint
    scans all domains for the given hour using ALLOW FILTERING — fine for
    MVP scale (~50 domains per hour).
    """
    try:
        target_hour = datetime.strptime(hour, "%Y-%m-%dT%H").replace(
            tzinfo=timezone.utc)
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail="invalid hour format; expected YYYY-MM-DDTHH",
        )

    rows = list(session.execute(
        "SELECT domain, hour_start, pages_created, bot_pages, human_pages, "
        "bot_percent, unique_authors, top_authors "
        "FROM hourly_reports WHERE hour_start = %s ALLOW FILTERING",
        (target_hour,),
    ))

    if sort_by_pages:
        rows.sort(key=lambda r: r.get("pages_created") or 0, reverse=True)

    rows = rows[:limit]

    return HourSnapshotResponse(
        hour_start=target_hour,
        count=len(rows),
        domains=[_report_from_row(r) for r in rows],
    )



@app.get("/api/v1/reports/hourly/{domain}", response_model=DomainHistoryResponse)
def hourly_history(
    domain: str = Path(..., description="Wikipedia domain, e.g. en.wikipedia.org"),
    hours: int = Query(24, ge=1, le=168,
                       description="Max hours to return (most recent first)"),
):
    """
    Returns hourly history for a single domain, newest hour first.

    Source: `hourly_reports` (PK = (domain, hour_start) with clustering
    by hour_start DESC). This is a single-partition lookup — very fast
    even for many hours.
    """
    rows = list(session.execute(
        "SELECT domain, hour_start, pages_created, bot_pages, human_pages, "
        "bot_percent, unique_authors, top_authors "
        "FROM hourly_reports WHERE domain = %s LIMIT %s",
        (domain, hours),
    ))
    if not rows:
        raise HTTPException(
            status_code=404,
            detail=f"no hourly report rows for domain={domain}",
        )
    return DomainHistoryResponse(
        domain=domain,
        hours=[_report_from_row(r) for r in rows],
    )

# ---------------------------------------------------------------------------
# A3 read API — language activity history with trend
# ---------------------------------------------------------------------------
class LanguageActivityBucket(BaseModel):
    minute_bucket: datetime
    pages_created: int
    unique_authors: int
    avg_title_length: Optional[float] = None
    delta_pages: int = 0
    trend: str


class LanguageActivityResponse(BaseModel):
    domain: str
    window_minutes: int
    buckets: list[LanguageActivityBucket]


@app.get("/api/v1/language-activity/{domain}",
         response_model=LanguageActivityResponse)
def language_activity_history(
    domain: str = Path(..., description="Wikipedia domain, e.g. en.wikipedia.org"),
    minutes: int = Query(15, ge=2, le=120,
                         description="Lookback window in minutes (2-120)"),
):
    """
    Returns 1-minute language activity history for a domain, oldest first,
    with a `trend` field comparing each bucket to the previous one.

    Source: `language_activity` table (PK = (domain, minute_bucket)).
    """
    cutoff = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    
    rows = list(session.execute(
        "SELECT minute_bucket, pages_created, unique_authors, avg_title_length "
        "FROM language_activity WHERE domain = %s",
        (domain,),
    ))
    if not rows:
        raise HTTPException(
            status_code=404,
            detail=f"no activity data for domain={domain}",
        )


    recent = [r for r in rows
              if r["minute_bucket"].replace(tzinfo=timezone.utc) >= cutoff]
    recent.sort(key=lambda r: r["minute_bucket"])
    
    if not recent:
        raise HTTPException(
            status_code=404,
            detail=f"no activity for domain={domain} in the last {minutes} minutes",
        )


    buckets = []
    prev_count: Optional[int] = None
    for r in recent:
        cur = r["pages_created"] or 0
        if prev_count is None:
            delta = 0
            trend = "flat"
        else:
            delta = cur - prev_count
            if delta > 0:
                trend = "up"
            elif delta < 0:
                trend = "down"
            else:
                trend = "flat"
        prev_count = cur
        buckets.append(LanguageActivityBucket(
            minute_bucket=r["minute_bucket"],
            pages_created=cur,
            unique_authors=r["unique_authors"] or 0,
            avg_title_length=r.get("avg_title_length"),
            delta_pages=delta,
            trend=trend,
        ))

    return LanguageActivityResponse(
        domain=domain,
        window_minutes=minutes,
        buckets=buckets,
    )


# ---------------------------------------------------------------------------
# C1 — Domain list with last-hour statistics
# ---------------------------------------------------------------------------
class DomainStats(BaseModel):
    domain: str
    pages_last_hour: int
    unique_authors: int
    avg_title_length: Optional[float] = None


class DomainListResponse(BaseModel):
    count: int
    generated_at: datetime
    domains: list[DomainStats]


@app.get("/api/v1/domains", response_model=DomainListResponse)
def list_domains(
    sort: str = Query(
        "pages",
        description="Sort by 'pages' (descending) or 'name' (alphabetical)",
        pattern="^(pages|name)$",
    ),
):
    """
    Returns all domains observed in the last hour, with basic statistics
    aggregated from per-minute buckets.

    Source: `language_activity` (1-min buckets from streaming job A3).
    Aggregation is Python-side over the last 60 minutes of buckets.
    """
    cutoff = datetime.now(timezone.utc) - timedelta(minutes=60)

    rows = list(session.execute(
        "SELECT domain, minute_bucket, pages_created, unique_authors, "
        "avg_title_length FROM language_activity"
    ))

    recent = [r for r in rows
              if r["minute_bucket"].replace(tzinfo=timezone.utc) >= cutoff]


    by_domain: dict[str, dict] = {}
    for r in recent:
        d = r["domain"]
        if d not in by_domain:
            by_domain[d] = {
                "pages_last_hour": 0,
                "unique_authors_max": 0,
                "title_lengths": [],
            }
        by_domain[d]["pages_last_hour"] += r["pages_created"] or 0

        by_domain[d]["unique_authors_max"] = max(
            by_domain[d]["unique_authors_max"],
            r["unique_authors"] or 0,
        )
        if r.get("avg_title_length") is not None:
            by_domain[d]["title_lengths"].append(r["avg_title_length"])


    items = []
    for d, stats in by_domain.items():
        avg_len = (
            sum(stats["title_lengths"]) / len(stats["title_lengths"])
            if stats["title_lengths"] else None
        )
        items.append(DomainStats(
            domain=d,
            pages_last_hour=stats["pages_last_hour"],
            unique_authors=stats["unique_authors_max"],
            avg_title_length=avg_len,
        ))


    if sort == "name":
        items.sort(key=lambda x: x.domain)
    else:
        items.sort(key=lambda x: x.pages_last_hour, reverse=True)

    return DomainListResponse(
        count=len(items),
        generated_at=datetime.now(timezone.utc),
        domains=items,
    )

