"""Render the public pages: a dashboard and a data-quality report.

The pages are plain HTML with inline CSS and SVG, written from the warehouse
at the end of each run. No JavaScript framework and no build step.
"""

from __future__ import annotations

import html
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from ghaw.quality import FAIL, PASS, WARN, CheckResult, overall, run_checks
from ghaw.stream import LIVE_SOURCE, LIVE_TOPIC_PREFIX

REPOSITORY_URL = "https://github.com/ctibenkana/gh-activity-warehouse"

_CSS = """
:root { color-scheme: light dark;
  --plane:#f9f9f9; --surface:#ffffff; --ink:#191919; --ink-2:#666666; --grid:#e7e7e7;
  --axis:#c2c2c2; --border:rgba(11,11,11,0.10); --series:#257de0;
  --good:#0aac23; --warning:#fbb315; --critical:#dc3c3d; }
@media (prefers-color-scheme: dark) { :root {
  --plane:#0b0b0b; --surface:#191919; --ink:#efefef; --ink-2:#9c9c9c; --grid:#303030;
  --axis:#474747; --border:rgba(255,255,255,0.10); --series:#338ced; } }
* { box-sizing: border-box; }
body { margin:0; background:var(--plane); color:var(--ink);
  font:15px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif; }
main { max-width:980px; margin:0 auto; padding:28px 20px 56px; }
a { color:inherit; }
nav { display:flex; gap:18px; margin-bottom:22px; font-size:14px; }
nav a { text-decoration:none; color:var(--ink-2); padding-bottom:3px; }
nav a[aria-current] { color:var(--ink); border-bottom:2px solid var(--ink); }
h1 { font-size:26px; line-height:1.2; margin:0 0 6px; }
h2 { font-size:16px; margin:0 0 2px; }
.sub { color:var(--ink-2); margin:0 0 14px; font-size:14px; }
.note { background:var(--surface); border:1px solid var(--border); border-radius:8px;
  padding:12px 14px; margin:18px 0; font-size:14px; }
.tiles { display:grid; grid-template-columns:repeat(auto-fit,minmax(170px,1fr)); gap:12px;
  margin:18px 0; }
.tile, .card { background:var(--surface); border:1px solid var(--border); border-radius:8px; }
.tile { padding:14px 16px; }
.tile .label { color:var(--ink-2); font-size:13px; }
.tile .value { font-size:28px; font-weight:600; line-height:1.25; }
.tile .hint { color:var(--ink-2); font-size:12px; }
.card { padding:18px 18px 14px; margin:14px 0; }
svg { display:block; width:100%; height:auto; }
svg text { fill:var(--ink-2); font-size:12px; font-variant-numeric:tabular-nums; }
svg .value { fill:var(--ink); }
.bar { fill:var(--series); }
.hbars { display:grid; grid-template-columns:minmax(120px,max-content) 1fr; gap:7px 12px;
  align-items:center; font-size:14px; }
.hbars .name { overflow-wrap:anywhere; }
.hbars .track { display:flex; align-items:center; gap:8px; min-width:0; }
.hbars .fill { height:16px; background:var(--series); border-radius:0 4px 4px 0; min-width:2px; }
.hbars .num { font-variant-numeric:tabular-nums; }
details { margin-top:12px; font-size:14px; }
summary { color:var(--ink-2); cursor:pointer; }
.scroll { overflow-x:auto; }
table { border-collapse:collapse; width:100%; margin-top:8px; font-size:14px; }
th, td { text-align:left; padding:6px 10px 6px 0; border-bottom:1px solid var(--grid);
  vertical-align:top; }
th { color:var(--ink-2); font-weight:500; }
td.n, th.n { text-align:right; font-variant-numeric:tabular-nums; padding-right:14px; }
.status { display:inline-flex; align-items:center; gap:6px; white-space:nowrap; }
.dot { width:18px; height:18px; border-radius:50%; display:inline-grid; place-items:center;
  color:#fff; font-size:12px; font-weight:700; }
.dot.pass { background:var(--good); } .dot.fail { background:var(--critical); }
.dot.warn { background:var(--warning); color:#0b0b0b; }
[data-tip] { cursor:default; outline-offset:2px; }
#tip { position:fixed; pointer-events:none; background:var(--ink); color:var(--surface);
  padding:5px 8px; border-radius:6px; font-size:12px; display:none; z-index:5;
  max-width:260px; }
footer { color:var(--ink-2); font-size:13px; margin-top:28px; }
"""

_SCRIPT = """
const tip = document.getElementById('tip');
function show(el, x, y) { tip.textContent = el.dataset.tip; tip.style.display = 'block';
  const w = tip.offsetWidth; tip.style.left = Math.min(x + 12, innerWidth - w - 8) + 'px';
  tip.style.top = (y + 14) + 'px'; }
document.querySelectorAll('[data-tip]').forEach(el => {
  el.addEventListener('mousemove', e => show(el, e.clientX, e.clientY));
  el.addEventListener('mouseleave', () => tip.style.display = 'none');
  el.addEventListener('focus', () => { const r = el.getBoundingClientRect(); show(el, r.left, r.bottom); });
  el.addEventListener('blur', () => tip.style.display = 'none');
});
"""

_STATUS_LABEL = {PASS: "Passed", WARN: "Warning", FAIL: "Failed"}
_STATUS_ICON = {PASS: "✓", WARN: "!", FAIL: "×"}


def _e(value: object) -> str:
    return html.escape(str(value), quote=True)


def _compact(number: float) -> str:
    if number >= 1_000_000:
        return f"{number / 1_000_000:.1f}M"
    if number >= 10_000:
        return f"{number / 1000:.0f}K"
    return f"{number:,.0f}"


def _page(title: str, current: str, body: str, generated_at: datetime) -> str:
    def link(href: str, label: str) -> str:
        mark = ' aria-current="page"' if href == current else ""
        return f'<a href="{href}"{mark}>{label}</a>'

    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{_e(title)}</title>
<style>{_CSS}</style>
</head>
<body>
<main>
<nav>{link("index.html", "Dashboard")}{link("quality.html", "Data quality")}
<a href="{REPOSITORY_URL}">Source on GitHub</a></nav>
{body}
<footer>Generated {generated_at:%Y-%m-%d %H:%M} UTC by the daily run.
Data from <a href="https://www.gharchive.org/">GH Archive</a> (CC-BY-4.0).</footer>
</main>
<div id="tip" role="status"></div>
<script>{_SCRIPT}</script>
</body>
</html>
"""


def _table(headers: list[tuple[str, bool]], rows: list[list[object]]) -> str:
    """`headers` is (label, is_numeric). Numbers are right-aligned."""
    head = "".join(
        f'<th class="{"n" if numeric else ""}">{_e(label)}</th>' for label, numeric in headers
    )
    body = ""
    for row in rows:
        cells = ""
        for (_, numeric), value in zip(headers, row, strict=True):
            text = f"{value:,}" if numeric and isinstance(value, int) else str(value)
            cells += f'<td class="{"n" if numeric else ""}">{_e(text)}</td>'
        body += f"<tr>{cells}</tr>"
    return f'<div class="scroll"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>'


def _nice_ceiling(value: float) -> float:
    if value <= 0:
        return 1.0
    magnitude = 10 ** (len(str(int(value))) - 1)
    for step in (1, 2, 2.5, 5, 10):
        if value <= step * magnitude:
            return float(step * magnitude)
    return float(10 * magnitude)


def column_chart(points: list[tuple[str, int]], unit: str) -> str:
    """Columns from a single baseline; one series, so no legend."""
    width, height, left, right, top, bottom = 920, 260, 52, 16, 22, 30
    plot_w, plot_h = width - left - right, height - top - bottom
    ceiling = _nice_ceiling(max((value for _, value in points), default=0))
    slot = plot_w / max(len(points), 1)
    bar_w = min(24.0, slot - 2)
    parts = [f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="{_e(unit)} per day">']
    for fraction in (0, 0.25, 0.5, 0.75, 1):
        y = top + plot_h * (1 - fraction)
        colour = "var(--axis)" if fraction == 0 else "var(--grid)"
        parts.append(
            f'<line x1="{left}" x2="{width - right}" y1="{y:.1f}" y2="{y:.1f}" stroke="{colour}"/>'
        )
        parts.append(
            f'<text x="{left - 8}" y="{y + 4:.1f}" text-anchor="end">{_compact(ceiling * fraction)}</text>'
        )
    label_every = max(1, round(len(points) / 8))
    for index, (label, value) in enumerate(points):
        x = left + slot * index + (slot - bar_w) / 2
        bar_h = plot_h * value / ceiling
        y = top + plot_h - bar_h
        radius = min(4.0, bar_h, bar_w / 2)
        path = (
            f"M{x:.1f},{top + plot_h:.1f} V{y + radius:.1f} Q{x:.1f},{y:.1f} {x + radius:.1f},{y:.1f} "
            f"H{x + bar_w - radius:.1f} Q{x + bar_w:.1f},{y:.1f} {x + bar_w:.1f},{y + radius:.1f} "
            f"V{top + plot_h:.1f} Z"
        )
        tip = f"{label}: {value:,} {unit}"
        # The hit area is the whole slot, so thin columns are still easy to hover.
        parts.append(
            f'<g tabindex="0" data-tip="{_e(tip)}"><rect x="{left + slot * index:.1f}" y="{top}" '
            f'width="{slot:.1f}" height="{plot_h}" fill="transparent"/><path class="bar" d="{path}"/></g>'
        )
        centre = x + bar_w / 2
        if index % label_every == 0 or index == len(points) - 1:
            parts.append(
                f'<text x="{centre:.1f}" y="{height - 9}" text-anchor="middle">{_e(label[5:])}</text>'
            )
        if index == len(points) - 1:
            parts.append(
                f'<text class="value" x="{centre:.1f}" y="{y - 6:.1f}" text-anchor="middle">{_compact(value)}</text>'
            )
    parts.append("</svg>")
    return "".join(parts)


def bar_list(rows: Sequence[tuple[str, int, str | None]], unit: str) -> str:
    """Horizontal bars with the value at the tip. `rows` is (name, value, link or None)."""
    largest = max((value for _, value, _ in rows), default=0) or 1
    out = ['<div class="hbars">']
    for name, value, link in rows:
        label = f'<a href="{_e(link)}">{_e(name)}</a>' if link else _e(name)
        share = 100 * value / largest
        out.append(
            f'<div class="name">{label}</div><div class="track" tabindex="0" '
            f'data-tip="{_e(name)}: {value:,} {_e(unit)}"><div class="fill" style="width:{share:.1f}%"></div>'
            f'<span class="num">{value:,}</span></div>'
        )
    out.append("</div>")
    return "".join(out)


@dataclass(frozen=True)
class DashboardData:
    days: list[tuple[str, int]]
    latest_day: str | None
    events: int
    repositories: int
    accounts: int
    bot_events: int
    event_types: list[tuple[str, int]]
    week_start: str | None
    trending: list[tuple[str, int]]


def load_dashboard(connection: duckdb.DuckDBPyConnection) -> DashboardData:
    # Only days with all 24 hours loaded are shown, so a day in progress never
    # looks like a quiet day.
    days = [
        (str(day), int(count))
        for day, count in connection.execute(
            """
            WITH complete_days AS (
                SELECT CAST(source_hour AT TIME ZONE 'UTC' AS DATE) AS day
                FROM raw.load_log GROUP BY 1 HAVING count(DISTINCT source_hour) = 24
            )
            SELECT CAST(date_key AS VARCHAR), count(*) FROM marts.fact_events
            WHERE date_key IN (SELECT day FROM complete_days)
            GROUP BY 1 ORDER BY 1 DESC LIMIT 30
            """
        ).fetchall()
    ][::-1]
    latest_day = days[-1][0] if days else None
    tiles = connection.execute(
        "SELECT count(*), count(DISTINCT repo_id), count(DISTINCT actor_id), "
        "count(*) FILTER (WHERE is_bot_actor) FROM marts.fact_events "
        "WHERE CAST(date_key AS VARCHAR) = ?",
        [latest_day],
    ).fetchone()
    assert tiles is not None
    event_types = connection.execute(
        "SELECT event_type, count(*) FROM marts.fact_events WHERE CAST(date_key AS VARCHAR) = ? "
        "GROUP BY 1 ORDER BY 2 DESC, 1",
        [latest_day],
    ).fetchall()
    week = connection.execute(
        "SELECT CAST(max(week_start) AS VARCHAR) FROM marts.trending_repositories"
    ).fetchone()
    week_start = week[0] if week else None
    trending = connection.execute(
        "SELECT repo_name, stars FROM marts.trending_repositories "
        "WHERE CAST(week_start AS VARCHAR) = ? ORDER BY star_rank LIMIT 10",
        [week_start],
    ).fetchall()
    return DashboardData(
        days=days,
        latest_day=latest_day,
        events=int(tiles[0]),
        repositories=int(tiles[1]),
        accounts=int(tiles[2]),
        bot_events=int(tiles[3]),
        event_types=[(str(name), int(count)) for name, count in event_types],
        week_start=week_start,
        trending=[(str(name), int(stars)) for name, stars in trending],
    )


def render_dashboard(data: DashboardData, generated_at: datetime) -> str:
    if data.latest_day is None:
        body = (
            "<h1>Public GitHub activity</h1><p class='sub'>No complete day has been loaded yet.</p>"
        )
        return _page("Public GitHub activity", "index.html", body, generated_at)
    bot_share = data.bot_events / data.events if data.events else 0.0

    def tile(label: str, value: str, hint: str) -> str:
        return (
            f'<div class="tile"><div class="label">{_e(label)}</div>'
            f'<div class="value">{_e(value)}</div><div class="hint">{_e(hint)}</div></div>'
        )

    types = [(name.removesuffix("Event"), count, None) for name, count in data.event_types]
    trending = [(name, stars, f"https://github.com/{name}") for name, stars in data.trending]
    body = f"""
<h1>Public GitHub activity</h1>
<p class="sub">From the GH Archive feed, loaded daily. Latest complete day: {_e(data.latest_day)} (UTC).</p>
<div class="note"><strong>Read these numbers as a sample.</strong> GH Archive now carries a small
part of public GitHub activity: hourly files are about a thirtieth of their 2025 size, and push
events are missing from most hours. The figures describe this feed, not all of GitHub.</div>
<div class="tiles">
{tile("Events", _compact(data.events), f"on {data.latest_day}")}
{tile("Repositories with activity", _compact(data.repositories), f"on {data.latest_day}")}
{tile("Accounts active", _compact(data.accounts), f"on {data.latest_day}")}
{tile("Events from bots", f"{bot_share:.0%}", "login ends in [bot] or is a known bot")}
</div>
<section class="card">
<h2>Events per day</h2>
<p class="sub">All event types, complete days only, up to the last 30.</p>
{column_chart(data.days, "events")}
<details><summary>Show as table</summary>
{_table([("Day", False), ("Events", True)], [[day, count] for day, count in data.days])}</details>
</section>
<section class="card">
<h2>What happened on {_e(data.latest_day)}</h2>
<p class="sub">Events by type.</p>
{bar_list(types, "events")}
</section>
<section class="card">
<h2>Most starred repositories</h2>
<p class="sub">Stars gained in the week starting {_e(data.week_start)}, top ten. Names are current.</p>
{bar_list(trending, "stars") if trending else "<p class='sub'>No stars recorded this week.</p>"}
</section>
"""
    return _page("Public GitHub activity", "index.html", body, generated_at)


@dataclass(frozen=True)
class QualityData:
    checks: list[CheckResult]
    days: list[list[object]]
    quarantine_reasons: list[list[object]]
    drift: list[list[object]]
    stream_runs: list[list[object]] = field(default_factory=list)
    # (live events created in hours the batch layer holds, of those also in the batch layer)
    stream_overlap: tuple[int, int] = (0, 0)


def load_streaming(
    connection: duckdb.DuckDBPyConnection,
) -> tuple[list[list[object]], tuple[int, int]]:
    """The last streaming sessions, and how far the live feed and the archive agree."""
    has_runs = connection.execute(
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema = 'stream' AND table_name = 'consumer_runs'"
    ).fetchone()
    if not has_runs or not has_runs[0]:
        return [], (0, 0)
    runs = connection.execute(
        """
        SELECT strftime(runs.finished_at AT TIME ZONE 'UTC', '%Y-%m-%d %H:%M'),
               runs.messages, runs.events_inserted, runs.duplicates, runs.dead_letters,
               runs.messages_waiting,
               coalesce(CAST(timing.kafka_seconds AS VARCHAR), ''),
               coalesce(CAST(timing.github_minutes AS VARCHAR), '')
        FROM stream.consumer_runs AS runs
        LEFT JOIN (
            SELECT kafka_topic,
                   round(median(epoch(consumed_at - produced_at)), 1) AS kafka_seconds,
                   round(median(epoch(consumed_at - created_at)) / 60, 1) AS github_minutes
            FROM stream.events GROUP BY kafka_topic
        ) AS timing ON timing.kafka_topic = runs.kafka_topic
        WHERE runs.kafka_topic LIKE ?
        ORDER BY runs.finished_at DESC LIMIT 10
        """,
        [f"{LIVE_TOPIC_PREFIX}%"],
    ).fetchall()
    overlap = connection.execute(
        """
        WITH live AS (
            SELECT event_id FROM stream.events
            WHERE source = ?
              AND date_trunc('hour', created_at) IN (SELECT source_hour FROM raw.load_log)
        )
        SELECT count(*),
               count(*) FILTER (WHERE event_id IN (SELECT event_id FROM raw.events))
        FROM live
        """,
        [LIVE_SOURCE],
    ).fetchone()
    return [list(row) for row in runs], (int(overlap[0]), int(overlap[1])) if overlap else (0, 0)


def load_quality(
    connection: duckdb.DuckDBPyConnection, now: datetime, dbt_run_results: Path | None
) -> QualityData:
    days = connection.execute(
        """
        SELECT CAST(CAST(source_hour AT TIME ZONE 'UTC' AS DATE) AS VARCHAR), count(*),
               CAST(sum(lines_read) AS BIGINT), CAST(sum(events_loaded) AS BIGINT),
               CAST(sum(lines_quarantined) AS BIGINT), CAST(sum(duplicates_dropped) AS BIGINT)
        FROM raw.load_log GROUP BY 1 ORDER BY 1 DESC LIMIT 14
        """
    ).fetchall()
    reasons = connection.execute(
        "SELECT reason, count(*) FROM raw.quarantine GROUP BY 1 ORDER BY 2 DESC, 1"
    ).fetchall()
    drift = connection.execute(
        """
        SELECT kind, coalesce(event_type, ''), coalesce(field, ''),
               CAST(sum(occurrences) AS BIGINT),
               strftime(min(source_hour) AT TIME ZONE 'UTC', '%Y-%m-%d %H:00')
        FROM raw.schema_drift GROUP BY 1, 2, 3 ORDER BY 5, 1, 2, 3
        """
    ).fetchall()
    stream_runs, stream_overlap = load_streaming(connection)
    return QualityData(
        stream_runs=stream_runs,
        stream_overlap=stream_overlap,
        checks=run_checks(connection, now=now, dbt_run_results=dbt_run_results),
        days=[list(row) for row in days],
        quarantine_reasons=[list(row) for row in reasons],
        drift=[list(row) for row in drift],
    )


def _status(status: str) -> str:
    return (
        f'<span class="status"><span class="dot {status}" aria-hidden="true">'
        f"{_STATUS_ICON[status]}</span>{_STATUS_LABEL[status]}</span>"
    )


def render_quality(data: QualityData, generated_at: datetime) -> str:
    result = overall(data.checks)
    failed = sum(check.status == FAIL for check in data.checks)
    warned = sum(check.status == WARN for check in data.checks)
    headline = {
        PASS: f"All {len(data.checks)} checks passed",
        WARN: f"{warned} of {len(data.checks)} checks need a look",
        FAIL: f"{failed} of {len(data.checks)} checks failed",
    }[result]
    check_rows = "".join(
        f"<tr><td>{_e(check.name)}</td><td>{_status(check.status)}</td><td>{_e(check.detail)}</td></tr>"
        for check in data.checks
    )
    reasons = (
        _table([("Reason", False), ("Lines", True)], data.quarantine_reasons)
        if data.quarantine_reasons
        else "<p class='sub'>Nothing is in quarantine.</p>"
    )
    drift = (
        _table(
            [
                ("Kind", False),
                ("Event type", False),
                ("Field", False),
                ("Events", True),
                ("First seen (UTC)", False),
            ],
            data.drift,
        )
        if data.drift
        else "<p class='sub'>Nothing beyond the baseline.</p>"
    )
    streaming = ""
    if data.stream_runs:
        compared, shared = data.stream_overlap
        overlap = (
            f"<p class='sub'>Of {compared:,} live events created in hours the batch layer has "
            f"loaded and still keeps, {shared:,} ({shared / compared:.0%}) are also in the "
            "GH Archive files. Both sources are samples of public activity, "
            "so a low share is expected.</p>"
            if compared
            else "<p class='sub'>No live event is from an hour the batch layer has loaded yet, "
            "so the two sources cannot be compared.</p>"
        )
        streaming = f"""
<section class="card">
<h2>Streaming sessions</h2>
<p class="sub">A few minutes of GitHub's live public feed, sent through Kafka into the warehouse.
Not continuous: each session starts its own broker. Last 10 sessions.
Event age is the time from an event happening to its reaching the warehouse; almost all of it is
the delay before GitHub publishes the event to its feed.</p>
{_table([("Finished (UTC)", False), ("Messages", True), ("Events stored", True), ("Duplicates", True), ("Dead letters", True), ("Left unread", True), ("Kafka to warehouse, median s", True), ("Event age on arrival, median min", True)], data.stream_runs)}
{overlap}
</section>
"""
    body = f"""
<h1>Data quality</h1>
<p class="sub">What the pipeline checked on its last run, including when the answer is bad.</p>
<div class="tiles"><div class="tile"><div class="label">Last run</div>
<div class="value">{_status(result)}</div><div class="hint">{_e(headline)}</div></div></div>
<section class="card">
<h2>Checks</h2>
<div class="scroll"><table><thead><tr><th>Check</th><th>Result</th><th>Detail</th></tr></thead>
<tbody>{check_rows}</tbody></table></div>
</section>
<section class="card">
<h2>Loads by day</h2>
<p class="sub">Every line read is loaded, quarantined, or dropped as a duplicate. Last 14 days.</p>
{_table([("Day (UTC)", False), ("Hours", True), ("Lines read", True), ("Loaded", True), ("Quarantined", True), ("Duplicates", True)], data.days)}
</section>
<section class="card">
<h2>Quarantine</h2>
<p class="sub">Lines that could not be used, by reason, for the raw data currently kept.</p>
{reasons}
</section>
<section class="card">
<h2>Schema drift</h2>
<p class="sub">Event types and fields the source sent that are not in the reviewed baseline.</p>
{drift}
</section>
{streaming}"""
    return _page("Data quality", "quality.html", body, generated_at)


def publish(
    database: str, out_dir: Path, *, dbt_run_results: Path | None, now: datetime | None = None
) -> list[CheckResult]:
    """Write index.html and quality.html into `out_dir`; return the check results."""
    moment = now or datetime.now(UTC)
    connection = duckdb.connect(database, read_only=True)
    try:
        connection.execute("SET TimeZone = 'UTC'")
        quality = load_quality(connection, moment, dbt_run_results)
        has_marts = connection.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = 'marts' AND table_name = 'fact_events'"
        ).fetchone()
        if has_marts and has_marts[0]:
            dashboard = load_dashboard(connection)
        else:
            dashboard = DashboardData([], None, 0, 0, 0, 0, [], None, [])
    finally:
        connection.close()
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "index.html").write_text(render_dashboard(dashboard, moment), encoding="utf-8")
    (out_dir / "quality.html").write_text(render_quality(quality, moment), encoding="utf-8")
    return quality.checks
