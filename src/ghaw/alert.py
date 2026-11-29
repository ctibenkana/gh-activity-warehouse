"""Tell a person when a run or a check needs attention (Discord webhook)."""

from __future__ import annotations

import json
import urllib.request

from ghaw.quality import FAIL, PASS, WARN, CheckResult

_MARK = {FAIL: "FAILED", WARN: "WARNING"}
DISCORD_LIMIT = 2000


def build_message(
    checks: list[CheckResult], *, run_failed: bool, run_url: str | None
) -> str | None:
    """The alert text, or None when there is nothing worth interrupting anyone for."""
    problems = [check for check in checks if check.status != PASS]
    if not run_failed and not problems:
        return None
    failed = any(check.status == FAIL for check in problems)
    if run_failed:
        headline = "gh-activity-warehouse: the daily run FAILED"
    elif failed:
        headline = "gh-activity-warehouse: a data-quality check FAILED"
    else:
        headline = "gh-activity-warehouse: data-quality warning"
    lines = [headline]
    lines += [f"- {_MARK[check.status]} {check.name}: {check.detail}" for check in problems]
    if run_failed and not problems:
        lines.append("- All data-quality checks passed; a pipeline step failed. See the run log.")
    if run_url:
        lines.append(f"Run: {run_url}")
    return "\n".join(lines)[:DISCORD_LIMIT]


def send_discord(webhook_url: str, message: str, *, timeout_seconds: float = 20.0) -> None:
    if not webhook_url.startswith("https://"):
        raise ValueError("the webhook URL must start with https://")
    request = urllib.request.Request(  # noqa: S310 (scheme checked above)
        webhook_url,
        data=json.dumps({"content": message}).encode("utf-8"),
        headers={"Content-Type": "application/json", "User-Agent": "gh-activity-warehouse"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=timeout_seconds) as response:  # noqa: S310
        response.read()
