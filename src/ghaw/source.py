"""Download one hourly file from GH Archive."""

from __future__ import annotations

import shutil
import time
import urllib.error
import urllib.request
from pathlib import Path

from ghaw.hours import ArchiveHour

BASE_URL = "https://data.gharchive.org"
_USER_AGENT = "gh-activity-warehouse"
_RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class HourNotPublishedError(Exception):
    """GH Archive has no file for this hour (yet)."""


def url_for(hour: ArchiveHour, base_url: str = BASE_URL) -> str:
    return f"{base_url}/{hour.name}.json.gz"


def download_hour(
    hour: ArchiveHour,
    directory: Path,
    *,
    base_url: str = BASE_URL,
    attempts: int = 4,
    timeout_seconds: float = 60.0,
    backoff_seconds: float = 2.0,
) -> Path:
    """Fetch the hour's file into `directory` and return its path.

    The file is written under a temporary name and renamed only when complete,
    so a half-downloaded file can never be mistaken for a whole one.
    """
    if not base_url.startswith(("https://", "http://")):
        raise ValueError(f"base_url must be http(s): {base_url!r}")
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"{hour.name}.json.gz"
    partial = target.with_suffix(".part")
    request = urllib.request.Request(url_for(hour, base_url), headers={"User-Agent": _USER_AGENT})  # noqa: S310

    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            with (
                urllib.request.urlopen(request, timeout=timeout_seconds) as response,  # noqa: S310
                partial.open("wb") as out,
            ):
                shutil.copyfileobj(response, out)
            partial.replace(target)
            return target
        except urllib.error.HTTPError as error:
            if error.code == 404:
                raise HourNotPublishedError(f"GH Archive has no file for {hour}") from error
            if error.code not in _RETRYABLE_STATUS:
                raise
            last_error = error
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            last_error = error
        finally:
            partial.unlink(missing_ok=True)
        if attempt < attempts:
            time.sleep(backoff_seconds * 2 ** (attempt - 1))
    raise RuntimeError(f"could not download {hour} after {attempts} attempts") from last_error
