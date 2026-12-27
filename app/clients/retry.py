import random
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime


def parse_retry_after(header_value: str | None) -> float | None:
    """Parse HTTP Retry-After header (seconds or HTTP-date) into a non-negative delay."""
    if not header_value:
        return None
    raw = header_value.strip()
    try:
        seconds = float(raw)
        return max(0.0, seconds)
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        delta = (dt - datetime.now(timezone.utc)).total_seconds()
        return max(0.0, delta)
    except (TypeError, ValueError):
        return None


def compute_backoff_seconds(
    base_delay: float,
    attempt: int,
    *,
    retry_after: float | None = None,
    max_delay: float = 30.0,
) -> float:
    """Compute exponential backoff with jitter, respecting Retry-After when larger."""
    if base_delay <= 0 and retry_after is None:
        return 0.0
    exp_delay = base_delay * (2 ** (attempt - 1)) if base_delay > 0 else 0.0
    jitter = random.uniform(0.0, exp_delay * 0.25) if exp_delay > 0 else 0.0
    computed = exp_delay + jitter
    if retry_after is not None:
        computed = max(computed, retry_after)
    return min(computed, max_delay)
