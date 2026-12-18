"""HTTP session shared by both sources.

BLS blocks robots without contact info (https://www.bls.gov/bls/pss.htm), so every request
carries the `bls_user_agent` bundle variable as its User-Agent (D2d). Transient errors
(429 and 5xx) retry with exponential backoff and honour Retry-After.
"""
from __future__ import annotations

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

RETRY_STATUSES = (429, 500, 502, 503, 504)


def build_session(user_agent: str, total_retries: int = 5, backoff_factor: float = 1.0) -> requests.Session:
    """Return a requests.Session with the contact User-Agent and retry policy mounted."""
    if not user_agent or "@" not in user_agent:
        raise ValueError("user_agent must include contact info (an email address) per BLS policy")
    retry = Retry(
        total=total_retries,
        backoff_factor=backoff_factor,
        status_forcelist=RETRY_STATUSES,
        allowed_methods=("GET", "HEAD"),
        respect_retry_after_header=True,
    )
    session = requests.Session()
    session.headers["User-Agent"] = user_agent
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session
