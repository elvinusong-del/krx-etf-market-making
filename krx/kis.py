"""Minimal KIS Open API client: credentials, approval key, access token, REST GET.

Follows the official sample code (koreainvestment/open-trading-api, examples_user/kis_auth.py).
Credentials come only from environment variables; nothing secret is written to the repo.

Limits (KIS notice "API 호출 유량 안내", 2026-04-20):
- REST: 18 calls/s per account (new app key: 3 calls/s for its first 3 business days)
- access token (/oauth2/tokenP): 1 call/s; reissue at most once per minute; valid 1 day
- approval key (/oauth2/Approval): 1 call/s
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

KST = timezone(timedelta(hours=9))
REST_URL = "https://openapi.koreainvestment.com:9443"
WS_URL = "ws://ops.koreainvestment.com:21000/tryitout"
USER_AGENT = "krx-etf-mm-collector"


@dataclass(frozen=True)
class Credentials:
    app_key: str
    app_secret: str

    @classmethod
    def from_env(cls) -> "Credentials":
        key = os.environ.get("KIS_APP_KEY", "")
        secret = os.environ.get("KIS_APP_SECRET", "")
        if not key or not secret:
            raise SystemExit("KIS_APP_KEY / KIS_APP_SECRET environment variables are required")
        return cls(key, secret)

    def __repr__(self) -> str:  # never print secrets
        return "Credentials(app_key=***, app_secret=***)"


class KisError(RuntimeError):
    pass


def _post_json(url: str, body: dict, timeout: float = 10) -> dict:
    res = requests.post(
        url,
        data=json.dumps(body),
        headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
        timeout=timeout,
    )
    if res.status_code != 200:
        raise KisError(f"{url} -> HTTP {res.status_code}: {res.text[:300]}")
    return res.json()


def get_approval_key(cred: Credentials, base_url: str = REST_URL) -> str:
    """WebSocket approval key (one call per connection; limit 1/s)."""
    data = _post_json(
        f"{base_url}/oauth2/Approval",
        {"grant_type": "client_credentials", "appkey": cred.app_key, "secretkey": cred.app_secret},
    )
    key = data.get("approval_key")
    if not key:
        raise KisError(f"no approval_key in response: {str(data)[:300]}")
    return key


def default_token_path() -> Path:
    return Path(os.environ.get("KIS_TOKEN_PATH", Path.home() / ".cache" / "krx-mm" / "kis_token.json"))


def get_access_token(cred: Credentials, path: Path | None = None, base_url: str = REST_URL) -> str:
    """REST access token, cached on disk until 10 minutes before expiry.

    Each issue sends a KakaoTalk notice to the account holder, so reuse matters.
    """
    path = path or default_token_path()
    now = datetime.now(KST)
    if path.exists():
        try:
            cached = json.loads(path.read_text(encoding="utf-8"))
            expires = datetime.fromisoformat(cached["expires"])
            if expires - timedelta(minutes=10) > now:
                return cached["token"]
        except (ValueError, KeyError):
            pass

    data = _post_json(
        f"{base_url}/oauth2/tokenP",
        {"grant_type": "client_credentials", "appkey": cred.app_key, "appsecret": cred.app_secret},
    )
    token = data.get("access_token")
    if not token:
        raise KisError(f"no access_token in response: {str(data)[:300]}")
    # e.g. "2026-12-26 10:00:00" (KST)
    expires_txt = data.get("access_token_token_expired")
    expires = (
        datetime.strptime(expires_txt, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
        if expires_txt
        else now + timedelta(seconds=int(data.get("expires_in", 86400)))
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"token": token, "expires": expires.isoformat()}), encoding="utf-8")
    try:
        path.chmod(0o600)
    except OSError:
        pass
    return token


class RestClient:
    """GET quotations with spacing between calls and retry on rate-limit errors."""

    def __init__(self, cred: Credentials, token: str, min_interval: float = 0.4,
                 base_url: str = REST_URL):
        self.cred = cred
        self.token = token
        self.min_interval = min_interval  # 0.4 s keeps under the 3/s limit of a new app key
        self.base_url = base_url
        self._last = 0.0

    def get(self, path: str, tr_id: str, params: dict, retries: int = 3) -> dict:
        return self._get(path, tr_id, params, "", retries)[0]

    def get_pages(self, path: str, tr_id: str, params: dict, max_pages: int = 20) -> list[dict]:
        """All pages of a paged response (KIS: response header tr_cont F/M = more,
        request the next page with tr_cont N)."""
        pages, tr_cont = [], ""
        for _ in range(max_pages):
            body, more = self._get(path, tr_id, params, tr_cont)
            pages.append(body)
            if not more:
                return pages
            tr_cont = "N"
        raise KisError(f"{path} {tr_id}: more than {max_pages} pages")

    def _get(self, path: str, tr_id: str, params: dict, tr_cont: str,
             retries: int = 3) -> tuple[dict, bool]:
        headers = {
            "Content-Type": "application/json",
            "authorization": f"Bearer {self.token}",
            "appkey": self.cred.app_key,
            "appsecret": self.cred.app_secret,
            "tr_id": tr_id,
            "custtype": "P",
            "tr_cont": tr_cont,
            "User-Agent": USER_AGENT,
        }
        for attempt in range(retries + 1):
            wait = self._last + self.min_interval - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            self._last = time.monotonic()
            res = requests.get(f"{self.base_url}{path}", headers=headers, params=params, timeout=10)
            body = res.json() if res.headers.get("content-type", "").startswith("application/json") else {}
            if res.status_code == 200 and body.get("rt_cd") == "0":
                return body, res.headers.get("tr_cont", "") in ("F", "M")
            msg_cd = body.get("msg_cd", "")
            if msg_cd == "EGW00201" and attempt < retries:  # 초당 거래건수 초과
                time.sleep(1.0)
                continue
            raise KisError(f"{path} {tr_id} {params} -> HTTP {res.status_code} "
                           f"{msg_cd} {body.get('msg1', res.text[:200])}")
        raise KisError("unreachable")
