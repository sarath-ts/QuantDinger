"""Durable Kite Connect access-token sessions.

Kite issues one access token per app login; it expires at 06:00 IST the next
morning and a fresh login invalidates the previous token. Sessions are keyed
by API key so the market-data feed and a trading credential that use the same
Kite app share one token. A session is only usable by a caller that also holds
the matching API secret.
"""
from __future__ import annotations

import hashlib
import os
import secrets
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Dict, Optional, Tuple

from app.utils.credential_crypto import decrypt_credential_blob, encrypt_credential_blob
from app.utils.db import get_db_connection
from app.utils.logger import get_logger

logger = get_logger(__name__)

IST = timezone(timedelta(hours=5, minutes=30))
LOGIN_STATE_TTL = timedelta(minutes=10)
_CACHE_TTL_SEC = 30.0

_cache_lock = threading.Lock()
_cache: Dict[str, Tuple[float, Optional["KiteSession"]]] = {}


class KiteSessionRequired(RuntimeError):
    """No valid Kite login exists for this app; the user must log in again."""


@dataclass(frozen=True)
class KiteSession:
    api_key: str
    access_token: str = field(repr=False)
    kite_user_id: str
    expires_at: datetime

    @property
    def expired(self) -> bool:
        return datetime.now(timezone.utc) >= self.expires_at


@dataclass(frozen=True)
class KiteApp:
    api_key: str
    api_secret: str = field(repr=False)
    kite_user_id: str = ""

    @property
    def configured(self) -> bool:
        return bool(self.api_key and self.api_secret)


def deployment_kite_app() -> KiteApp:
    """The Kite app configured in System Settings for the market-data feed."""
    return KiteApp(
        api_key=(os.getenv("KITE_API_KEY") or "").strip(),
        api_secret=(os.getenv("KITE_API_SECRET") or "").strip(),
        kite_user_id=(os.getenv("KITE_USER_ID") or "").strip().upper(),
    )


def secret_fingerprint(api_key: str, api_secret: str) -> str:
    return hashlib.sha256(f"{api_key}:{api_secret}".encode("utf-8")).hexdigest()


def next_expiry(now: Optional[datetime] = None) -> datetime:
    """Kite tokens are valid until 06:00 IST on the following trading morning."""
    current = (now or datetime.now(timezone.utc)).astimezone(IST)
    expiry = current.replace(hour=6, minute=0, second=0, microsecond=0)
    if current >= expiry:
        expiry += timedelta(days=1)
    return expiry.astimezone(timezone.utc)


def _clear_cache(api_key: str) -> None:
    with _cache_lock:
        _cache.pop(api_key, None)


def save_session(app: KiteApp, *, access_token: str, kite_user_id: str, created_by_user_id: Optional[int]) -> KiteSession:
    if app.kite_user_id and kite_user_id.upper() != app.kite_user_id:
        raise KiteSessionRequired("kite.loginUserMismatch")
    expires_at = next_expiry()
    with get_db_connection() as db:
        cur = db.cursor()
        cur.execute(
            """
            INSERT INTO qd_kite_sessions
                (api_key, secret_fingerprint, kite_user_id, encrypted_access_token,
                 created_by_user_id, expires_at, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (api_key) DO UPDATE SET
                secret_fingerprint = EXCLUDED.secret_fingerprint,
                kite_user_id = EXCLUDED.kite_user_id,
                encrypted_access_token = EXCLUDED.encrypted_access_token,
                created_by_user_id = EXCLUDED.created_by_user_id,
                expires_at = EXCLUDED.expires_at,
                updated_at = NOW()
            RETURNING api_key
            """,
            (
                app.api_key,
                secret_fingerprint(app.api_key, app.api_secret),
                kite_user_id.upper(),
                encrypt_credential_blob(access_token),
                created_by_user_id,
                expires_at,
            ),
        )
        db.commit()
        cur.close()
    _clear_cache(app.api_key)
    return KiteSession(app.api_key, access_token, kite_user_id.upper(), expires_at)


def load_session(app: KiteApp) -> Optional[KiteSession]:
    """Return the unexpired session for this app, or None when a login is needed."""
    if not app.configured:
        return None
    now = time.monotonic()
    with _cache_lock:
        cached = _cache.get(app.api_key)
    if cached and cached[0] > now:
        session = cached[1]
    else:
        session = _read_session(app)
        with _cache_lock:
            _cache[app.api_key] = (now + _CACHE_TTL_SEC, session)
    if session is None or session.expired:
        return None
    return session


def _read_session(app: KiteApp) -> Optional[KiteSession]:
    try:
        with get_db_connection() as db:
            cur = db.cursor()
            cur.execute(
                """
                SELECT secret_fingerprint, kite_user_id, encrypted_access_token, expires_at
                FROM qd_kite_sessions
                WHERE api_key = %s
                """,
                (app.api_key,),
            )
            row = cur.fetchone()
            cur.close()
    except Exception as exc:
        logger.warning("Kite session lookup failed: %s", type(exc).__name__)
        return None
    if not row:
        return None
    expected = secret_fingerprint(app.api_key, app.api_secret)
    if not secrets.compare_digest(str(row.get("secret_fingerprint") or ""), expected):
        return None
    kite_user_id = str(row.get("kite_user_id") or "")
    if app.kite_user_id and kite_user_id != app.kite_user_id:
        return None
    expires_at = row.get("expires_at")
    if isinstance(expires_at, datetime) and expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    try:
        token = decrypt_credential_blob(row.get("encrypted_access_token"))
    except ValueError:
        logger.warning("Kite session for %s*** could not be decrypted", app.api_key[:4])
        return None
    if not token or not isinstance(expires_at, datetime):
        return None
    return KiteSession(app.api_key, token, kite_user_id, expires_at)


def invalidate_session(api_key: str, access_token: str) -> None:
    """Drop a session Kite rejected so status reflects that a login is required.

    Only the rejected token is removed: a caller holding a stale token must not
    delete a newer login stored after it read the session.
    """
    try:
        with get_db_connection() as db:
            cur = db.cursor()
            cur.execute(
                "SELECT encrypted_access_token FROM qd_kite_sessions WHERE api_key = %s FOR UPDATE",
                (api_key,),
            )
            row = cur.fetchone()
            stored = ""
            if row:
                try:
                    stored = decrypt_credential_blob(row.get("encrypted_access_token")) or ""
                except ValueError:
                    stored = ""
            if row and (not stored or secrets.compare_digest(stored, str(access_token or ""))):
                cur.execute("DELETE FROM qd_kite_sessions WHERE api_key = %s", (api_key,))
            db.commit()
            cur.close()
    except Exception as exc:
        logger.warning("Kite session invalidation failed: %s", type(exc).__name__)
    _clear_cache(api_key)


def resolve_access_token(app: KiteApp) -> str:
    session = load_session(app)
    if session is None:
        raise KiteSessionRequired("kite.loginRequired")
    return session.access_token


def create_login_state(*, user_id: int, credential_id: int) -> str:
    state = secrets.token_urlsafe(32)
    with get_db_connection() as db:
        cur = db.cursor()
        cur.execute("DELETE FROM qd_kite_login_states WHERE expires_at < NOW()")
        cur.execute(
            """
            INSERT INTO qd_kite_login_states (state, user_id, credential_id, expires_at)
            VALUES (%s, %s, %s, %s)
            RETURNING state
            """,
            (state, int(user_id), int(credential_id), datetime.now(timezone.utc) + LOGIN_STATE_TTL),
        )
        db.commit()
        cur.close()
    return state


def consume_login_state(state: str) -> Optional[Tuple[int, int]]:
    """Single-use lookup returning (user_id, credential_id) for an unexpired state."""
    if not state or len(state) > 128:
        return None
    with get_db_connection() as db:
        cur = db.cursor()
        cur.execute(
            """
            DELETE FROM qd_kite_login_states
            WHERE state = %s AND expires_at > NOW()
            RETURNING user_id, credential_id
            """,
            (state,),
        )
        row = cur.fetchone()
        db.commit()
        cur.close()
    if not row:
        return None
    return int(row["user_id"]), int(row["credential_id"])
