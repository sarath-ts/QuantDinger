"""Zerodha Kite Connect daily login.

Kite access tokens expire at 06:00 IST. ``GET /api/kite/login`` is a bookmarkable
redirect to the Kite login page for the market-data app configured in System
Settings; the Kite app's redirect URL must point at ``/api/kite/callback``.
Trading credentials obtain a signed, single-use login URL from
``POST /api/kite/credential-login``.
"""
from __future__ import annotations

import html
import json

from flask import Response, g, jsonify, redirect, request

from app.openapi.blueprint import HumanBlueprint as Blueprint
from app.services.kite.api import KiteApi, KiteApiError, kite_login_url
from app.services.kite.sessions import (
    IST,
    KiteApp,
    KiteSessionRequired,
    consume_login_state,
    create_login_state,
    deployment_kite_app,
    load_session,
    save_session,
)
from app.utils.auth import admin_required, login_required, trading_required
from app.utils.credential_crypto import decrypt_credential_blob
from app.utils.db import get_db_connection
from app.utils.logger import get_logger

logger = get_logger(__name__)

kite_blp = Blueprint("kite", __name__)

ZERODHA_EXCHANGE_ID = "zerodha"
_STATE_PARAM = "qd_state"


def _page(title: str, message: str, status: int = 200) -> Response:
    body = (
        "<!doctype html><html><head><meta charset='utf-8'>"
        f"<title>{html.escape(title)}</title>"
        "<style>body{font-family:system-ui,sans-serif;max-width:32rem;margin:4rem auto;padding:0 1rem}</style>"
        f"</head><body><h2>{html.escape(title)}</h2><p>{html.escape(message)}</p>"
        "<p><a href='/'>Back to QuantDinger</a></p></body></html>"
    )
    response = Response(body, status=status, mimetype="text/html")
    response.headers["Cache-Control"] = "no-store"
    response.headers["Referrer-Policy"] = "no-referrer"
    return response


def _credential_app(user_id: int, credential_id: int) -> KiteApp:
    with get_db_connection() as db:
        cur = db.cursor()
        cur.execute(
            """
            SELECT encrypted_config FROM qd_exchange_credentials
            WHERE id = %s AND user_id = %s AND exchange_id = %s
            """,
            (int(credential_id), int(user_id), ZERODHA_EXCHANGE_ID),
        )
        row = cur.fetchone()
        cur.close()
    if not row:
        raise KiteSessionRequired("brokerAccounts.accountUnavailable")
    config = json.loads(decrypt_credential_blob(row.get("encrypted_config")) or "{}")
    return KiteApp(
        api_key=str(config.get("api_key") or "").strip(),
        api_secret=str(config.get("api_secret") or "").strip(),
        kite_user_id=str(config.get("kite_user_id") or "").strip().upper(),
    )


@kite_blp.route("/login", methods=["GET"])
def kite_login():
    """Redirect to the Kite login page for the market-data app."""
    app = deployment_kite_app()
    if not app.configured:
        return _page(
            "Kite is not configured",
            "Set the Zerodha Kite API key and secret in System Settings first.",
            400,
        )
    return redirect(kite_login_url(app.api_key), code=302)


@kite_blp.route("/callback", methods=["GET"])
def kite_callback():
    """Exchange the Kite request token for a daily access token."""
    if request.args.get("status") != "success" or not request.args.get("request_token"):
        return _page("Kite login was not completed", "Start the login again from QuantDinger.", 400)

    state = str(request.args.get(_STATE_PARAM) or "")
    user_id = None
    try:
        if state:
            resolved = consume_login_state(state)
            if resolved is None:
                return _page("Kite login link expired", "Request a new login link and try again.", 400)
            user_id, credential_id = resolved
            app = _credential_app(user_id, credential_id)
        else:
            app = deployment_kite_app()
        if not app.configured:
            return _page("Kite is not configured", "The Kite API key or secret is missing.", 400)
        data = KiteApi(app.api_key).generate_session(str(request.args["request_token"]), app.api_secret)
        session = save_session(
            app,
            access_token=str(data["access_token"]),
            kite_user_id=str(data.get("user_id") or ""),
            created_by_user_id=user_id,
        )
    except KiteSessionRequired as exc:
        if str(exc) == "kite.loginUserMismatch":
            return _page("Kite login rejected", "This Zerodha client ID is not allowed for this Kite app.", 403)
        return _page("Kite login failed", "The Zerodha account for this login is unavailable.", 400)
    except KiteApiError as exc:
        logger.warning("Kite session exchange failed: %s (%s)", exc.error_type or "error", exc.status_code)
        return _page("Kite login failed", "Kite rejected the login. Check the API secret and try again.", 400)
    except Exception as exc:
        logger.error("Kite callback failed: %s", type(exc).__name__)
        return _page("Kite login failed", "An unexpected error occurred.", 500)

    expires_ist = session.expires_at.astimezone(IST).strftime("%Y-%m-%d %H:%M IST")
    return _page("Kite connected", f"Logged in as {session.kite_user_id}. The session is valid until {expires_ist}.")


@kite_blp.route("/status", methods=["GET"])
@login_required
@admin_required
def kite_status():
    """Market-data Kite session status (administrators only)."""
    app = deployment_kite_app()
    session = load_session(app) if app.configured else None
    return jsonify({"code": 1, "msg": "success", "data": {
        "configured": app.configured,
        "connected": session is not None,
        "kite_user_id": session.kite_user_id if session else "",
        "expires_at": session.expires_at.isoformat() if session else None,
        "login_path": "/api/kite/login",
    }})


@kite_blp.route("/credential-login", methods=["POST"])
@login_required
@trading_required
def kite_credential_login():
    """Return a single-use Kite login URL for one of the caller's Zerodha credentials."""
    body = request.get_json(silent=True) or {}
    try:
        credential_id = int(body.get("credential_id") or 0)
    except (TypeError, ValueError):
        credential_id = 0
    if credential_id <= 0:
        return jsonify({"code": 0, "msg": "brokerAccounts.accountSelectionRequired", "data": None}), 400
    try:
        app = _credential_app(int(g.user_id), credential_id)
    except Exception:
        return jsonify({"code": 0, "msg": "brokerAccounts.accountUnavailable", "data": None}), 404
    if not app.configured:
        return jsonify({"code": 0, "msg": "brokerAccounts.credentialsRequired", "data": None}), 400
    state = create_login_state(user_id=int(g.user_id), credential_id=credential_id)
    return jsonify({"code": 1, "msg": "success", "data": {
        "login_url": kite_login_url(app.api_key, {_STATE_PARAM: state}),
        "expires_in_seconds": 600,
    }})
