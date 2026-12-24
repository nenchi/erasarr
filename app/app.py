#!/usr/bin/env python3
"""
Erasarr - Flask Web Application
"""

import os
import multiprocessing
import tempfile
import base64
import hashlib
import re
import hmac
import json
import struct
import time
import urllib.parse
import logging
import secrets
import sqlite3
from datetime import datetime, timedelta
from functools import wraps

from flask import (
    Flask, render_template, request, redirect, url_for,
    session, flash, jsonify, send_file
)
from werkzeug.security import generate_password_hash, check_password_hash
from werkzeug.middleware.proxy_fix import ProxyFix
import requests
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

from monitor import ErasarrMonitor, EmbyClient, JellyfinClient, RadarrClient, SonarrClient, StateTracker

# ─────────────────────────────────────────────
#  App Setup
# ─────────────────────────────────────────────

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("erasarr.web")

DATA_DIR = os.environ.get("DATA_DIR", "/data")
DB_FILE = os.path.join(DATA_DIR, "erasarr.db")
STATE_FILE = os.path.join(DATA_DIR, "state.json")
APP_VERSION = "2.3.7"

os.makedirs(DATA_DIR, exist_ok=True)

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", secrets.token_hex(32))
# behind a reverse proxy (X-Forwarded-Proto): passkey origins and the SSO redirect URL must say https
app.wsgi_app = ProxyFix(app.wsgi_app, x_proto=1)

@app.context_processor
def inject_version():
    return {"app_version": APP_VERSION, "review_enabled": review_enabled}


def review_enabled() -> bool:
    """Library Review is opt-in (Actions page). Off: menu hidden, its pages and API refused, the library never loaded."""
    return load_config().get("review_enabled", False)

@app.template_filter("compact")
def compact_number(n):
    """Format large numbers as 1.2K, 3.4M etc."""
    n = int(n)
    if n >= 1_000_000:
        return f"{n/1_000_000:.1f}M".rstrip("0").rstrip(".")
    if n >= 1_000:
        return f"{n/1_000:.1f}K".rstrip("0").rstrip(".")
    return str(n)

@app.template_filter("filesize")
def filesize_filter(n):
    """Format bytes as human-readable size: 1.2 GB, 3.4 TB, 1.1 PB, etc."""
    n = int(n or 0)
    units = [
        ("EB", 1_152_921_504_606_846_976),
        ("PB", 1_125_899_906_842_624),
        ("TB", 1_099_511_627_776),
        ("GB", 1_073_741_824),
        ("MB", 1_048_576),
        ("KB", 1_024),
    ]
    for unit, divisor in units:
        if n >= divisor:
            val = n / divisor
            return f"{val:.1f} {unit}".replace(".0 ", " ")
    return f"{n} B"


# ─────────────────────────────────────────────
#  Database
# ─────────────────────────────────────────────

def get_db():
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with get_db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                must_change INTEGER NOT NULL DEFAULT 0,
                created_at TEXT DEFAULT (datetime('now'))
            )
        """)
        cols = [r[1] for r in conn.execute("PRAGMA table_info(users)")]
        for col in ("totp_secret", "oidc_sub"):  # oidc_sub: the linked single sign-on account
            if col not in cols:
                conn.execute(f"ALTER TABLE users ADD COLUMN {col} TEXT")
        # A passkey works only on the host it was made on (rp_id), e.g. er.example.com and erasarr.home.lan each need one
        conn.execute("""
            CREATE TABLE IF NOT EXISTS passkeys (
                id TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                public_key BLOB NOT NULL,
                sign_count INTEGER NOT NULL DEFAULT 0,
                rp_id TEXT NOT NULL,
                name TEXT,
                created_at TEXT DEFAULT (datetime('now')),
                last_used TEXT
            )
        """)
        # Library Review: keep/delete per item, key = "<movie|series>:<arr instance id>:<arr item id>"
        conn.execute("""
            CREATE TABLE IF NOT EXISTS decisions (
                key TEXT PRIMARY KEY,
                decision TEXT NOT NULL CHECK (decision IN ('keep', 'delete')),
                title TEXT,
                decided_at TEXT DEFAULT (datetime('now'))
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS config (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                data TEXT NOT NULL DEFAULT '{}'
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS run_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                time TEXT NOT NULL,
                entries TEXT NOT NULL
            )
        """)
        conn.commit()
    _migrate_from_json()

def _migrate_from_json():
    """One-time migration from old JSON files to SQLite on first run."""
    config_json = os.path.join(DATA_DIR, "config.json")
    auth_json = os.path.join(DATA_DIR, "auth.json")

    if os.path.exists(config_json):
        with get_db() as conn:
            row = conn.execute("SELECT id FROM config WHERE id = 1").fetchone()
            if not row:
                with open(config_json) as f:
                    data = json.load(f)
                conn.execute("INSERT INTO config (id, data) VALUES (1, ?)", (json.dumps(data),))
                conn.commit()
                logger.info("Migrated config.json → SQLite")

    if os.path.exists(auth_json):
        with get_db() as conn:
            if conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 0:
                with open(auth_json) as f:
                    auth = json.load(f)
                username = auth.get("username", "admin")
                must_change = int(auth.get("must_change", True))
                existing_hash = auth.get("password_hash")
                if existing_hash:
                    # Preserve the account's real credential from the old JSON store.
                    password_hash = existing_hash
                else:
                    # No hash to carry over — mint a random one-time password rather
                    # than a hardcoded, guessable default, and force a change on login.
                    temp_password = secrets.token_urlsafe(12)
                    password_hash = generate_password_hash(temp_password)
                    must_change = 1
                    logger.warning(
                        f"Migrated auth.json → SQLite. No password hash found; "
                        f"temporary password for '{username}' is: {temp_password} "
                        f"(you will be required to change it on first login)"
                    )
                conn.execute(
                    "INSERT INTO users (username, password_hash, must_change) VALUES (?, ?, ?)",
                    (username, password_hash, must_change)
                )
                conn.commit()
                if existing_hash:
                    logger.info("Migrated auth.json → SQLite (existing password preserved)")

init_db()

# ─────────────────────────────────────────────
#  Auth Helpers
# ─────────────────────────────────────────────

def user_count() -> int:
    with get_db() as conn:
        return conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]

def load_user(username: str):
    with get_db() as conn:
        row = conn.execute("SELECT * FROM users WHERE username = ?", (username,)).fetchone()
        return dict(row) if row else None

def create_user(username: str, password: str, must_change: bool = False):
    with get_db() as conn:
        conn.execute(
            "INSERT INTO users (username, password_hash, must_change) VALUES (?, ?, ?)",
            (username, generate_password_hash(password), 1 if must_change else 0)
        )
        conn.commit()

def update_user_password(username: str, new_password: str, must_change: bool = False):
    with get_db() as conn:
        conn.execute(
            "UPDATE users SET password_hash = ?, must_change = ? WHERE username = ?",
            (generate_password_hash(new_password), 1 if must_change else 0, username)
        )
        conn.commit()

def set_totp_secret(username: str, secret):
    with get_db() as conn:
        conn.execute("UPDATE users SET totp_secret = ? WHERE username = ?", (secret, username))
        conn.commit()

# ── TOTP (RFC 6238, SHA1 / 30 s / 6 digits — what every authenticator app does) ──
def totp_code(secret: str, counter: int) -> str:
    key = base64.b32decode(secret + "=" * (-len(secret) % 8))
    h = hmac.new(key, struct.pack(">Q", counter), "sha1").digest()
    o = h[-1] & 15
    return f"{(int.from_bytes(h[o:o + 4], 'big') & 0x7FFFFFFF) % 1_000_000:06d}"

# ponytail: in-memory state, fine for the single gunicorn worker (Dockerfile); a restart resets it
_totp_last = {}  # username -> last accepted time step, so a code can't be replayed
_fails = {}      # throttle key -> (failures, window start)

TOTP_WINDOW = 2  # accept codes up to 60 s early or late: phones whose clock is a little off still work

def totp_offset(secret: str, code: str, steps: int):
    """Time step (relative to now) the code belongs to, within ±steps, or None."""
    code, now = code.replace(" ", ""), int(time.time()) // 30
    for d in sorted(range(-steps, steps + 1), key=abs):
        if hmac.compare_digest(totp_code(secret, now + d), code):
            return d
    return None

def totp_verify(username: str, secret: str, code: str) -> bool:
    d = totp_offset(secret, code, TOTP_WINDOW)
    step = None if d is None else int(time.time()) // 30 + d
    if step is not None and step > _totp_last.get(username, -1):
        _totp_last[username] = step
        return True
    return False

def totp_used(username: str, secret: str, code: str) -> bool:
    """The right code, but already used (log out and in again within 30 s): not a wrong guess, don't count it."""
    d = totp_offset(secret, code, TOTP_WINDOW)
    return d is not None and int(time.time()) // 30 + d <= _totp_last.get(username, -1)

def totp_hint(secret: str, code: str) -> str:
    """Why a code failed: the device clock is far off (code from up to 10 min away), or it is from another key."""
    d = totp_offset(secret, code, 20)
    if d is not None:
        return f" — that is the code from {abs(d) * 30} s {'ahead' if d > 0 else 'ago'}: set your device's clock to automatic"
    return " — not a code for this account: use the authenticator entry for this Erasarr, or set 2FA up again"

def throttled(key: str, limit: int = 5, window: int = 300) -> bool:
    n, start = _fails.get(key, (0, 0))
    return n >= limit and time.time() - start < window

def wait_left(key: str, window: int = 300) -> str:
    """How long a lockout still lasts, for the message: '3 min 40 s'."""
    s = max(1, int(window - (time.time() - _fails.get(key, (0, 0))[1])))
    return f"{s // 60} min {s % 60} s" if s >= 60 else f"{s} s"

def note_fail(key: str, window: int = 300):
    n, start = _fails.get(key, (0, 0))
    if time.time() - start >= window:
        n, start = 0, time.time()
    _fails[key] = (n + 1, start)

def login_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if not session.get("logged_in"):
            return redirect(url_for("login"))
        return f(*args, **kwargs)
    return decorated


# ─────────────────────────────────────────────
#  Config Helpers
# ─────────────────────────────────────────────

def _default_config() -> dict:
    return {
        "media_servers": [],
        "radarr_instances": [],
        "sonarr_instances": [],
        "action_rules": [],
        "schedule": {
            "mode": "manual",
            "interval_hours": 24,
            "cron": "0 3 * * *",
            "day_of_month": 1,
        }
    }

def _migrate_config(cfg: dict) -> dict:
    """Migrate old single-action config to action_rules format."""
    if "action_rules" not in cfg:
        old_actions = cfg.pop("actions", {})
        old_pretag = cfg.pop("precondition_tag", "")
        old_users = cfg.pop("selected_users", [])
        cfg["action_rules"] = [{
            "id": secrets.token_hex(4),
            "name": "Default Rule",
            "enabled": True,
            "applies_to_users": [f"{u['server_id']}:{u['user_id']}" for u in old_users],
            "applies_to_servers": [],
            "content_type": "all",
            "precondition_tag": old_pretag,
            "actions": {
                "unmonitor": old_actions.get("unmonitor", True),
                "delete_file": old_actions.get("delete_file", False),
                "add_tag": old_actions.get("add_tag", ""),
                "delay_days": old_actions.get("delay_days", 0),
                "keep_last_episodes": 0,
            },
        }]
        save_config(cfg)
    # Ensure migration defaults exist on all rules
    for rule in cfg.get("action_rules", []):
        rule.setdefault("applies_to_servers", [])
        rule.setdefault("schedule", {"use_global": True})
    # Migrate old single radarr config to radarr_instances list
    if "radarr" in cfg and "radarr_instances" not in cfg:
        old_r = cfg.pop("radarr")
        if old_r.get("address"):
            cfg["radarr_instances"] = [{
                "id": secrets.token_hex(4),
                "name": "Radarr",
                "enabled": old_r.get("enabled", False),
                "address": old_r.get("address", ""),
                "api_key": old_r.get("api_key", ""),
            }]
        else:
            cfg["radarr_instances"] = []
        save_config(cfg)
    return cfg

def load_config() -> dict:
    with get_db() as conn:
        row = conn.execute("SELECT data FROM config WHERE id = 1").fetchone()
        if row:
            return _migrate_config(json.loads(row["data"]))
    return _default_config()

def save_config(cfg: dict):
    data = json.dumps(cfg)
    with get_db() as conn:
        conn.execute(
            "INSERT INTO config (id, data) VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET data = excluded.data",
            (data,)
        )
        conn.commit()
    drop_library_cache()  # Arr Apps / Media Servers changed (or any setting): read the library again

# Library Review keeps its last library on disk (no RAM): served again until ↻ Refresh, login/logout, a delete
# or a config change. One file: single-user app.
LIBRARY_CACHE = os.path.join(DATA_DIR, ".library-cache.json")

def drop_library_cache():
    try:
        os.remove(LIBRARY_CACHE)
    except FileNotFoundError:
        pass

def load_run_log() -> list:
    with get_db() as conn:
        rows = conn.execute(
            "SELECT time, entries FROM run_log ORDER BY id DESC LIMIT 20"
        ).fetchall()
        return [{"time": r["time"], "entries": json.loads(r["entries"])} for r in rows]

def save_run_log(log_entries: list):
    with get_db() as conn:
        conn.execute(
            "INSERT INTO run_log (time, entries) VALUES (?, ?)",
            (datetime.now().isoformat(), json.dumps(log_entries, default=str))
        )
        conn.execute(
            "DELETE FROM run_log WHERE id NOT IN (SELECT id FROM run_log ORDER BY id DESC LIMIT 20)"
        )
        conn.commit()


# ─────────────────────────────────────────────
#  Scheduler
# ─────────────────────────────────────────────

scheduler = BackgroundScheduler()
scheduler.start()

def _make_trigger(schedule: dict):
    """Return (trigger, description) or (None, 'manual') for a schedule dict."""
    mode = schedule.get("mode", "manual")
    if mode == "interval":
        hours = int(schedule.get("interval_hours") or 24)
        return IntervalTrigger(hours=hours), f"every {hours}h"
    elif mode == "daily":
        cron = schedule.get("cron", "0 3 * * *")
        parts = cron.split()
        if len(parts) == 5:
            return CronTrigger(
                minute=parts[0], hour=parts[1],
                day=parts[2], month=parts[3], day_of_week=parts[4]
            ), f"cron {cron}"
    elif mode == "monthly":
        dom = int(schedule.get("day_of_month") or 1)
        return CronTrigger(day=dom, hour=3), f"day {dom} monthly"
    return None, "manual"

def run_monitor_job(only_rule_ids=None, skip_custom_scheduled=False, dry_run=False):
    logger.info("Scheduled monitor run starting...")
    cfg = load_config()
    monitor = ErasarrMonitor(cfg, STATE_FILE)
    log = monitor.run(dry_run=dry_run, only_rule_ids=only_rule_ids, skip_custom_scheduled=skip_custom_scheduled)
    save_run_log(log)
    logger.info("Scheduled monitor run complete.")

def reschedule(cfg: dict):
    for job in list(scheduler.get_jobs()):
        if job.id.startswith("monitor"):
            scheduler.remove_job(job.id)

    # Global job — runs all actions that use the default schedule
    global_sched = cfg.get("schedule", {})
    trigger, desc = _make_trigger(global_sched)
    if trigger:
        scheduler.add_job(run_monitor_job, trigger, id="monitor_global",
            kwargs={"skip_custom_scheduled": True}, replace_existing=True)
        logger.info(f"Global schedule: {desc}")

    # Per-action custom schedule jobs
    for rule in cfg.get("action_rules", []):
        rule_sched = rule.get("schedule", {})
        if rule_sched.get("use_global", True):
            continue
        if not rule.get("enabled", True):
            continue
        trigger, desc = _make_trigger(rule_sched)
        if trigger:
            job_id = f"monitor_rule_{rule['id']}"
            scheduler.add_job(run_monitor_job, trigger, id=job_id,
                kwargs={"only_rule_ids": [rule["id"]]}, replace_existing=True)
            logger.info(f"Rule '{rule.get('name')}' custom schedule: {desc}")

# Load schedule on startup
try:
    reschedule(load_config())
except Exception as e:
    logger.warning(f"Could not load schedule on startup: {e}")


# ─────────────────────────────────────────────
#  Setup Check
# ─────────────────────────────────────────────

@app.before_request
def check_setup():
    """Redirect to registration if no users exist yet."""
    if request.endpoint in ("register", "static", "health") or not request.endpoint:  # health: answer before setup too
        return
    if user_count() == 0:
        return redirect(url_for("register"))
    if request.endpoint in REVIEW_ENDPOINTS and not review_enabled():
        if request.endpoint == "review":
            flash("Library Review is turned off (Actions → Library Review)", "error")
            return redirect(url_for("settings"))
        return jsonify({"ok": False, "error": "Library Review is turned off"}), 404


REVIEW_ENDPOINTS = ("review", "api_library", "api_decisions", "api_review_delete", "api_poster")


# ─────────────────────────────────────────────
#  Routes - Auth
# ─────────────────────────────────────────────

@app.route("/register", methods=["GET", "POST"])
def register():
    if user_count() > 0:
        return redirect(url_for("login"))
    if request.method == "POST":
        username = request.form.get("username", "").strip()
        password = request.form.get("password", "")
        confirm = request.form.get("confirm_password", "")
        if not username:
            flash("Username is required", "error")
        elif len(password) < 8:
            flash("Password must be at least 8 characters", "error")
        elif password != confirm:
            flash("Passwords do not match", "error")
        else:
            create_user(username, password)
            flash("Account created! Please sign in.", "success")
            return redirect(url_for("login"))
    return render_template("register.html")

def _finish_login(user: dict):
    for k in ("pw:", "2fa:"):  # logged in: earlier wrong tries no longer count toward a lockout
        _fails.pop(k + user["username"], None)
    session.clear()
    drop_library_cache()  # a new login reads the library fresh
    session["logged_in"] = True
    session["username"] = user["username"]
    if user["must_change"]:
        return redirect(url_for("change_password"))
    return redirect(url_for("dashboard"))

@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        username = request.form.get("username", "")
        password = request.form.get("password", "")
        if throttled("pw:" + username, limit=10):
            flash(f"Too many failed attempts — try again in {wait_left('pw:' + username)}", "error")
            return render_template("login.html"), 429
        user = load_user(username)
        if user and check_password_hash(user["password_hash"], password):
            if user.get("totp_secret"):
                session.clear()
                session["2fa_user"], session["2fa_at"] = username, time.time()
                return redirect(url_for("login_2fa"))
            return _finish_login(user)
        note_fail("pw:" + username)
        flash("Invalid credentials", "error")
    s = sso_settings()
    return render_template("login.html", sso_name=s and (s.get("name") or "SSO"))

@app.route("/login/2fa", methods=["GET", "POST"])
def login_2fa():
    username = session.get("2fa_user")
    if not username or time.time() - session.get("2fa_at", 0) > 300:
        session.clear()
        return redirect(url_for("login"))
    if request.method == "POST":
        user = load_user(username)
        if throttled("2fa:" + username):  # server-side: the session cookie could be replayed to reset a counter in it
            flash(f"Too many wrong codes — try again in {wait_left('2fa:' + username)}", "error")
            return render_template("login_2fa.html", passkeys=user_passkeys(username, this_host_only=True)), 429
        if user and user.get("totp_secret") and totp_verify(username, user["totp_secret"], request.form.get("code", "")):
            return _finish_login(user)
        if user and user.get("totp_secret") and totp_used(username, user["totp_secret"], request.form.get("code", "")):
            flash("This code was just used — wait for the next one (up to 30 s)", "error")
            return render_template("login_2fa.html", passkeys=user_passkeys(username, this_host_only=True))
        note_fail("2fa:" + username)
        left = 5 - _fails["2fa:" + username][0]
        hint = totp_hint(user["totp_secret"], request.form.get("code", "")) if user and user.get("totp_secret") else ""
        flash(f"Invalid code — {left} {'try' if left == 1 else 'tries'} left{hint}" if left > 0 else f"Too many wrong codes — try again in {wait_left('2fa:' + username)}", "error")
    return render_template("login_2fa.html", passkeys=user_passkeys(username, this_host_only=True))

# ── Passkeys (WebAuthn): login without password, or instead of the code on the 2FA page ──
def rp_id() -> str:
    return request.host.split(":")[0]

def user_passkeys(username: str, this_host_only: bool = False) -> list:
    with get_db() as conn:
        q, args = "SELECT * FROM passkeys WHERE username = ?", [username]
        if this_host_only:
            q, args = q + " AND rp_id = ?", args + [rp_id()]
        return [dict(r) for r in conn.execute(q + " ORDER BY created_at", args)]

def pending_2fa_user():
    """The user who passed the password step and still has to give a code (5 min)."""
    if session.get("2fa_user") and time.time() - session.get("2fa_at", 0) <= 300:
        return session["2fa_user"]
    return None

def _pk_descriptors(rows):
    from webauthn.helpers import base64url_to_bytes
    from webauthn.helpers.structs import PublicKeyCredentialDescriptor
    return [PublicKeyCredentialDescriptor(id=base64url_to_bytes(r["id"])) for r in rows]

@app.route("/account/passkey/options", methods=["POST"])
@login_required
def passkey_add_options():
    import webauthn
    from webauthn.helpers import bytes_to_base64url
    from webauthn.helpers.structs import AuthenticatorSelectionCriteria, ResidentKeyRequirement
    username = session["username"]
    # password first: a stolen session cookie must not be enough to add a lasting way in
    if not check_password_hash(load_user(username)["password_hash"], (request.get_json(silent=True) or {}).get("password", "")):
        return jsonify({"ok": False, "error": "Current password is wrong"}), 403
    opts = webauthn.generate_registration_options(
        rp_id=rp_id(), rp_name="Erasarr", user_name=username, user_id=username.encode(),
        exclude_credentials=_pk_descriptors(user_passkeys(username, this_host_only=True)),
        authenticator_selection=AuthenticatorSelectionCriteria(resident_key=ResidentKeyRequirement.REQUIRED))
    session["pk_add"] = bytes_to_base64url(opts.challenge)
    return app.response_class(webauthn.options_to_json(opts), mimetype="application/json")

@app.route("/account/passkey", methods=["POST"])
@login_required
def passkey_add():
    import webauthn
    from webauthn.helpers import base64url_to_bytes, bytes_to_base64url
    body = request.get_json(silent=True) or {}
    challenge = session.pop("pk_add", None)
    if not challenge:
        return jsonify({"ok": False, "error": "Start again"}), 400
    try:
        v = webauthn.verify_registration_response(
            credential=body.get("credential"), expected_challenge=base64url_to_bytes(challenge),
            expected_rp_id=rp_id(), expected_origin=request.host_url.rstrip("/"))
    except Exception as e:
        logger.warning(f"Passkey not added: {e}")
        return jsonify({"ok": False, "error": "Passkey not accepted — try again"}), 400
    name = (body.get("name") or "").strip()[:60] or f"Passkey {datetime.now():%Y-%m-%d}"
    with get_db() as conn:
        conn.execute("INSERT INTO passkeys (id, username, public_key, sign_count, rp_id, name) VALUES (?, ?, ?, ?, ?, ?)",
                     (bytes_to_base64url(v.credential_id), session["username"], v.credential_public_key, v.sign_count, rp_id(), name))
        conn.commit()
    flash(f"Passkey added for {rp_id()}", "success")
    return jsonify({"ok": True})

@app.route("/login/passkey/options", methods=["POST"])
def passkey_login_options():
    import webauthn
    from webauthn.helpers import bytes_to_base64url
    from webauthn.helpers.structs import UserVerificationRequirement
    # 2FA page: only that user's passkeys, as the second step. Login page: any passkey, which must check PIN/biometrics
    second = pending_2fa_user() if request.args.get("step") == "2fa" else None
    opts = webauthn.generate_authentication_options(
        rp_id=rp_id(), allow_credentials=_pk_descriptors(user_passkeys(second, this_host_only=True)) if second else [],
        user_verification=UserVerificationRequirement.PREFERRED if second else UserVerificationRequirement.REQUIRED)
    session["pk_login"] = {"challenge": bytes_to_base64url(opts.challenge), "user": second}
    return app.response_class(webauthn.options_to_json(opts), mimetype="application/json")

@app.route("/login/passkey", methods=["POST"])
def passkey_login():
    import webauthn
    from webauthn.helpers import base64url_to_bytes
    cred = request.get_json(silent=True) or {}
    pending = session.pop("pk_login", None) or {}
    with get_db() as conn:
        row = conn.execute("SELECT * FROM passkeys WHERE id = ? AND rp_id = ?", (str(cred.get("id", "")), rp_id())).fetchone()
    if not row or not pending.get("challenge") or (pending.get("user") and row["username"] != pending["user"]):
        return jsonify({"ok": False, "error": "Unknown passkey for this address — add one under Account first"}), 400
    try:
        v = webauthn.verify_authentication_response(
            credential=cred, expected_challenge=base64url_to_bytes(pending["challenge"]), expected_rp_id=rp_id(),
            expected_origin=request.host_url.rstrip("/"), credential_public_key=row["public_key"],
            credential_current_sign_count=row["sign_count"], require_user_verification=not pending.get("user"))
    except Exception as e:
        logger.warning(f"Passkey login refused: {e}")
        return jsonify({"ok": False, "error": "Passkey not accepted"}), 400
    with get_db() as conn:
        conn.execute("UPDATE passkeys SET sign_count = ?, last_used = datetime('now') WHERE id = ?", (v.new_sign_count, row["id"]))
        conn.commit()
    user = load_user(row["username"])
    if not user:
        return jsonify({"ok": False, "error": "Unknown user"}), 400
    return jsonify({"ok": True, "redirect": _finish_login(user).location})


# ── Single sign-on (OpenID Connect, e.g. Authentik): an account is linked once under Account, then logs in with it ──
def sso_settings():
    s = load_config().get("sso") or {}
    return s if s.get("issuer") and s.get("client_id") else None

def _sso_meta(s):
    r = requests.get(s["issuer"].rstrip("/") + "/.well-known/openid-configuration", timeout=10)
    r.raise_for_status()
    return r.json()

@app.route("/login/sso", methods=["GET", "POST"])
def sso_start():
    s = sso_settings()
    if not s:
        return redirect(url_for("login"))
    link = request.method == "POST" and session.get("logged_in")
    if link and not check_password_hash(load_user(session["username"])["password_hash"], request.form.get("current_password", "")):
        flash("Current password is wrong", "error")
        return redirect(url_for("change_password"))
    try:
        meta = _sso_meta(s)
    except Exception as e:
        logger.warning(f"SSO: discovery failed: {e}")
        flash(f"{s.get('name') or 'SSO'} is not reachable", "error")
        return redirect(url_for("change_password" if link else "login"))
    verifier = secrets.token_urlsafe(48)
    session["sso"] = {"state": secrets.token_urlsafe(24), "verifier": verifier, "link": bool(link)}
    q = {"response_type": "code", "client_id": s["client_id"], "scope": "openid profile",
         "redirect_uri": url_for("sso_callback", _external=True), "state": session["sso"]["state"],
         "code_challenge": base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("="),
         "code_challenge_method": "S256"}
    return redirect(meta["authorization_endpoint"] + "?" + urllib.parse.urlencode(q))

@app.route("/login/sso/callback")
def sso_callback():
    st, s = session.pop("sso", None), sso_settings()
    if not st or not s or "code" not in request.args or not hmac.compare_digest(request.args.get("state", ""), st["state"]):
        flash("Single sign-on failed — try again", "error")
        return redirect(url_for("login"))
    try:
        meta = _sso_meta(s)
        tok = requests.post(meta["token_endpoint"], timeout=10, data={
            "grant_type": "authorization_code", "code": request.args["code"], "code_verifier": st["verifier"],
            "redirect_uri": url_for("sso_callback", _external=True),
            "client_id": s["client_id"], "client_secret": s.get("client_secret", "")})
        tok.raise_for_status()
        # userinfo straight from the provider over TLS: no id_token signature to check
        info = requests.get(meta["userinfo_endpoint"], timeout=10, headers={"Authorization": "Bearer " + tok.json()["access_token"]})
        info.raise_for_status()
        sub = str(info.json()["sub"])
    except Exception as e:
        logger.warning(f"SSO: login failed: {e}")
        flash("Single sign-on failed — see the container log", "error")
        return redirect(url_for("login"))
    if st["link"] and session.get("logged_in"):
        with get_db() as conn:
            conn.execute("UPDATE users SET oidc_sub = NULL WHERE oidc_sub = ?", (sub,))
            conn.execute("UPDATE users SET oidc_sub = ? WHERE username = ?", (sub, session["username"]))
            conn.commit()
        flash(f"{s.get('name') or 'SSO'} account linked", "success")
        return redirect(url_for("change_password"))
    with get_db() as conn:
        row = conn.execute("SELECT * FROM users WHERE oidc_sub = ?", (sub,)).fetchone()
    if not row:
        flash(f"This {s.get('name') or 'SSO'} account is not linked — log in with your password and link it under Account", "error")
        return redirect(url_for("login"))
    return _finish_login(dict(row))

@app.route("/logout")
def logout():
    session.clear()
    drop_library_cache()
    return redirect(url_for("login"))

@app.route("/account", methods=["GET", "POST"])
@app.route("/change-password", methods=["GET", "POST"])
@login_required
def change_password():
    username = session["username"]
    user = load_user(username)
    if request.method == "POST":
        action = request.form.get("action")
        pw_ok = check_password_hash(user["password_hash"], request.form.get("current_password", ""))
        if action == "password":
            new_pass = request.form.get("new_password", "")
            if not pw_ok:
                flash("Current password is wrong", "error")
            elif len(new_pass) < 8:
                flash("Password must be at least 8 characters", "error")
            elif new_pass != request.form.get("confirm_password", ""):
                flash("Passwords do not match", "error")
            else:
                update_user_password(username, new_pass)
                flash("Password changed successfully", "success")
        elif action == "2fa_enable" and session.get("2fa_setup"):
            if totp_verify(username, session["2fa_setup"], request.form.get("code", "")):
                set_totp_secret(username, session.pop("2fa_setup"))
                flash("Two-factor authentication enabled", "success")
            else:
                flash("Invalid code" + totp_hint(session["2fa_setup"], request.form.get("code", "")), "error")
        elif action == "passkey_delete":
            if pw_ok:
                with get_db() as conn:
                    conn.execute("DELETE FROM passkeys WHERE id = ? AND username = ?", (request.form.get("id", ""), username))
                    conn.commit()
                flash("Passkey removed", "success")
            else:
                flash("Current password is wrong", "error")
        elif action in ("sso_save", "sso_unlink"):
            if not pw_ok:
                flash("Current password is wrong", "error")
            elif action == "sso_unlink":
                with get_db() as conn:
                    conn.execute("UPDATE users SET oidc_sub = NULL WHERE username = ?", (username,))
                    conn.commit()
                flash("Single sign-on account unlinked", "success")
            else:
                cfg = load_config()
                old = cfg.get("sso") or {}
                cfg["sso"] = {k: request.form.get(k, "").strip() for k in ("issuer", "client_id", "name")}
                # empty secret field = keep the saved one (it is never shown again)
                cfg["sso"]["client_secret"] = request.form.get("client_secret", "") or old.get("client_secret", "")
                save_config(cfg)
                flash("Single sign-on settings saved", "success")
        elif action == "2fa_disable":
            if pw_ok and user.get("totp_secret") and totp_verify(username, user["totp_secret"], request.form.get("code", "")):
                set_totp_secret(username, None)
                flash("Two-factor authentication disabled", "success")
            else:
                flash("Wrong password or code", "error")
        return redirect(url_for("change_password"))
    sso = load_config().get("sso") or {}
    ctx = {"passkeys": user_passkeys(username), "host": rp_id(), "sso": sso, "sso_linked": bool(user.get("oidc_sub")),
           "sso_ready": bool(sso_settings()), "sso_callback": url_for("sso_callback", _external=True)}
    if user.get("totp_secret"):
        return render_template("account.html", enabled=True, **ctx)
    import segno  # only needed on this page
    secret = session.setdefault("2fa_setup", base64.b32encode(secrets.token_bytes(20)).decode())
    # the host in the name tells apart entries of several Erasarr instances (or a test one) in the authenticator app
    issuer = urllib.parse.quote(f"Erasarr ({rp_id()})")
    uri = f"otpauth://totp/{issuer}:{urllib.parse.quote(username)}?secret={secret}&issuer={issuer}"
    return render_template("account.html", enabled=False, setup_secret=secret, **ctx,
                           qr_svg=segno.make(uri, error="m").svg_inline(scale=4, border=1))


# ─────────────────────────────────────────────
#  Routes - Dashboard
# ─────────────────────────────────────────────

@app.route("/")
@login_required
def dashboard():
    import re as _re
    cfg = load_config()
    run_log = load_run_log()
    state = {}
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f:
            state = json.load(f)

    def _build_pending_groups(source_dict):
        by_show = {}
        movies = []
        for _key, item in source_dict.items():
            itype = item.get("type", "")
            if itype in ("episode", "emby_episode", "server_episode"):
                title = item.get("title", "")
                m = _re.match(r"^(.*) S(\d+)E(\d+)$", title)
                series_name = m.group(1) if m else title
                if series_name not in by_show:
                    by_show[series_name] = {"rule": item.get("rule", ""), "seasons": {}, "type": itype}
                s, e = item.get("season") or 0, item.get("episode") or 0
                by_show[series_name]["seasons"].setdefault(s, []).append(e)
            else:
                movies.append({"title": item.get("title", ""), "watched_at": item.get("watched_at", ""), "rule": item.get("rule", "")})
        for show in by_show.values():
            for season in show["seasons"]:
                show["seasons"][season] = sorted(show["seasons"][season])
        return by_show, movies

    # Build pending_by_show: group episode/emby_episode pending items by series name
    pending_by_show, pending_movies = _build_pending_groups(state.get("pending", {}))
    preview_by_show, preview_movies = _build_pending_groups(state.get("dry_run_preview", {}))

    # Processed counts by time window
    now = datetime.now()
    cutoff_7d  = now - timedelta(days=7)
    cutoff_30d = now - timedelta(days=30)
    processed_7d = processed_30d = 0
    freed_bytes_movies = freed_bytes_episodes = freed_bytes_total = 0
    freed_movies_count = freed_episodes_count = 0
    for item in state.get("processed", {}).values():
        ts = item.get("processed_at", "")
        if not ts:
            continue
        try:
            item_dt = datetime.fromisoformat(ts)
        except (ValueError, TypeError):
            continue
        if item_dt >= cutoff_7d:
            processed_7d += 1
        if item_dt >= cutoff_30d:
            processed_30d += 1
        size = item.get("size_bytes", 0) or 0
        if size > 0:
            freed_bytes_total += size
            if item.get("type") == "movie":
                freed_bytes_movies += size
                freed_movies_count += 1
            elif item.get("type") == "episode":
                freed_bytes_episodes += size
                freed_episodes_count += 1
    scheduled_jobs = []
    for job in scheduler.get_jobs():
        if job.id.startswith("monitor") and job.next_run_time:
            if job.id == "monitor_global":
                label = "All actions (default schedule)"
            else:
                rule_id = job.id[len("monitor_rule_"):]
                label = next((r["name"] for r in cfg.get("action_rules", []) if r["id"] == rule_id), rule_id)
            scheduled_jobs.append({"label": label, "next_run": job.next_run_time})
    scheduled_jobs.sort(key=lambda x: x["next_run"])

    return render_template("dashboard.html",
        cfg=cfg,
        run_log=run_log,
        state=state,
        pending_by_show=pending_by_show,
        pending_movies=pending_movies,
        preview_by_show=preview_by_show,
        preview_movies=preview_movies,
        scheduled_jobs=scheduled_jobs,
        processed_7d=processed_7d,
        processed_30d=processed_30d,
        freed_bytes_total=freed_bytes_total,
        freed_bytes_movies=freed_bytes_movies,
        freed_bytes_episodes=freed_bytes_episodes,
        freed_movies_count=freed_movies_count,
        freed_episodes_count=freed_episodes_count,
    )


# ─────────────────────────────────────────────
#  Routes - Media Servers
# ─────────────────────────────────────────────

@app.route("/servers", methods=["GET", "POST"])
@login_required
def servers():
    cfg = load_config()
    if request.method == "POST":
        action = request.form.get("action")

        if action == "add_server":
            cfg["media_servers"].append({
                "id": secrets.token_hex(4),
                "name": request.form.get("name", ""),
                "type": request.form.get("type", "jellyfin"),
                "address": request.form.get("address", "").rstrip("/"),
                "api_key": request.form.get("api_key", ""),
                "enabled": True,
            })
            save_config(cfg)
            flash("Media server added", "success")

        elif action == "remove_server":
            sid = request.form.get("server_id")
            cfg["media_servers"] = [s for s in cfg["media_servers"] if s.get("id") != sid]
            save_config(cfg)
            flash("Media server removed", "success")

        elif action == "toggle_server":
            sid = request.form.get("server_id")
            for s in cfg["media_servers"]:
                if s.get("id") == sid:
                    s["enabled"] = not s.get("enabled", True)
            save_config(cfg)

        return redirect(url_for("servers"))
    return render_template("servers.html", cfg=cfg)

@app.route("/api/test-server", methods=["POST"])
@login_required
def api_test_server():
    data = request.json
    stype = data.get("type", "jellyfin")
    address = data.get("address", "").rstrip("/")
    api_key = data.get("api_key", "")
    if stype == "emby":
        client = EmbyClient(address, api_key)
    else:
        client = JellyfinClient(address, api_key)
    ok, msg = client.test_connection()
    return jsonify({"ok": ok, "msg": msg})

@app.route("/api/server-users", methods=["POST"])
@login_required
def api_server_users():
    data = request.json
    stype = data.get("type", "jellyfin")
    address = data.get("address", "").rstrip("/")
    api_key = data.get("api_key", "")
    if stype == "emby":
        client = EmbyClient(address, api_key)
    else:
        client = JellyfinClient(address, api_key)
    try:
        users = client.get_users()
        return jsonify({"ok": True, "users": users})
    except Exception as e:
        return jsonify({"ok": False, "msg": str(e)})


# ─────────────────────────────────────────────
#  Routes - Arr Apps
# ─────────────────────────────────────────────

@app.route("/arr", methods=["GET", "POST"])
@login_required
def arr():
    cfg = load_config()
    if request.method == "POST":
        action = request.form.get("action")

        if action == "add_radarr":
            cfg.setdefault("radarr_instances", []).append({
                "id": secrets.token_hex(4),
                "name": request.form.get("radarr_name", "Radarr"),
                "address": request.form.get("radarr_address", "").rstrip("/"),
                "api_key": request.form.get("radarr_api_key", ""),
                "enabled": True,
            })
            save_config(cfg)
            flash("Radarr instance added", "success")

        elif action == "remove_radarr":
            rid = request.form.get("radarr_id")
            cfg["radarr_instances"] = [r for r in cfg.get("radarr_instances", []) if r.get("id") != rid]
            save_config(cfg)
            flash("Radarr instance removed", "success")

        elif action == "toggle_radarr":
            rid = request.form.get("radarr_id")
            for r in cfg.get("radarr_instances", []):
                if r.get("id") == rid:
                    r["enabled"] = not r.get("enabled", True)
            save_config(cfg)

        elif action == "add_sonarr":
            cfg.setdefault("sonarr_instances", []).append({
                "id": secrets.token_hex(4),
                "name": request.form.get("sonarr_name", "Sonarr"),
                "address": request.form.get("sonarr_address", "").rstrip("/"),
                "api_key": request.form.get("sonarr_api_key", ""),
                "enabled": True,
            })
            save_config(cfg)
            flash("Sonarr instance added", "success")

        elif action == "remove_sonarr":
            sid = request.form.get("sonarr_id")
            cfg["sonarr_instances"] = [s for s in cfg.get("sonarr_instances", []) if s.get("id") != sid]
            save_config(cfg)
            flash("Sonarr instance removed", "success")

        elif action == "toggle_sonarr":
            sid = request.form.get("sonarr_id")
            for s in cfg.get("sonarr_instances", []):
                if s.get("id") == sid:
                    s["enabled"] = not s.get("enabled", True)
            save_config(cfg)

        return redirect(url_for("arr"))
    return render_template("arr.html", cfg=cfg)

@app.route("/api/test-radarr", methods=["POST"])
@login_required
def api_test_radarr():
    data = request.json
    client = RadarrClient(data.get("address", ""), data.get("api_key", ""))
    ok, msg = client.test_connection()
    return jsonify({"ok": ok, "msg": msg})

@app.route("/api/test-sonarr", methods=["POST"])
@login_required
def api_test_sonarr():
    data = request.json
    client = SonarrClient(data.get("address", ""), data.get("api_key", ""))
    ok, msg = client.test_connection()
    return jsonify({"ok": ok, "msg": msg})

@app.route("/api/radarr-tags", methods=["POST"])
@login_required
def api_radarr_tags():
    data = request.json
    client = RadarrClient(data.get("address", ""), data.get("api_key", ""))
    try:
        tags = client.get_tags()
        return jsonify({"ok": True, "tags": [t["label"] for t in tags]})
    except Exception as e:
        return jsonify({"ok": False, "msg": str(e)})

@app.route("/api/sonarr-tags", methods=["POST"])
@login_required
def api_sonarr_tags():
    data = request.json
    client = SonarrClient(data.get("address", ""), data.get("api_key", ""))
    try:
        tags = client.get_tags()
        return jsonify({"ok": True, "tags": [t["label"] for t in tags]})
    except Exception as e:
        return jsonify({"ok": False, "msg": str(e)})

@app.route("/api/update-server", methods=["POST"])
@login_required
def api_update_server():
    data = request.json
    sid = data.get("id", "")
    cfg = load_config()
    for server in cfg.get("media_servers", []):
        if server["id"] == sid:
            server["name"] = data.get("name", server["name"])
            server["type"] = data.get("type", server["type"])
            server["address"] = data.get("address", server["address"]).rstrip("/")
            server["api_key"] = data.get("api_key", server["api_key"])
            break
    save_config(cfg)
    return jsonify({"ok": True})

@app.route("/api/update-sonarr", methods=["POST"])
@login_required
def api_update_sonarr():
    data = request.json
    sid = data.get("id", "")
    cfg = load_config()
    for sonarr in cfg.get("sonarr_instances", []):
        if sonarr["id"] == sid:
            sonarr["name"] = data.get("name", sonarr["name"])
            sonarr["address"] = data.get("address", sonarr["address"]).rstrip("/")
            sonarr["api_key"] = data.get("api_key", sonarr["api_key"])
            break
    save_config(cfg)
    return jsonify({"ok": True})

@app.route("/api/toggle-sonarr", methods=["POST"])
@login_required
def api_toggle_sonarr():
    data = request.json
    sid = data.get("id", "")
    cfg = load_config()
    for sonarr in cfg.get("sonarr_instances", []):
        if sonarr["id"] == sid:
            field = "review_only" if data.get("field") == "review_only" else "enabled"
            sonarr[field] = not sonarr.get(field, field == "enabled")
            break
    save_config(cfg)
    return jsonify({"ok": True})

@app.route("/api/toggle-radarr", methods=["POST"])
@login_required
def api_toggle_radarr():
    data = request.json or {}
    rid = data.get("id", "")
    cfg = load_config()
    for r in cfg.get("radarr_instances", []):
        if r.get("id") == rid:
            field = "review_only" if data.get("field") == "review_only" else "enabled"
            r[field] = not r.get(field, field == "enabled")
            break
    save_config(cfg)
    return jsonify({"ok": True})

@app.route("/api/update-radarr", methods=["POST"])
@login_required
def api_update_radarr():
    data = request.json
    rid = data.get("id", "")
    cfg = load_config()
    for r in cfg.get("radarr_instances", []):
        if r["id"] == rid:
            r["name"] = data.get("name", r["name"])
            r["address"] = data.get("address", r["address"]).rstrip("/")
            r["api_key"] = data.get("api_key", r["api_key"])
            break
    save_config(cfg)
    return jsonify({"ok": True})

@app.route("/api/add-server", methods=["POST"])
@login_required
def api_add_server():
    data = request.json or {}
    cfg = load_config()
    cfg["media_servers"].append({
        "id": secrets.token_hex(4),
        "name": data.get("name", "").strip(),
        "type": data.get("type", "jellyfin"),
        "address": data.get("address", "").rstrip("/"),
        "api_key": data.get("api_key", ""),
        "enabled": True,
    })
    save_config(cfg)
    return jsonify({"ok": True})

@app.route("/api/add-arr", methods=["POST"])
@login_required
def api_add_arr():
    data = request.json or {}
    arr_type = data.get("arr_type", "radarr")
    cfg = load_config()
    entry = {
        "id": secrets.token_hex(4),
        "name": data.get("name", "").strip() or arr_type.capitalize(),
        "address": data.get("address", "").rstrip("/"),
        "api_key": data.get("api_key", ""),
        "enabled": True,
        "review_only": bool(data.get("review_only")),
    }
    if arr_type == "sonarr":
        cfg.setdefault("sonarr_instances", []).append(entry)
    else:
        cfg.setdefault("radarr_instances", []).append(entry)
    save_config(cfg)
    return jsonify({"ok": True})

# ─────────────────────────────────────────────
#  Routes - Action Rules
# ─────────────────────────────────────────────

def _rule_from_request(data: dict, existing: dict = None) -> dict:
    base = existing or {}
    if data.get("all_users", True if not data.get("applies_to_users") else False):
        applies_to_users = []
    else:
        applies_to_users = data.get("applies_to_users", base.get("applies_to_users", []))
    if data.get("all_servers", True if not data.get("applies_to_servers") else False):
        applies_to_servers = []
    else:
        applies_to_servers = data.get("applies_to_servers", base.get("applies_to_servers", []))
    sched_in = data.get("schedule", {})
    if sched_in.get("use_global", True):
        rule_schedule = {"use_global": True}
    else:
        rule_schedule = {
            "use_global": False,
            "mode": sched_in.get("mode", "manual"),
            "interval_hours": int(sched_in.get("interval_hours") or 24),
            "cron": sched_in.get("cron", "0 3 * * *"),
            "day_of_month": int(sched_in.get("day_of_month") or 1),
        }
    return {
        "id": base.get("id", secrets.token_hex(4)),
        "name": data.get("name") or base.get("name", "Unnamed Rule"),
        "enabled": base.get("enabled", True),
        "applies_to_users": applies_to_users,
        "applies_to_servers": applies_to_servers,
        "content_type": data.get("content_type", base.get("content_type", "all")),
        "precondition_tag": data.get("precondition_tag", base.get("precondition_tag", "")).strip(),
        "schedule": rule_schedule,
        "actions": {
            "unmonitor": bool(data.get("unmonitor", False)),
            "delete_file": bool(data.get("delete_file", False)),
            "delete_from_emby": bool(data.get("delete_from_emby", False)),
            "require_all_users_watched": bool(data.get("require_all_users_watched", False)),
            "keep_last_by_watch_time": bool(data.get("keep_last_by_watch_time", False)),
            "add_tag": (data.get("add_tag") or "").strip(),
            "delay_days": int(data.get("delay_days") or 0),
            "keep_last_episodes": int(data.get("keep_last_episodes") or 0),
            "force_delete_older_if_newer_watched": bool(data.get("force_delete_older_if_newer_watched", False)),
            "unmonitor_season": bool(data.get("unmonitor_season", False)),
            "force_unmonitor_season": bool(data.get("unmonitor_season", False) and data.get("force_unmonitor_season", False)),
        },
    }

@app.route("/api/rules", methods=["POST"])
@login_required
def api_add_rule():
    rule = _rule_from_request(request.json or {})
    cfg = load_config()
    cfg.setdefault("action_rules", []).append(rule)
    save_config(cfg)
    reschedule(cfg)
    return jsonify({"ok": True, "rule": rule})

@app.route("/api/rules/<rule_id>", methods=["POST"])
@login_required
def api_update_rule(rule_id):
    cfg = load_config()
    for i, rule in enumerate(cfg.get("action_rules", [])):
        if rule["id"] == rule_id:
            cfg["action_rules"][i] = _rule_from_request(request.json or {}, existing=rule)
            break
    save_config(cfg)
    reschedule(cfg)
    return jsonify({"ok": True})

@app.route("/api/rules/<rule_id>/delete", methods=["POST"])
@login_required
def api_delete_rule(rule_id):
    cfg = load_config()
    cfg["action_rules"] = [r for r in cfg.get("action_rules", []) if r["id"] != rule_id]
    save_config(cfg)
    reschedule(cfg)
    return jsonify({"ok": True})

@app.route("/api/rules/<rule_id>/toggle", methods=["POST"])
@login_required
def api_toggle_rule(rule_id):
    cfg = load_config()
    for rule in cfg.get("action_rules", []):
        if rule["id"] == rule_id:
            rule["enabled"] = not rule.get("enabled", True)
            break
    save_config(cfg)
    reschedule(cfg)
    return jsonify({"ok": True})


# ─────────────────────────────────────────────
#  Routes - Rules & Schedule
# ─────────────────────────────────────────────

@app.route("/settings", methods=["GET", "POST"])
@login_required
def settings():
    cfg = load_config()

    # Build full user list from all configured servers
    all_users = []
    for server in cfg.get("media_servers", []):
        if not server.get("enabled"):
            continue
        try:
            stype = server.get("type", "jellyfin")
            if stype == "emby":
                client = EmbyClient(server["address"], server["api_key"], server.get("name"))
            else:
                client = JellyfinClient(server["address"], server["api_key"], server.get("name"))
            users = client.get_users()
            for u in users:
                all_users.append({
                    "server_id": server["id"],
                    "server_name": server.get("name", stype),
                    "user_id": u["id"],
                    "user_name": u["name"],
                    "key": f"{server['id']}:{u['id']}"
                })
        except Exception as e:
            logger.warning(f"Could not fetch users from {server.get('name')}: {e}")

    if request.method == "POST":
        action = request.form.get("action")

        if action == "save_schedule":
            cfg["schedule"] = {
                "mode": request.form.get("schedule_mode", "manual"),
                "interval_hours": int(request.form.get("interval_hours", 24) or 24),
                "cron": request.form.get("cron_expr", "0 3 * * *"),
                "day_of_month": int(request.form.get("day_of_month", 1) or 1),
            }
            save_config(cfg)
            reschedule(cfg)
            flash("Schedule saved", "success")

        elif action == "save_review":
            cfg["review_enabled"] = request.form.get("review_enabled") == "1"
            save_config(cfg)
            if not cfg["review_enabled"]:  # off = start fresh next time: saved keep/delete decisions are deleted
                with get_db() as conn:
                    conn.execute("DELETE FROM decisions")
            flash("Library Review turned on: it's in the menu now" if cfg["review_enabled"] else "Library Review turned off, its saved decisions deleted. Turn it back on here, under Library Review", "success")

        return redirect(url_for("settings"))

    return render_template("settings.html", cfg=cfg, all_users=all_users)


# ─────────────────────────────────────────────
#  Routes - Run
# ─────────────────────────────────────────────

@app.route("/run", methods=["POST"])
@login_required
def run_now():
    dry_run = request.form.get("dry_run") == "1"
    cfg = load_config()
    monitor = ErasarrMonitor(cfg, STATE_FILE)
    log = monitor.run(dry_run=dry_run)
    save_run_log(log)
    flash(f"Run complete ({'dry run' if dry_run else 'live'}). Check the log below.", "success")
    return redirect(url_for("dashboard"))

# ─────────────────────────────────────────────
#  Routes - Library Review (swipe / list keep-or-delete)
# ─────────────────────────────────────────────

ARR_KINDS = {"movie": ("radarr_instances", RadarrClient, "/movie"), "series": ("sonarr_instances", SonarrClient, "/series")}

def _poster(images) -> str:
    # remoteUrl (TMDB/TVDB) so the browser never needs the arr API key; local MediaCover would
    return next((i["remoteUrl"] for i in images or [] if i.get("coverType") == "poster" and i.get("remoteUrl")), "")

def media_client(server: dict):
    cls = JellyfinClient if server.get("type") == "jellyfin" else EmbyClient
    return cls(server["address"], server["api_key"], server.get("name", ""))

def _resolution(media_sources) -> str:
    """Jellyfin/Emby file info → 2160p/1080p/720p/SD, by width (a 1920x800 film is still 1080p)."""
    for src in media_sources or []:
        for st in src.get("MediaStreams") or []:
            if st.get("Type") == "Video" and st.get("Width"):
                w = st["Width"]
                return "2160p" if w >= 3200 else "1080p" if w >= 1800 else "720p" if w >= 1200 else "SD"
    return ""


def load_library(cfg: dict):
    """Everything on disk in the enabled Radarr/Sonarr instances, plus what the enabled media servers have that
    Radarr/Sonarr don't know (matched by IMDb/TMDB/TVDB id), trimmed to what the review page shows."""
    with get_db() as conn:
        decided = dict(conn.execute("SELECT key, decision FROM decisions").fetchall())
    items, errors, known = [], [], set()  # known: ("imdb"|"tmdb"|"tvdb", id) of everything in Radarr/Sonarr
    item_ids = []  # (item, its ids): to attach who watched it once the media servers are read
    seen = {}      # ("imdb"|"tmdb"|"tvdb", id) → {user: set of watched episodes, or {"movie"}}
    server_rating = {}  # ("imdb"|"tmdb"|"tvdb", id) → media server rating: for what Radarr/Sonarr has no rating for
    users = set()
    for kind, (cfg_key, client_cls, path) in ARR_KINDS.items():
        for inst in cfg.get(cfg_key, []):
            if not inst.get("enabled"):
                continue
            try:
                data = client_cls(inst["address"], inst["api_key"])._get(path)
            except Exception as e:
                errors.append(f"{inst.get('name', kind)}: {e}")
                continue
            for m in data:
                ids = {(id_name, str(m[id_name + "Id"])) for id_name in ("imdb", "tmdb", "tvdb") if m.get(id_name + "Id")}
                known |= ids
                size = m.get("sizeOnDisk") or (m.get("statistics") or {}).get("sizeOnDisk") or 0
                if not size:
                    continue  # nothing on disk, nothing to clean up
                r = m.get("ratings") or {}
                # Radarr: imdb is often there with value 0 (new film, no votes yet): first source with a real value
                rating = next((v for k in ("imdb", "tmdb", "trakt") if (v := (r.get(k) or {}).get("value"))), 0) if kind == "movie" else r.get("value")
                key = f"{kind}:{inst['id']}:{m['id']}"
                seasons = [{"key": f"{key}:s{s['seasonNumber']}", "n": s["seasonNumber"], "size": st["sizeOnDisk"],
                            "files": st.get("episodeFileCount", 0), "decision": decided.get(f"{key}:s{s['seasonNumber']}")}
                           for s in m.get("seasons") or [] if (st := s.get("statistics") or {}).get("sizeOnDisk")]
                item_ids.append((len(items), ids))
                items.append({
                    "episodes": sum(sn["files"] for sn in seasons if sn["n"]),  # show total: specials left out, they're their own row
                    "key": key, "kind": kind, "title": m.get("title", ""), "year": m.get("year") or "",
                    "genres": m.get("genres") or [], "rating": round(rating or 0, 1), "size": size,
                    "poster": _poster(m.get("images")), "overview": (m.get("overview") or "")[:500],
                    "added": m.get("added", ""), "instance": inst.get("name", ""), "decision": decided.get(key), "seasons": seasons,
                    "folder": os.path.dirname((m.get("path") or "").rstrip("/")),
                    "status": (m.get("status") or "").lower() if kind == "series" else "",  # continuing/ended/upcoming
                    # movies: Radarr's file quality (Bluray-1080p); shows: none (would need a request per show)
                    "quality": ((((m.get("movieFile") or {}).get("quality") or {}).get("quality") or {}).get("name") or "") if kind == "movie" else "",
                })
    for server in cfg.get("media_servers", []):
        if not server.get("enabled"):
            continue
        client = media_client(server)
        try:
            data = client.get_library()
        except Exception as e:
            errors.append(f"{server.get('name', 'media server')}: {e}")
            continue
        lib_ids = {m["Id"]: {(k.lower(), str(v)) for k, v in (m.get("ProviderIds") or {}).items() if v} for m in data}
        for m in data:
            if m.get("CommunityRating"):
                for i in lib_ids[m["Id"]]:
                    server_rating.setdefault(i, m["CommunityRating"])
        # who watched what: one request per user, all time (ponytail: no cache, re-read on every library load)
        try:
            for u in client.get_users():
                users.add(u["name"])
                for w in client.get_watched_items(u["id"]):
                    if w["type"] == "Movie":
                        ids = lib_ids.get(w["item_id"]) or ({("imdb", w["imdb_id"])} if w["imdb_id"] else set())
                        ep = "movie"
                    elif not w.get("path"):
                        continue  # "missing" placeholder of a deleted episode: no file, but the played mark can stay on it
                    else:
                        tvdb = w.get("series_tvdb_id")
                        ids = lib_ids.get(w.get("series_id")) or ({("tvdb", str(tvdb))} if tvdb else set())
                        ep = (w.get("season"), w.get("episode"))
                    for i in ids:
                        seen.setdefault(i, {}).setdefault(u["name"], set()).add(ep)
        except Exception as e:
            errors.append(f"{server.get('name', 'media server')}: watched: {e}")
        for m in data:
            ids = lib_ids[m["Id"]]
            if ids & known:
                continue  # Radarr/Sonarr has it, or an earlier media server listed it (shared media folder): once is enough
            known |= ids
            kind = "movie" if m.get("Type") == "Movie" else "series"
            path = m.get("Path") or ""
            key = f"media:{server.get('id', '')}:{m['Id']}"
            item_ids.append((len(items), ids))
            items.append({"episodes": 0,
                "key": key, "kind": kind, "title": m.get("Name", ""), "year": m.get("ProductionYear") or "",
                "genres": m.get("Genres") or [], "rating": round(m.get("CommunityRating") or 0, 1),
                "size": sum(s.get("Size") or 0 for s in m.get("MediaSources") or []),  # series: unknown (0)
                "poster": url_for("api_poster", server_id=server.get("id", ""), item_id=m["Id"]),
                "overview": (m.get("Overview") or "")[:500], "added": m.get("DateCreated", ""), "decision": decided.get(key),
                "instance": server.get("name", ""), "seasons": [], "noarr": True,
                "status": (m.get("Status") or "").lower() if kind == "series" else "",
                "quality": _resolution(m.get("MediaSources")),
                # movie Path is the file (…/Movies/Title (Year)/file.mkv), series Path the show folder
                "folder": os.path.dirname(os.path.dirname(path) if kind == "movie" else path.rstrip("/")),
            })
    for n, ids in item_ids:
        if not items[n]["rating"]:
            items[n]["rating"] = round(next((server_rating[i] for i in ids if i in server_rating), 0), 1)
        by_user = {}  # an item can be known by several ids (imdb + tmdb): count each episode once
        for i in ids:
            for user, eps in seen.get(i, {}).items():
                by_user.setdefault(user, set()).update(eps)
        # a show: regular episodes only (a watched special doesn't bring S1–Sx closer to done); a movie: {"movie"}
        items[n]["watched"] = {u: c for u, e in sorted(by_user.items()) if (c := sum(1 for x in e if x == "movie" or x[0]))}
        for sn in items[n]["seasons"]:  # per season: episodes of that season each user played
            sn["watched"] = {u: c for u, e in sorted(by_user.items()) if (c := sum(1 for x in e if x[0] == sn["n"]))}
    return items, errors, sorted(users, key=str.lower)

@app.route("/api/poster/<server_id>/<item_id>")
@login_required
def api_poster(server_id, item_id):
    """Media server poster through Erasarr: the browser often can't reach the server's address (docker network)."""
    server = next((s for s in load_config().get("media_servers", []) if s.get("id") == server_id), None)
    if not server or not re.fullmatch(r"[0-9A-Za-z-]+", item_id):
        return "", 404
    try:
        content, ctype = media_client(server).get_poster(item_id)
    except Exception:
        return "", 404
    return content, 200, {"Content-Type": ctype, "Cache-Control": "private, max-age=86400"}

@app.route("/review")
@login_required
def review():
    return render_template("review.html")

def _library_file(cfg: dict) -> str:
    """The library as a JSON file in DATA_DIR (runs in the child): the web process streams it, never holds it."""
    items, errors, users = load_library(cfg)
    sources = sum(1 for k in ("radarr_instances", "sonarr_instances", "media_servers") for i in cfg.get(k, []) if i.get("enabled"))
    fd, path = tempfile.mkstemp(prefix=".library-", suffix=".json", dir=DATA_DIR)
    with os.fdopen(fd, "w") as f:
        json.dump({"items": items, "errors": errors, "sources": sources, "users": users, "loaded_at": time.time()}, f)
    return path

def _in_child(fn, *args):
    """Run fn in a forked child process and return its result. A library load is thousands of small objects: freed,
    they stay in the process (2.3.0 measured ~130 MB after a load vs ~80 MB idle; malloc_trim did not help). In a child
    they vanish when it exits. Results come back pickled through a pipe: keep them small (a file path, not the data).
    fork, not spawn: importing this module starts the scheduler. The child has only this thread, so no jobs run there."""
    ctx = multiprocessing.get_context("fork")
    recv, send = ctx.Pipe(duplex=False)
    def run():
        try:
            send.send((True, fn(*args)))
        except Exception as e:
            send.send((False, f"{type(e).__name__}: {e}"))
    proc = ctx.Process(target=run, daemon=True)
    proc.start()
    send.close()
    try:
        ok, result = recv.recv()  # before join: a big result would block the child on a full pipe
    except EOFError:
        ok, result = False, f"library process ended unexpectedly (exit code {proc.exitcode})"
    finally:
        recv.close()
        proc.join()
    if not ok:
        raise RuntimeError(result)
    return result

@app.route("/api/library")
@login_required
def api_library():
    """?refresh=1: read Radarr/Sonarr/media servers again; else the saved library if there is one.
    Decisions in it may be old: the page takes them from GET /api/decisions."""
    if not request.args.get("refresh"):
        try:
            return send_file(open(LIBRARY_CACHE, "rb"), mimetype="application/json", max_age=0)
        except FileNotFoundError:
            pass
    try:
        path = _in_child(_library_file, load_config())
    except RuntimeError as e:
        logger.error("Library Review: %s", e)
        return jsonify({"items": [], "errors": [str(e)], "sources": 1, "users": []})
    f = open(path, "rb")
    os.replace(path, LIBRARY_CACHE)  # the open file stays readable even if the cache is dropped meanwhile
    return send_file(f, mimetype="application/json", max_age=0)

@app.route("/api/decisions", methods=["GET", "POST"])
@login_required
def api_decisions():
    if request.method == "GET":  # key → keep/delete: always current, the saved library's may be old
        with get_db() as conn:
            return jsonify(dict(conn.execute("SELECT key, decision FROM decisions").fetchall()))
    """{items: [{key, title}], decision: "keep" | "delete" | null (forget)}"""
    data = request.get_json(silent=True) or {}
    decision, items = data.get("decision"), data.get("items") or []
    if decision not in ("keep", "delete", None):
        return jsonify({"ok": False, "error": "bad decision"}), 400
    with get_db() as conn:
        for it in items:
            if decision:
                conn.execute("INSERT INTO decisions (key, decision, title) VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE "
                             "SET decision = excluded.decision, decided_at = datetime('now')",
                             (str(it["key"]), decision, str(it.get("title", ""))))
            else:
                conn.execute("DELETE FROM decisions WHERE key = ?", (str(it["key"]),))
        conn.commit()
    return jsonify({"ok": True})

@app.route("/api/review/delete", methods=["POST"])
@login_required
def api_review_delete():
    """{keys: [...], mode: "unmonitor" | "remove", exclude: bool}
    unmonitor: delete files, unmonitor, keep the entry (history) in Radarr/Sonarr — always used for seasons
    remove:    remove from Radarr/Sonarr together with the files (exclude: add an import list exclusion)"""
    data = request.get_json(silent=True) or {}
    cfg, exclude, remove = load_config(), bool(data.get("exclude")), data.get("mode") == "remove"
    deleted, failed = [], []
    for key in data.get("keys") or []:
        try:
            kind, inst_id, item_id, *season = str(key).split(":")  # series:<inst>:<id>:s<N> = one season
            if kind == "media":  # not in Radarr/Sonarr: only the media server can delete it (files included)
                server = next(s for s in cfg.get("media_servers", []) if s.get("id") == inst_id)
                r = media_client(server).delete_item(item_id)
                r.raise_for_status()
                deleted.append(key)
                logger.info(f"Library review: {key}: deleted on {server.get('name')}")
                continue
            cfg_key, client_cls, _ = ARR_KINDS[kind]
            inst = next(i for i in cfg.get(cfg_key, []) if i.get("id") == inst_id)
            client = client_cls(inst["address"], inst["api_key"])
            if season:
                client.unmonitor_and_delete_files(int(item_id), int(season[0].removeprefix("s")))
            elif remove:
                (client.delete_movie if kind == "movie" else client.delete_series)(int(item_id), exclude)
            else:
                client.unmonitor_and_delete_files(int(item_id))
        except Exception as e:
            logger.warning(f"Library review: delete {key} failed: {e}")
            failed.append({"key": key, "error": str(e) or type(e).__name__})
            continue
        how = "removed from arr" + (" + import exclusion" if exclude else "") if remove and not season else "files deleted, unmonitored"
        logger.info(f"Library review: {key}: {how}")
        deleted.append(key)
    with get_db() as conn:
        conn.executemany("DELETE FROM decisions WHERE key = ? OR key LIKE ? || ':s%'", [(k, k) for k in deleted])
    if deleted:
        drop_library_cache()  # else a reload would list what's gone
        conn.commit()
    return jsonify({"ok": not failed, "deleted": deleted, "failed": failed})

@app.route("/health")
def health():
    return jsonify({"status": "ok"}), 200

@app.route("/api/state")
@login_required
def api_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f:
            return jsonify(json.load(f))
    return jsonify({})

@app.route("/api/clear-state", methods=["POST"])
@login_required
def api_clear_state():
    if os.path.exists(STATE_FILE):
        os.remove(STATE_FILE)
    flash("State cleared", "success")
    return redirect(url_for("dashboard"))


@app.route("/api/clear-processed", methods=["POST"])
@login_required
def api_clear_processed():
    """Clear only non-deletion processed entries (kept-on-disk), preserving real deletions and stats."""
    state = StateTracker(STATE_FILE)
    state.state["processed"] = {
        k: v for k, v in state.state.get("processed", {}).items()
        if (v.get("size_bytes") or 0) > 0
    }
    state.state["pending"] = {}
    state.state["dry_run_preview"] = {}
    state.save()
    flash("History cleared (deletions and stats preserved)", "success")
    return redirect(url_for("dashboard"))


# ─────────────────────────────────────────────
#  Routes - Config Backup / Restore
# ─────────────────────────────────────────────

@app.route("/api/export-config")
@login_required
def export_config():
    import io
    cfg = load_config()
    buf = io.BytesIO(json.dumps(cfg, indent=2).encode("utf-8"))
    buf.seek(0)
    from flask import send_file
    return send_file(buf, mimetype="application/json", as_attachment=True,
                     download_name="erasarr-config.json")

@app.route("/api/import-config", methods=["POST"])
@login_required
def import_config():
    f = request.files.get("config_file")
    if not f:
        return jsonify({"ok": False, "error": "No file uploaded"}), 400
    try:
        cfg = json.loads(f.read().decode("utf-8"))
    except Exception as exc:
        return jsonify({"ok": False, "error": f"Invalid JSON: {exc}"}), 400
    if not isinstance(cfg, dict):
        return jsonify({"ok": False, "error": "Config must be a JSON object"}), 400
    cfg = _migrate_config(cfg)
    if "sso" not in cfg and load_config().get("sso"):  # an older export: keep the single sign-on settings
        cfg["sso"] = load_config()["sso"]
    save_config(cfg)
    reschedule(cfg)
    return jsonify({"ok": True})


# ─────────────────────────────────────────────
#  Entry Point
# ─────────────────────────────────────────────

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
