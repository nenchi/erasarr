#!/usr/bin/env python3
"""
Erasarr CLI - Run from command line or cron
Usage:
  python cli.py                  # Normal run
  python cli.py --dry-run        # Preview only, no changes
  python cli.py --data /path     # Custom data directory
  python cli.py --disable-2fa admin       # Lost the authenticator device: turn 2FA off for that user
  python cli.py --disable-passkeys admin  # Lost a passkey device: remove all passkeys of that user
"""

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime

from monitor import ErasarrMonitor

DATA_DIR = os.environ.get("DATA_DIR", "./data")

def load_config_from_db(db_file: str) -> dict:
    if not os.path.exists(db_file):
        return None
    conn = sqlite3.connect(db_file)
    row = conn.execute("SELECT data FROM config WHERE id = 1").fetchone()
    conn.close()
    return json.loads(row[0]) if row else None

def main():
    parser = argparse.ArgumentParser(description="Erasarr CLI")
    parser.add_argument("--dry-run", action="store_true", help="Preview actions without making changes")
    parser.add_argument("--data", default=DATA_DIR, help="Path to data directory")
    parser.add_argument("--disable-2fa", metavar="USER", help="Turn off two-factor login for USER and exit")
    parser.add_argument("--disable-passkeys", metavar="USER", help="Remove all passkeys of USER and exit")
    parser.add_argument("--state", default=None, help="Path to state.json (default: <data>/state.json)")
    args = parser.parse_args()
    # Resolve after parsing so --state follows a custom --data instead of the
    # module-level default (which is fixed to DATA_DIR/./data at import time).
    state_file = args.state or os.path.join(args.data, "state.json")

    db_file = os.path.join(args.data, "erasarr.db")
    if args.disable_2fa and args.disable_passkeys and args.disable_2fa != args.disable_passkeys:
        parser.error("--disable-2fa and --disable-passkeys must name the same user")
    user = args.disable_2fa or args.disable_passkeys
    if user:
        if not os.path.exists(db_file):
            sys.exit(f"ERROR: Database not found at {db_file}")
        with sqlite3.connect(db_file) as conn:
            n = conn.execute("SELECT COUNT(*) FROM users WHERE username = ?", (user,)).fetchone()[0]
            if n and args.disable_2fa:
                conn.execute("UPDATE users SET totp_secret = NULL WHERE username = ?", (user,))
                print(f"2FA disabled for {user}")
            if n and args.disable_passkeys:  # table exists once the web UI ran 2.2.0+
                k = conn.execute("DELETE FROM passkeys WHERE username = ?", (user,)).rowcount
                print(f"{k} passkey(s) removed for {user}")
        if not n:
            print(f"ERROR: no user {user}")
        sys.exit(0 if n else 1)

    cfg = load_config_from_db(db_file)
    if cfg is None:
        print(f"ERROR: Database not found at {db_file}")
        print("Start the web UI first to configure Erasarr.")
        sys.exit(1)

    os.makedirs(args.data, exist_ok=True)

    print(f"Erasarr CLI {'[DRY RUN] ' if args.dry_run else ''}— {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 60)

    monitor = ErasarrMonitor(cfg, state_file)
    log_entries = monitor.run(dry_run=args.dry_run)

    print("\n── Log ──")
    for entry in log_entries:
        level_icon = {"info": "  ", "warning": "⚠ ", "error": "✗ "}.get(entry["level"], "  ")
        print(f"{entry['time'][11:19]}  {level_icon}{entry['msg']}")

    print("\nDone.")

if __name__ == "__main__":
    main()
