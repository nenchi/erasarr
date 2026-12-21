#!/usr/bin/env python3
"""End-to-end check against a running Erasarr (stdlib only), with fake Jellyfin, Emby, Radarr and Sonarr servers.
CI runs it against the built image (docker run --network host); locally against `python app/app.py`.

  CLI="docker exec erasarr python cli.py --data /data" python3 tests/smoke_test.py http://127.0.0.1:5000
  CLI="python app/cli.py --data /tmp/erasarr-test"     python3 tests/smoke_test.py   # local

Web: first-user registration, login/logout, every page, config import/export.
Monitor, one dry run (changes nothing) then a live run:
  - movies (Jellyfin + Emby users): unmonitor, tag, delete file; a movie watched just now waits for the 7-day delay
  - episodes (Jellyfin only): keep the last 2 watched, so only older files are deleted; unwatched ones untouched
  - episodes (Emby only, precondition tag "cleanup"): only the tagged show is unmonitored
  - seasons (option unmonitor_season, off by default): off once no episode is monitored; with force_unmonitor_season
    (tag "force-season") as soon as the last one is; a rule without the option, or the newest season of a
    continuing show, leaves the season on
    (also for episodes processed in an earlier run, e.g. before 1.2.0, even if no longer on the media server)
  - a second run changes nothing; with Sonarr's tag API down the precondition rule acts on nothing (not everything)
  - Jellyfin only gets the Authorization header, Emby only X-Emby-Token
CLI: cli.py --dry-run and a live run from the same database change nothing more.
2FA (TOTP): enable with a code, login then asks for one, a used code can't be replayed; cli.py --disable-2fa resets it.
  A wrong code says whether the device clock is off (and by how much) or it's another key.
Passkeys (software authenticator, P-256): add needs the password; login without password; instead of the code on the
  2FA page; a bad signature is refused; cli.py --disable-passkeys removes them.
Single sign-on (fake OpenID Connect provider): an unlinked account is refused, linking needs the password, then login.
Library Review: library from Radarr/Sonarr (only items with files), keep/delete decisions remembered, delete calls
  Radarr DELETE /movie/<id>?deleteFiles=true and forgets the decision.
"""
import base64
import hashlib
import hmac
import secrets
import http.cookiejar
import json
import os
import re
import shlex
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE = (sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:5000").rstrip("/")
CLI = shlex.split(os.environ.get("CLI", ""))
VERSION = re.search(r'APP_VERSION = "([^"]+)"', open("app/app.py").read())[1]
KEY = "smoke-key"
OLD = "2026-01-01T20:00:00Z"                                            # watched long ago
NOW = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")         # watched just now (inside the delay)

writes = []  # (app, method, path) of every change the fakes received
raw_deletes = []  # full DELETE request paths (with query) Radarr/Sonarr received
fail_sonarr_tags = [False]  # Sonarr's tag API down (precondition must then select nothing)
calls = {"jellyfin": [], "emby": []}  # (path, headers) of every media server request


def movie(mid, title, imdb):
    return {"id": mid, "title": title, "imdbId": imdb, "monitored": True, "tags": [], "movieFile": {"id": mid * 10, "size": 4_000_000_000, "quality": {"quality": {"name": "Bluray-1080p"}}},
            "sizeOnDisk": 4_000_000_000, "genres": ["Action"], "ratings": {"imdb": {"value": 7.5 + mid}}}


def episode(eid, series_id, s, e):
    return {"id": eid, "seriesId": series_id, "seasonNumber": s, "episodeNumber": e, "monitored": True,
            "hasFile": True, "episodeFileId": eid * 10}


radarr_movies = {1: movie(1, "The Matrix", "tt0133093"), 2: movie(2, "Inception", "tt1375666"), 3: movie(3, "Dune", "tt1160419")}
radarr_tags = []
sonarr_tags = [{"id": 7, "label": "cleanup"}, {"id": 8, "label": "force-season"}]
sonarr_series = {1: {"id": 1, "title": "Show A", "tvdbId": 100, "tags": [], "genres": ["Animation"], "ratings": {"value": 6.1},
                     "statistics": {"sizeOnDisk": 5_000_000}, "seasons": [{"seasonNumber": 1, "monitored": True}]},
                 2: {"id": 2, "title": "Show B", "tvdbId": 200, "tags": [], "seasons": [{"seasonNumber": 1, "monitored": True}]},
                 3: {"id": 3, "title": "Show C", "tvdbId": 300, "tags": [7], "seasons": [{"seasonNumber": 1, "monitored": True}]},
                 4: {"id": 4, "title": "Show D", "tvdbId": 400, "tags": [8], "seasons": [{"seasonNumber": 1, "monitored": True}]},
                 5: {"id": 5, "title": "Show E", "tvdbId": 500, "tags": [], "seasons": [{"seasonNumber": 1, "monitored": True}]},
                 6: {"id": 6, "title": "Show F", "tvdbId": 600, "tags": [7], "status": "continuing",
                     "seasons": [{"seasonNumber": 1, "monitored": True}]},
                 7: {"id": 7, "title": "You", "tvdbId": 700, "tags": [], "seasons": [{"seasonNumber": 1, "monitored": True}]},
                 8: {"id": 8, "title": "Show H", "tvdbId": 800, "tags": [], "seasons": [{"seasonNumber": 1, "monitored": True}]},
                 9: {"id": 9, "title": "Show I", "tvdbId": 900, "tags": [], "seasons": [{"seasonNumber": 1, "monitored": True}]},
                 10: {"id": 10, "title": "Show J", "tvdbId": 1000, "tags": [], "status": "ended", "statistics": {"sizeOnDisk": 2_000_000_000},
                      "seasons": [{"seasonNumber": 1, "monitored": True, "statistics": {"sizeOnDisk": 10**9, "episodeFileCount": 1}},
                                  {"seasonNumber": 2, "monitored": True, "statistics": {"sizeOnDisk": 10**9, "episodeFileCount": 1}}]}}
sonarr_episodes = {e["id"]: e for e in [episode(100 + n, 1, 1, n) for n in range(1, 6)] + [episode(201, 2, 1, 1), episode(301, 3, 1, 1)]
                   + [episode(400 + n, 4, 1, n) for n in range(1, 4)] + [episode(501, 5, 1, 1), episode(601, 6, 1, 1)]
                   + [episode(701, 7, 1, 1)] + [episode(800 + n, 8, 1, n) for n in range(1, 5)] + [episode(901, 9, 1, 1)]
                   + [episode(1001, 10, 1, 1), episode(1002, 10, 2, 1)]}
sonarr_episodes[802]["episodeFileId"] = 8010  # Show H S01E01E02: one file


def watched_movie(iid, title, imdb, when):
    return {"Id": iid, "Type": "Movie", "Name": title, "ProviderIds": {"Imdb": imdb}, "UserData": {"Played": True, "LastPlayedDate": when}}


def watched_episode(iid, show, tvdb, s, e, path=None):
    return {"Id": iid, "Path": path, "Type": "Episode", "Name": f"Episode {e}", "SeriesName": show, "ParentIndexNumber": s, "IndexNumber": e,
            "SeriesProviderIds": {"Tvdb": str(tvdb)}, "ProviderIds": {}, "UserData": {"Played": True, "LastPlayedDate": OLD}}


alice_items = [watched_movie("m1", "The Matrix", "tt0133093", OLD), watched_movie("m3", "Dune", "tt1160419", NOW)] + \
              [watched_episode(f"a{n}", "Show A", 100, 1, n, f"/media/Show A/file{(100 + n) * 10}.mkv") for n in range(1, 5)] + \
              [watched_episode("y1", "Young Sheldon", 999, 1, 1)] + \
              [watched_episode(f"h{n}", "Show H", 800, 1, n) for n in (1, 3, 4)] + \
              [watched_episode("i1", "Show I", 900, 1, 1, "/media/Show I/file9999.mkv")] + \
              [watched_episode("j2", "Show J", 1000, 1, 2, "/media/Show J/file10020.mkv")] + \
              [watched_episode(f"j{n}", "Show J", 1000, 1, n) for n in (3, 4)] + \
              [watched_episode(f"d{n}", "Show D", 400, 1, n) for n in (1, 3)] + \
              [watched_episode("e1", "Show E", 500, 1, 1)]  # E02 of Show D skipped; Show E has one episode
bob_items = [watched_movie("m2", "Inception", "tt1375666", OLD),
             watched_episode("b1", "Show B", 200, 1, 1), watched_episode("c1", "Show C", 300, 1, 1),
             watched_episode("f1", "Show F", 600, 1, 1)]


class Fake(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, code, data):
        body = data if isinstance(data, bytes) else json.dumps(data).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n)) if n else None

    @property
    def route(self):
        return urllib.parse.urlsplit(self.path).path


class FakeJellyfin(Fake):
    def do_GET(self):
        calls["jellyfin"].append((self.path, dict(self.headers)))
        if self.route == "/System/Ping":
            return self.reply(200, b'"Jellyfin Server"')
        if self.headers.get("Authorization") != f'MediaBrowser Token="{KEY}"':  # Jellyfin 12: legacy auth off
            return self.reply(401, {"error": "unauthorized"})
        if self.route == "/System/Info":
            return self.reply(200, {"ServerName": "fake-jellyfin"})
        if self.route == "/Users":
            return self.reply(200, [{"Id": "alice", "Name": "alice", "Policy": {"IsDisabled": False}}])
        if self.route == "/Users/alice/Items":
            return self.reply(200, {"Items": alice_items, "TotalRecordCount": len(alice_items)})
        if self.route == "/Items":  # whole library (Library Review): one movie Radarr doesn't have, one it has
            lib = [{"Id": "x1", "Name": "Home Video", "Type": "Movie", "ProviderIds": {"Imdb": "tt7777777"}, "Path": "/media/home/Home Video/v.mkv",
                    "MediaSources": [{"Size": 3_000_000, "MediaStreams": [{"Type": "Audio"}, {"Type": "Video", "Width": 3840}]}]},
                   {"Id": "m1", "Name": "The Matrix", "Type": "Movie", "ProviderIds": {"Imdb": "tt0133093"}, "CommunityRating": 7.9}]
            return self.reply(200, {"Items": lib, "TotalRecordCount": len(lib)})
        if self.route == "/Items/x1/Images/Primary":
            return self.reply(200, b"<svg/>")
        self.reply(404, {"error": self.route})

    def do_DELETE(self):
        writes.append(("jellyfin", "DELETE", self.route))
        self.reply(204, b"")


class FakeEmby(Fake):
    def do_GET(self):
        calls["emby"].append((self.path, dict(self.headers)))
        if self.route == "/System/Ping":
            return self.reply(200, b'"Emby Server"')
        if self.headers.get("X-Emby-Token") != KEY:
            return self.reply(401, {"error": "unauthorized"})
        if self.route == "/System/Info":
            return self.reply(200, {"ServerName": "fake-emby"})
        if self.route == "/Users":
            return self.reply(200, [{"Id": "bob", "Name": "bob", "Policy": {"IsDisabled": False}}])
        q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
        if self.route == "/Items" and q.get("userId") == ["bob"]:
            return self.reply(200, {"Items": bob_items, "TotalRecordCount": len(bob_items)})
        if self.route == "/Items":
            return self.reply(200, {"Items": [], "TotalRecordCount": 0})
        self.reply(404, {"error": self.route})


class FakeRadarr(Fake):
    def do_GET(self):
        if self.route == "/api/v3/system/status":
            return self.reply(200, {"appName": "Radarr", "version": "5.0.0"})
        if self.route == "/api/v3/movie":
            return self.reply(200, list(radarr_movies.values()))
        m = re.fullmatch(r"/api/v3/movie/(\d+)", self.route)
        if m and int(m[1]) in radarr_movies:
            return self.reply(200, radarr_movies[int(m[1])])
        if self.route == "/api/v3/tag":
            return self.reply(200, radarr_tags)
        self.reply(404, {"error": self.route})

    def do_POST(self):
        body = self.body()
        writes.append(("radarr", "POST", self.route))
        if self.route == "/api/v3/tag":
            tag = {"id": len(radarr_tags) + 5, "label": body["label"]}
            radarr_tags.append(tag)
            return self.reply(201, tag)
        self.reply(404, {"error": self.route})

    def do_PUT(self):
        body = self.body()
        writes.append(("radarr", "PUT", self.route))
        m = re.fullmatch(r"/api/v3/movie/(\d+)", self.route)
        if m and int(m[1]) in radarr_movies:
            radarr_movies[int(m[1])].update(body)
            return self.reply(202, radarr_movies[int(m[1])])
        self.reply(404, {"error": self.route})

    def do_DELETE(self):
        writes.append(("radarr", "DELETE", self.route))
        raw_deletes.append(self.path)
        self.reply(200, {})


class FakeSonarr(Fake):
    def do_GET(self):
        q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
        if self.route == "/api/v3/system/status":
            return self.reply(200, {"appName": "Sonarr", "version": "4.0.0"})
        if self.route == "/api/v3/series":
            return self.reply(200, list(sonarr_series.values()))
        if self.route == "/api/v3/tag":
            return self.reply(500, {"error": "down"}) if fail_sonarr_tags[0] else self.reply(200, sonarr_tags)
        if self.route == "/api/v3/episode" and "seriesId" in q:
            return self.reply(200, [e for e in sonarr_episodes.values() if e["seriesId"] == int(q["seriesId"][0])])
        if self.route == "/api/v3/episodefile" and "seriesId" in q:
            return self.reply(200, [{"id": e["episodeFileId"], "seasonNumber": e["seasonNumber"], "size": 1_000_000_000,
                                     "path": f"/tv/file{e['episodeFileId']}.mkv"}
                                    for e in sonarr_episodes.values() if e["seriesId"] == int(q["seriesId"][0])])
        m = re.fullmatch(r"/api/v3/(series|episode|episodefile)/(\d+)", self.route)
        if m and m[1] == "series" and int(m[2]) in sonarr_series:
            return self.reply(200, sonarr_series[int(m[2])])
        if m and m[1] == "episode" and int(m[2]) in sonarr_episodes:
            return self.reply(200, sonarr_episodes[int(m[2])])
        if m and m[1] == "episodefile":
            return self.reply(200, {"id": int(m[2]), "size": 1_000_000_000, "path": f"/tv/file{m[2]}.mkv"})
        self.reply(404, {"error": self.route})

    def do_POST(self):
        body = self.body()
        writes.append(("sonarr", "POST", self.route))
        if self.route == "/api/v3/tag":
            tag = {"id": len(sonarr_tags) + 7, "label": body["label"]}
            sonarr_tags.append(tag)
            return self.reply(201, tag)
        self.reply(404, {"error": self.route})

    def do_PUT(self):
        body = self.body()
        writes.append(("sonarr", "PUT", self.route))
        if self.route == "/api/v3/episode/monitor":
            for eid in body["episodeIds"]:
                sonarr_episodes[eid]["monitored"] = body["monitored"]
            return self.reply(202, [])
        m = re.fullmatch(r"/api/v3/(series|episode)/(\d+)", self.route)
        store = sonarr_series if m and m[1] == "series" else sonarr_episodes
        if m and int(m[2]) in store:
            store[int(m[2])].update(body)
            return self.reply(202, store[int(m[2])])
        self.reply(404, {"error": self.route})

    def do_DELETE(self):
        writes.append(("sonarr", "DELETE", self.route))
        self.reply(200, {})


def serve(handler):
    srv = ThreadingHTTPServer(("0.0.0.0", 0), handler)  # 0.0.0.0: reachable from the container (host network)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{srv.server_address[1]}"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


browser = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()), NoRedirect)


def call(path, form=None, files=None, json_body=None):
    """GET, or POST a form / multipart upload / JSON. Returns (status, body text, Location)."""
    data, headers = None, {}
    if json_body is not None:
        data, headers["Content-Type"] = json.dumps(json_body).encode(), "application/json"
    elif files:
        boundary = uuid.uuid4().hex
        parts = [f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"; filename="{fname}"\r\n'
                 f'Content-Type: application/json\r\n\r\n{content}\r\n' for name, (fname, content) in files.items()]
        data = ("".join(parts) + f"--{boundary}--\r\n").encode()
        headers["Content-Type"] = f"multipart/form-data; boundary={boundary}"
    elif form is not None:
        data = urllib.parse.urlencode(form).encode()
    req = urllib.request.Request(BASE + path, data=data, headers=headers)
    try:
        with browser.open(req, timeout=60) as r:
            return r.status, r.read().decode(), r.headers.get("Location", "")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(), e.headers.get("Location", "")


def ok(cond, what):
    if not cond:
        print("writes so far:", *writes, sep="\n  ")
        sys.exit(f"FAIL: {what}")
    print(f"ok   {what}")


def changes(app=None):
    return [w for w in writes if app in (None, w[0])]


def wait_for_app():
    for _ in range(60):  # container / gunicorn start
        try:
            if call("/health")[0] == 200:
                return
        except OSError:
            pass
        time.sleep(1)
    sys.exit("FAIL: app not reachable on " + BASE)


def web_basics():
    code, body, _ = call("/health")
    ok(code == 200 and json.loads(body)["status"] == "ok", "health (before any user exists)")
    code, _, loc = call("/")
    ok(code == 302 and loc.endswith("/register"), "no user yet → register")
    ok(call("/register", {"username": "admin", "password": "short", "confirm_password": "short"})[0] == 200,
       "short password refused (form shown again)")
    code, _, loc = call("/register", {"username": "admin", "password": "smoke-pass-123", "confirm_password": "smoke-pass-123"})
    ok(code == 302 and loc.endswith("/login"), "register first user")
    ok(call("/register")[2].endswith("/login"), "registration closed after the first user")
    code, _, loc = call("/")
    ok(code == 302 and "/login" in loc, "logged out → login")
    code, body, _ = call("/login", {"username": "admin", "password": "wrong"})
    ok(code == 200 and "Invalid credentials" in body, "wrong password refused")
    ok(call("/login", {"username": "admin", "password": "smoke-pass-123"})[0] == 302, "login")
    for page in ("/", "/servers", "/arr", "/settings", "/change-password", "/account"):  # /review: once turned on, in main()
        code, body, _ = call(page)
        ok(code == 200 and "<html" in body.lower(), f"page {page}")
    ok(VERSION in call("/")[1], f"version {VERSION} shown")
    for f in ("logo.svg", "icons/radarr.svg", "icons/sonarr.svg", "icons/jellyfin.svg", "icons/emby.svg"):
        code, body, _ = call("/static/" + f)
        ok(code == 200 and "<svg" in body, f"static {f}")


def config(jellyfin, emby, radarr, sonarr):
    rule = lambda rid, name, **kw: {"id": rid, "name": name, "enabled": True, "applies_to_users": [], "precondition_tag": "",
                                    "applies_to_servers": [], "content_type": "all", "schedule": {"use_global": True}, **kw}
    return {
        "media_servers": [
            {"id": "s1", "name": "fake-jellyfin", "type": "jellyfin", "enabled": True, "address": jellyfin, "api_key": KEY},
            {"id": "s2", "name": "fake-emby", "type": "emby", "enabled": True, "address": emby, "api_key": KEY}],
        "radarr_instances": [{"id": "r1", "name": "fake-radarr", "enabled": True, "address": radarr, "api_key": KEY}],
        "sonarr_instances": [{"id": "n1", "name": "fake-sonarr", "enabled": True, "address": sonarr, "api_key": KEY}],
        "action_rules": [
            rule("movies", "Movies, 7 day delay", content_type="movies",
                 actions={"unmonitor": True, "delete_file": True, "add_tag": "erasarr-done", "delay_days": 7}),
            rule("keep2", "Episodes keep last 2", content_type="episodes", applies_to_servers=["s1"],
                 actions={"unmonitor": True, "delete_file": True, "keep_last_episodes": 2, "delay_days": 0}),
            rule("tagged", "Tagged shows only", content_type="episodes", applies_to_servers=["s2"], precondition_tag="cleanup",
                 actions={"unmonitor": True, "delete_file": False, "delay_days": 0, "unmonitor_season": True}),
            rule("force", "Force season unmonitor", content_type="episodes", applies_to_servers=["s1"], precondition_tag="force-season",
                 actions={"unmonitor": True, "delete_file": False, "delay_days": 0, "unmonitor_season": True, "force_unmonitor_season": True}),
        ],
        "schedule": {"mode": "manual"},
    }


def monitor(cfg):
    code, body, _ = call("/api/import-config", files={"config_file": ("erasarr-config.json", json.dumps(cfg))})
    ok(code == 200 and json.loads(body)["ok"], "import config (Jellyfin, Emby, Radarr, Sonarr, 4 rules)")
    exported = json.loads(call("/api/export-config")[1])
    ok([r["id"] for r in exported["action_rules"]] == ["movies", "keep2", "tagged", "force"], "export config")

    ok(call("/run", {"dry_run": "1"})[0] == 302, "dry run")
    ok(not changes(), "dry run changed nothing in Radarr or Sonarr")
    ok(any(p.startswith("/Users/alice/Items") for p, _ in calls["jellyfin"]) and any(p.startswith("/Items?") for p, _ in calls["emby"]),
       "dry run read Jellyfin and Emby watch history")

    # review only (Radarr + Sonarr): Library Review only, a live run leaves both alone; switched off again for the rest
    for kind, iid in (("radarr", "r1"), ("sonarr", "n1")):
        call(f"/api/toggle-{kind}", json_body={"id": iid, "field": "review_only"})
    ok(all(i.get("review_only") for k in ("radarr_instances", "sonarr_instances") for i in json.loads(call("/api/export-config")[1])[k]),
       "review only: switched on for Radarr + Sonarr")
    call("/run", {"dry_run": "0"})
    ok(not changes("radarr") and not changes("sonarr"), "review only: live run changes nothing in Radarr or Sonarr")
    for kind, iid in (("radarr", "r1"), ("sonarr", "n1")):
        call(f"/api/toggle-{kind}", json_body={"id": iid, "field": "review_only"})
    ok(not any(i.get("review_only") for k in ("radarr_instances", "sonarr_instances") for i in json.loads(call("/api/export-config")[1])[k])
       and all(i["enabled"] for i in json.loads(call("/api/export-config")[1])["radarr_instances"]), "review only: off again, instances still enabled")

    ok(call("/run", {"dry_run": "0"})[0] == 302, "live run")
    deleted = {p for app, m, p in writes if m == "DELETE"}
    # movies: Matrix (Jellyfin) + Inception (Emby) processed, Dune waits for the delay
    for mid, title in ((1, "The Matrix"), (2, "Inception")):
        m = radarr_movies[mid]
        ok(not m["monitored"] and f"/api/v3/moviefile/{mid * 10}" in deleted and m["tags"] == [radarr_tags[0]["id"]],
           f"movie {title}: unmonitored, tagged erasarr-done, file deleted")
    ok(radarr_movies[3]["monitored"] and "/api/v3/moviefile/30" not in deleted, "movie Dune watched just now: waits for the 7 day delay")
    ok(("radarr", "POST", "/api/v3/tag") in writes and radarr_tags[0]["label"] == "erasarr-done", "Radarr tag created")
    # episodes, keep last 2: E01-E04 watched → all unmonitored, only E01 + E02 files deleted, E05 untouched
    ok(all(not sonarr_episodes[101 + i]["monitored"] for i in range(4)), "Show A E01-E04 unmonitored")
    ok({p for p in deleted if "episodefile" in p} >= {"/api/v3/episodefile/1010", "/api/v3/episodefile/1020"}, "Show A E01 + E02 files deleted")
    ok(not deleted & {"/api/v3/episodefile/1030", "/api/v3/episodefile/1040"}, "Show A E03 + E04 files kept (keep last 2)")
    ok(sonarr_episodes[105]["monitored"] and "/api/v3/episodefile/1050" not in deleted, "Show A E05 (not watched) untouched")
    # issue #18
    ok(sonarr_episodes[701]["monitored"] and "/api/v3/episodefile/7010" not in deleted,
       "Young Sheldon (no TVDB match in Sonarr) does not match You by substring")
    ok(not sonarr_episodes[801]["monitored"] and "/api/v3/episodefile/8010" not in deleted,
       "Show H S01E01E02 file: E01 watched, file kept while E02 is not")
    ok(sonarr_episodes[901]["monitored"] and "/api/v3/episodefile/9010" not in deleted,
       "Show I: media server file name differs from Sonarr's → episode untouched")
    ok(not sonarr_episodes[1002]["monitored"] and "/api/v3/episodefile/10020" in deleted
       and sonarr_episodes[1001]["monitored"] and "/api/v3/episodefile/10010" not in deleted,
       "Show J: media server S01E02 is Sonarr S02E01 (same file name) → that one processed, Sonarr S01E01 untouched")
    # precondition tag: Show C (tagged cleanup) unmonitored, Show B (no tag) untouched; this rule deletes nothing
    ok(not sonarr_episodes[301]["monitored"] and "/api/v3/episodefile/3010" not in deleted, "Show C (tagged): unmonitored, file kept")
    ok(sonarr_episodes[201]["monitored"] and not any("/201" in p or "2010" in p for _, _, p in writes), "Show B (not tagged): untouched")
    # season unmonitor: Show C S01 has no monitored episode left → season off; Show A S01 still has E05 → stays on
    ok(not sonarr_series[3]["seasons"][0]["monitored"], "Show C S01: last episode unmonitored → season unmonitored")
    ok(sonarr_series[1]["seasons"][0]["monitored"] and sonarr_series[2]["seasons"][0]["monitored"], "Show A/B S01: episodes still monitored → season stays monitored")
    # option off (keep2 rule): Show E's only episode unmonitored, its season stays monitored
    ok(not sonarr_episodes[501]["monitored"] and sonarr_series[5]["seasons"][0]["monitored"],
       "Show E S01 (no Unmonitor Season option): episode unmonitored, season stays monitored")
    # continuing show: its newest season may still get episodes Sonarr does not list yet → stays on
    ok(not sonarr_episodes[601]["monitored"] and sonarr_series[6]["seasons"][0]["monitored"],
       "Show F S01 (continuing, newest season): episode unmonitored, season stays monitored")
    # force: Show D E01 + E03 watched, E02 skipped → keep2 leaves the season on, the force rule turns it off at E03 (the last)
    ok(not sonarr_series[4]["seasons"][0]["monitored"] and sonarr_episodes[402]["monitored"] and not sonarr_episodes[403]["monitored"],
       "Show D S01 (force): last episode watched → season unmonitored though E02 was skipped")

    processed = json.loads(call("/api/state")[1]).get("processed", {})
    ok({"movies:movie:tt0133093", "movies:movie:tt1375666"} <= set(processed) and "movies:movie:tt1160419" not in processed,
       "processed: the two movies, not Dune")
    # like before 1.2.0: Show C's episode done + unmonitored, season left on, and its file deleted
    # so the media server no longer lists it → the season is found via erasarr's own state
    sonarr_series[3]["seasons"][0]["monitored"] = True
    bob_items[:] = [i for i in bob_items if i["Id"] != "c1"]
    n = len(writes)
    call("/run", {"dry_run": "0"})
    ok(not [w for w in writes[n:] if w[1] == "DELETE"] and radarr_movies[3]["monitored"], "second run: nothing deleted again, Dune still waits")
    ok(not sonarr_series[3]["seasons"][0]["monitored"], "second run: Show C S01 (processed earlier, gone from Emby, season still on) → season unmonitored")

    fail_sonarr_tags[0] = True
    call("/run", {"dry_run": "0"})
    fail_sonarr_tags[0] = False
    ok(sonarr_episodes[201]["monitored"], "Sonarr tag API down: precondition rule acts on nothing (Show B still untouched)")

    authed = [(p, h) for p, h in calls["jellyfin"] if not p.startswith("/System/Ping")]
    ok(authed and all("api_key" not in p and "X-Emby-Token" not in h for p, h in authed), "Jellyfin: Authorization header only")
    authed = [(p, h) for p, h in calls["emby"] if not p.startswith("/System/Ping")]
    ok(authed and all("api_key" not in p and h.get("X-Emby-Token") == KEY for p, h in authed), "Emby: X-Emby-Token header only")


def totp(secret, step=None):
    step = int(time.time()) // 30 if step is None else step
    h = hmac.new(base64.b32decode(secret), struct.pack(">Q", step), "sha1").digest()
    o = h[-1] & 15
    return f"{(int.from_bytes(h[o:o + 4], 'big') & 0x7FFFFFFF) % 1_000_000:06d}"


def two_factor():
    body = call("/account")[1]
    secret = re.search(r"<code[^>]*>([A-Z2-7]{32})</code>", body)[1]
    ok("<svg" in body and "otpauth" not in body, "2FA setup: QR code + manual key")
    call("/account", {"action": "2fa_enable", "code": "000000"})
    ok("Invalid code — not a code for this account" in call("/account")[1], "2FA: wrong code refused, says it's another key")
    step = int(time.time()) // 30
    call("/account", {"action": "2fa_enable", "code": totp(secret, step - 5)})
    ok(re.search(r"from 1[58]0 s ago: set your device&#39;s clock", call("/account")[1]),
       "2FA: code from a clock 2.5 min late refused, says the clock is off")
    call("/account", {"action": "2fa_enable", "code": totp(secret, step)})
    ok("Two-factor authentication enabled" in call("/account")[1], "2FA enabled")
    call("/logout")
    code, _, loc = call("/login", {"username": "admin", "password": "smoke-pass-123"})
    ok(code == 302 and loc.endswith("/login/2fa") and call("/")[0] == 302, "login with password only → asks for code, not logged in")
    ok('href="/logout">← Back to login' in call("/login/2fa")[1], "2FA page: back to login")
    code, body, _ = call("/login/2fa", {"code": totp(secret, step)})
    ok(code == 200 and "just used" in body, "2FA: code already used can't be replayed, says so")
    code, body, _ = call("/login/2fa", {"code": "000000"})
    ok(code == 200 and "Invalid code — 4 tries left" in body, "2FA: wrong code shows tries left; the reused code didn't count")
    code, _, loc = call("/login/2fa", {"code": totp(secret, step + 1)})
    ok(code == 302 and call("/")[0] == 200, "2FA: login with a fresh code")
    # a successful login clears the wrong tries: logout, one wrong code → 4 left again, not 3
    call("/logout")
    call("/login", {"username": "admin", "password": "smoke-pass-123"})
    ok("Invalid code — 4 tries left" in call("/login/2fa", {"code": "000000"})[1], "2FA: wrong tries reset after a successful login")
    while int(time.time()) // 30 < step + 1:  # the next unused code (step + 2) is valid from then on
        time.sleep(1)
    code, _, _ = call("/login/2fa", {"code": totp(secret, step + 2)})
    ok(code == 302 and call("/")[0] == 200, "2FA: logged in again")


# ── Software passkey: P-256 ECDSA + the little CBOR WebAuthn needs, stdlib only ──
P256 = 2**256 - 2**224 + 2**192 + 2**96 - 1
N256 = 0xFFFFFFFF00000000FFFFFFFFFFFFFFFFBCE6FAADA7179E84F3B9CAC2FC632551
G256 = (0x6B17D1F2E12C4247F8BCE6E563A440F277037D812DEB33A0F4A13945D898C296,
        0x4FE342E2FE1A7F9B8EE7EB4A7C0F9E162BCE33576B315ECECBB6406837BF51F5)


def ec_add(a, b):
    if a is None or b is None:
        return a or b
    if a[0] == b[0] and (a[1] + b[1]) % P256 == 0:
        return None
    m = (3 * a[0] * a[0] - 3) * pow(2 * a[1], -1, P256) if a == b else (b[1] - a[1]) * pow(b[0] - a[0], -1, P256)
    x = (m * m - a[0] - b[0]) % P256
    return x, (m * (a[0] - x) - a[1]) % P256


def ec_mul(k, pt=G256):
    out = None
    while k:
        if k & 1:
            out = ec_add(out, pt)
        pt, k = ec_add(pt, pt), k >> 1
    return out


def cbor(o):
    def head(major, n):
        for size, fmt in ((24, None), (256, ">B"), (65536, ">H"), (2**32, ">I")):
            if n < size:
                return bytes([major << 5 | n]) if fmt is None else bytes([major << 5 | {">B": 24, ">H": 25, ">I": 26}[fmt]]) + struct.pack(fmt, n)
    if isinstance(o, int):
        return head(0, o) if o >= 0 else head(1, -1 - o)
    if isinstance(o, bytes):
        return head(2, len(o)) + o
    if isinstance(o, str):
        return head(3, len(o.encode())) + o.encode()
    return head(5, len(o)) + b"".join(cbor(k) + cbor(v) for k, v in o.items())


def b64u(b):
    return base64.urlsafe_b64encode(b).decode().rstrip("=")


class SoftPasskey:
    def __init__(self):
        self.key, self.id, self.count = secrets.randbelow(N256 - 1) + 1, secrets.token_bytes(16), 0
        self.rp_hash = hashlib.sha256(urllib.parse.urlsplit(BASE).hostname.encode()).digest()

    def create(self, opts):
        x, y = ec_mul(self.key)
        cose = cbor({1: 2, 3: -7, -1: 1, -2: x.to_bytes(32, "big"), -3: y.to_bytes(32, "big")})
        auth = self.rp_hash + bytes([0x45]) + struct.pack(">I", 0) + bytes(16) + struct.pack(">H", 16) + self.id + cose
        client = json.dumps({"type": "webauthn.create", "challenge": opts["challenge"], "origin": BASE}).encode()
        return {"id": b64u(self.id), "rawId": b64u(self.id), "type": "public-key", "clientExtensionResults": {},
                "response": {"clientDataJSON": b64u(client), "attestationObject": b64u(cbor({"fmt": "none", "attStmt": {}, "authData": auth}))}}

    def get(self, opts, tamper=False):
        self.count += 1
        auth = self.rp_hash + bytes([0x05]) + struct.pack(">I", self.count)
        client = json.dumps({"type": "webauthn.get", "challenge": opts["challenge"], "origin": BASE}).encode()
        z = int.from_bytes(hashlib.sha256(auth + hashlib.sha256(client).digest()).digest(), "big")
        k = secrets.randbelow(N256 - 1) + 1
        r = ec_mul(k)[0] % N256
        s = pow(k, -1, N256) * (z + r * self.key) % N256 + (1 if tamper else 0)
        der = b"".join(b"\x02" + bytes([len(v)]) + v for v in (n.to_bytes((n.bit_length() + 8) // 8, "big") for n in (r, s)))
        return {"id": b64u(self.id), "rawId": b64u(self.id), "type": "public-key", "clientExtensionResults": {},
                "response": {"clientDataJSON": b64u(client), "authenticatorData": b64u(auth),
                             "signature": b64u(b"\x30" + bytes([len(der)]) + der)}}


def passkey_login(pk, step="", tamper=False):
    code, body, _ = call("/login/passkey/options" + step, json_body={})
    code, body, _ = call("/login/passkey", json_body=pk.get(json.loads(body), tamper))
    return code, json.loads(body)


def passkeys():
    pk = SoftPasskey()
    ok(call("/account/passkey/options", json_body={"password": "wrong"})[0] == 403, "passkey: adding needs the password")
    opts = json.loads(call("/account/passkey/options", json_body={"password": "smoke-pass-123"})[1])
    code, _, _ = call("/account/passkey", json_body={"credential": pk.create(opts), "name": "Smoke key"})
    ok(code == 200 and "Smoke key" in call("/account")[1], "passkey added, listed on Account")
    call("/logout")
    ok(passkey_login(pk, tamper=True)[0] == 400 and call("/")[0] == 302, "passkey: bad signature refused")
    code, body = passkey_login(pk)
    ok(code == 200 and body["redirect"].endswith("/") and call("/")[0] == 200, "passkey: login without password (2FA on)")
    call("/logout")
    call("/login", {"username": "admin", "password": "smoke-pass-123"})
    ok("Use a passkey instead" in call("/login/2fa")[1], "2FA page offers the passkey")
    code, body = passkey_login(pk, "?step=2fa")
    ok(code == 200 and call("/")[0] == 200, "passkey instead of the 2FA code")
    return pk


sso_codes = {}  # code -> PKCE challenge


class FakeOIDC(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, data):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(data).encode())

    def do_GET(self):
        if self.path.endswith("/.well-known/openid-configuration"):
            base = f"http://127.0.0.1:{self.server.server_address[1]}"
            return self.reply({"authorization_endpoint": base + "/authorize", "token_endpoint": base + "/token",
                               "userinfo_endpoint": base + "/userinfo"})
        if self.path == "/userinfo" and self.headers.get("Authorization") == "Bearer smoke-access":
            return self.reply({"sub": "smoke-sub", "preferred_username": "someone"})
        self.send_response(401)
        self.end_headers()

    def do_POST(self):
        f = dict(urllib.parse.parse_qsl(self.rfile.read(int(self.headers["Content-Length"])).decode()))
        pkce = b64u(hashlib.sha256(f.get("code_verifier", "").encode()).digest())
        if f.get("client_secret") == "smoke-secret" and sso_codes.pop(f.get("code"), None) == pkce:
            return self.reply({"access_token": "smoke-access", "token_type": "Bearer"})
        self.send_response(400)
        self.end_headers()


def sso_round(start, form=None):
    """Login page / Account → provider → back. The fake provider 'logs in' at once. Returns the app's final answer."""
    code, _, loc = call(start, form)
    q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(loc).query))
    if "code_challenge" not in q:
        return code, "", loc
    c = secrets.token_hex(8)
    sso_codes[c] = q["code_challenge"]
    return call(urllib.parse.urlsplit(q["redirect_uri"]).path + "?" + urllib.parse.urlencode({"code": c, "state": q["state"]}))


def sso(provider, pk):
    call("/account", {"action": "sso_save", "issuer": provider + "/application/o/erasarr/", "client_id": "erasarr",
                      "client_secret": "smoke-secret", "name": "Fakeauth", "current_password": "smoke-pass-123"})
    ok("Link Fakeauth account" in call("/account")[1], "SSO settings saved")
    call("/logout")
    ok("Sign in with Fakeauth" in call("/login")[1], "login page offers SSO")
    code, _, loc = sso_round("/login/sso")
    ok(code == 302 and loc.endswith("/login") and "not linked" in call("/login")[1], "SSO: unlinked account refused")
    passkey_login(pk)  # 2FA is on: a password alone doesn't log in
    code, _, loc = sso_round("/login/sso", {"current_password": "wrong"})
    ok(code == 302 and "/application/o/" not in loc and "Current password is wrong" in call("/account")[1],
       "SSO: linking needs the password")
    sso_round("/login/sso", {"current_password": "smoke-pass-123"})
    ok("Fakeauth account linked" in call("/account")[1], "SSO account linked")
    call("/logout")
    code, _, loc = sso_round("/login/sso")
    ok(code == 302 and call("/")[0] == 200, "SSO login (2FA on: the provider does its own)")


def review():
    code, body, _ = call("/api/library")
    lib = {i["key"]: i for i in json.loads(body)["items"]}
    ok(code == 200 and {"movie:r1:1", "movie:r1:2", "series:n1:1"} <= set(lib) and "series:n1:2" not in lib,
       "library: Radarr movies + Sonarr shows with files (no-file shows left out)")
    ok("media:s1:x1" in lib and lib["media:s1:x1"]["noarr"] and lib["media:s1:x1"]["folder"] == "/media/home"
       and not [k for k in lib if k.startswith("media:") and k != "media:s1:x1"], "library: Jellyfin movie not in Radarr listed, Matrix not twice")
    ok(json.loads(body)["errors"] == [], "library: no errors")
    # read once, then kept (once per login): same library until ↻ Refresh (?refresh=1), a config change, a delete or a new login
    at = json.loads(body)["loaded_at"]
    ok(json.loads(call("/api/library")[1])["loaded_at"] == at, "library kept: second open serves the saved one")
    ok(json.loads(call("/api/library?refresh=1")[1])["loaded_at"] > at, "library: refresh reads it again")
    call("/api/toggle-radarr", json_body={"id": "r1", "field": "review_only"})
    ok("movie:r1:1" in {i["key"] for i in json.loads(call("/api/library")[1])["items"]}, "review only: Radarr still in Library Review")
    call("/api/toggle-radarr", json_body={"id": "r1", "field": "review_only"})
    ok(lib["movie:r1:1"]["watched"] == {"alice": 1} and lib["movie:r1:2"]["watched"] == {"bob": 1}
       and lib["series:n1:1"]["watched"] == {"alice": 4} and lib["media:s1:x1"]["watched"] == {}
       and json.loads(body)["users"] == ["alice", "bob"], "library: who watched it, per Jellyfin/Emby user (movies, episodes of a show)")
    ok(call(lib["media:s1:x1"]["poster"])[0] == 200, "media server poster through Erasarr")
    ok(json.loads(call("/api/review/delete", json_body={"keys": ["media:s1:x1"]})[1])["ok"]
       and ("jellyfin", "DELETE", "/Items/x1") in writes, "not in Radarr: deleted on Jellyfin")
    ok(lib["movie:r1:1"]["quality"] == "Bluray-1080p" and lib["media:s1:x1"]["quality"] == "2160p"
       and lib["series:n1:1"]["quality"] == "", "library: quality (Radarr file, media server resolution, none for shows)")
    ok(lib["movie:r1:1"]["rating"] == 8.5 and lib["series:n1:1"]["genres"] == ["Animation"], "library: rating + genres")
    # new film: Radarr's IMDb rating is 0 (no votes yet) → TMDB; no Radarr rating at all → the media server's
    saved = radarr_movies[1]["ratings"], radarr_movies[2]["ratings"]
    radarr_movies[2]["ratings"] = {"imdb": {"value": 0, "votes": 0}, "tmdb": {"value": 6.6, "votes": 12}}
    radarr_movies[1]["ratings"] = {}
    rated = {i["key"]: i["rating"] for i in json.loads(call("/api/library?refresh=1")[1])["items"]}
    radarr_movies[1]["ratings"], radarr_movies[2]["ratings"] = saved
    ok(rated["movie:r1:2"] == 6.6 and rated["movie:r1:1"] == 7.9, "library: rating IMDb 0 → TMDB, none in Radarr → Jellyfin's")
    item = lambda k: {"key": k, "title": lib[k]["title"]}
    ok(json.loads(call("/api/decisions", json_body={"decision": "delete", "items": [item("movie:r1:2")]})[1])["ok"], "mark for deletion")
    call("/api/decisions", json_body={"decision": "keep", "items": [item("movie:r1:1")]})
    marks = json.loads(call("/api/decisions")[1])  # the page takes marks from here: the saved library's may be old
    ok(marks.get("movie:r1:2") == "delete" and marks.get("movie:r1:1") == "keep" and "movie:r1:3" not in marks, "decisions remembered")
    ok(call("/api/decisions", json_body={"decision": "nuke", "items": []})[0] == 400, "unknown decision refused")
    at = json.loads(call("/api/library")[1])["loaded_at"]  # the saved one, before the delete
    r = json.loads(call("/api/review/delete", json_body={"keys": ["movie:r1:2", "movie:zz:9"], "mode": "remove", "exclude": True})[1])
    ok(r["deleted"] == ["movie:r1:2"] and len(r["failed"]) == 1, "delete: one deleted, unknown instance reported as failed")
    ok(any(p.startswith("/api/v3/movie/2?") and "deleteFiles=true" in p and "addImportExclusion=true" in p for p in raw_deletes),
       "Radarr DELETE /movie/2 with deleteFiles + import exclusion")
    lib = {i["key"]: i for i in json.loads(call("/api/library")[1])["items"]}
    ok("movie:r1:2" not in json.loads(call("/api/decisions")[1]), "deleted item's decision forgotten")
    ok(json.loads(call("/api/library")[1])["loaded_at"] > at, "delete: saved library dropped, read again")

    n = len(writes)
    radarr_movies[3]["monitored"] = True
    r = json.loads(call("/api/review/delete", json_body={"keys": ["movie:r1:3"], "mode": "unmonitor"})[1])
    ok(r["ok"] and not radarr_movies[3]["monitored"] and ("radarr", "DELETE", "/api/v3/moviefile/30") in writes[n:]
       and not [w for w in writes[n:] if w[2].startswith("/api/v3/movie/") and w[1] == "DELETE"],
       "delete mode 'unmonitor': movie file deleted + unmonitored, movie stays in Radarr")

    ok([s["n"] for s in lib["series:n1:10"]["seasons"]] == [1, 2] and lib["series:n1:10"]["status"] == "ended",
       "library: Show J lists its seasons on disk + its status")
    # alice played S1E2-E4 of Show J; only E2 still has a file in Jellyfin (E3/E4: placeholders without a path, not counted)
    ok([x["watched"] for x in lib["series:n1:10"]["seasons"]] == [{"alice": 1}, {}], "library: watched per season, episodes without a file left out")
    n = len(writes)
    for e in (1001, 1002):
        sonarr_episodes[e]["monitored"] = True
    r = json.loads(call("/api/review/delete", json_body={"keys": ["series:n1:10:s2"], "mode": "remove"})[1])
    seasons = {x["seasonNumber"]: x["monitored"] for x in sonarr_series[10]["seasons"]}
    ok(r["ok"] and seasons == {1: True, 2: False} and sonarr_series[10].get("monitored", True)
       and not sonarr_episodes[1002]["monitored"] and sonarr_episodes[1001]["monitored"]
       and ("sonarr", "DELETE", "/api/v3/episodefile/10020") in writes[n:] and ("sonarr", "DELETE", "/api/v3/episodefile/10010") not in writes[n:]
       and ("sonarr", "DELETE", "/api/v3/series/10") not in writes[n:],
       "season delete (even with mode 'remove'): only S02 unmonitored + its file deleted, show stays")


def review_toggle():
    """Library Review off: menu entry gone, page redirects to Actions, API refused (library not loaded); on again."""
    call("/api/decisions", json_body={"decision": "keep", "items": [{"key": "movie:r1:1", "title": "x"}]})
    call("/settings", {"action": "save_review"})  # unchecked box = off
    code, _, loc = call("/review")
    ok(code == 302 and loc.endswith("/settings"), "review off: page redirects to Actions")
    ok(call("/api/library")[0] == 404 and call("/api/review/delete", json_body={"keys": ["movie:r1:1"]})[0] == 404,
       "review off: library and delete API refused")
    ok('href="/review"' not in call("/")[1], "review off: not in the menu")
    call("/settings", {"action": "save_review", "review_enabled": "1"})
    code, body, _ = call("/api/library")
    ok(call("/review")[0] == 200 and code == 200 and 'href="/review"' in call("/")[1], "review on again")
    ok(not [i for i in json.loads(body)["items"] if i["decision"] or any(x["decision"] for x in i.get("seasons", []))],
       "review off deleted the saved decisions")


def cli(pk):
    if not CLI:
        return print("skip CLI (set CLI=... to test cli.py)")
    n = len(writes)
    r = subprocess.run(CLI + ["--dry-run"], capture_output=True, text=True, timeout=120)
    ok(r.returncode == 0 and "[DRY RUN]" in r.stdout and "Done." in r.stdout, "cli.py --dry-run")
    ok("Rule: Episodes keep last 2" in r.stdout and len(writes) == n, "cli.py --dry-run: reads the web UI's config, changes nothing")
    r = subprocess.run(CLI, capture_output=True, text=True, timeout=120)
    ok(r.returncode == 0 and "Done." in r.stdout and not [w for w in writes[n:] if w[1] == "DELETE"],
       "cli.py live run: nothing new to delete (state shared with the web UI)")
    r = subprocess.run(CLI[:-1] + ["/nonexistent"] if CLI[-2:-1] == ["--data"] else CLI + ["--data", "/nonexistent"],
                       capture_output=True, text=True, timeout=60)
    ok(r.returncode == 1 and "Database not found" in r.stdout, "cli.py without a database: clear error")
    r = subprocess.run(CLI + ["--disable-2fa", "admin"], capture_output=True, text=True, timeout=60)
    ok(r.returncode == 0 and "2FA disabled" in r.stdout, "cli.py --disable-2fa")
    call("/logout")
    code, _, loc = call("/login", {"username": "admin", "password": "smoke-pass-123"})
    ok(code == 302 and not loc.endswith("/2fa"), "after --disable-2fa: password login only")
    r = subprocess.run(CLI + ["--disable-passkeys", "admin"], capture_output=True, text=True, timeout=60)
    ok(r.returncode == 0 and "1 passkey(s) removed" in r.stdout, "cli.py --disable-passkeys")
    call("/logout")
    ok(passkey_login(pk)[0] == 400, "after --disable-passkeys: passkey refused")
    call("/login", {"username": "admin", "password": "smoke-pass-123"})


def main():
    servers = serve(FakeJellyfin), serve(FakeEmby), serve(FakeRadarr), serve(FakeSonarr)
    wait_for_app()
    web_basics()
    two_factor()
    pk = passkeys()
    sso(serve(FakeOIDC), pk)
    monitor(config(*servers))
    # Library Review is off until turned on: not in the menu, page redirects, API refused
    ok('href="/review"' not in call("/")[1] and call("/review")[2].endswith("/settings") and call("/api/library")[0] == 404,
       "review off by default")
    call("/settings", {"action": "save_review", "review_enabled": "1"})
    review()
    review_toggle()
    cli(pk)
    code, _, _ = call("/logout")
    ok(code == 302 and call("/")[0] == 302 and call("/api/state")[0] == 302, "logout")
    print("smoke test passed")


if __name__ == "__main__":
    main()
