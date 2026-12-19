#!/usr/bin/env python3
"""Demo Radarr (:7878) + Sonarr (:8989) + Jellyfin (:8096) with sample movies and shows, for trying Library Review without a real library.
Stdlib only, state in memory (restart = fresh library). Deletes and unmonitors really change the demo data.
Posters are generated SVGs (data: URIs), so the browser needs no internet. API key: anything.

  docker compose -f docker-compose.demo.yml up --build     # see that file
"""
import base64
import json
import re
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

GB = 1024 ** 3
MOVIES = [  # title, year, genres, rating, size GB
    ("The Last Orbit", 2019, ["Science Fiction", "Drama"], 7.8, 14.2), ("Midnight Bakery", 2021, ["Comedy", "Romance"], 6.1, 4.3),
    ("Iron Valley", 2015, ["Action", "Thriller"], 5.4, 22.8), ("Paper Dragons", 2020, ["Animation", "Family"], 7.2, 3.1),
    ("The Quiet House", 2018, ["Horror"], 4.9, 6.7), ("Northbound", 2012, ["Adventure", "Drama"], 8.1, 31.5),
    ("Small Robots", 2022, ["Animation", "Science Fiction", "Family"], 6.8, 2.4), ("Cold Ledger", 2017, ["Crime", "Thriller"], 7.0, 9.9),
    ("Sunday League", 2010, ["Comedy"], 5.9, 1.8), ("Deep Blue Lines", 2023, ["Documentary"], 7.6, 5.2),
    ("Glass Kingdom", 2016, ["Fantasy", "Adventure"], 6.4, 18.0), ("The Long Night Shift", 2019, ["Drama"], 7.3, 7.7),
    ("Rocket Socks", 2014, ["Animation", "Comedy", "Family"], 5.6, 2.9), ("Signal Lost", 2021, ["Science Fiction", "Horror"], 5.1, 11.4),
    ("Old Harbor", 2008, ["Drama", "Romance"], 6.9, 8.6), ("Turbo Grandma", 2013, ["Action", "Comedy"], 4.2, 7.3),
    ("Wild Atlas", 2022, ["Documentary"], 8.4, 12.1), ("The Fourth Door", 2011, ["Mystery", "Thriller"], 7.1, 10.4),
    ("Moon Garden", 2024, ["Animation", "Fantasy"], 7.9, 4.0), ("Heist at Noon", 2018, ["Action", "Crime"], 6.3, 25.6),
]
SHOWS = [  # title, year, genres, rating, seasons, episodes/season, GB/episode
    ("Station Eleven Below", 2020, ["Science Fiction", "Drama"], 8.2, 2, 8, 2.1), ("Kitchen Wars", 2016, ["Reality"], 5.2, 5, 10, 0.9),
    ("Pixel Pals", 2018, ["Animation", "Kids"], 6.5, 3, 12, 0.3), ("The Precinct", 2012, ["Crime", "Drama"], 7.4, 6, 13, 1.4),
    ("Haunted Lighthouse", 2021, ["Horror", "Mystery"], 6.0, 2, 6, 1.8), ("Office Plants", 2019, ["Comedy"], 7.7, 4, 10, 0.6),
    ("Dragon Riders Academy", 2017, ["Animation", "Fantasy", "Kids"], 7.0, 3, 20, 0.4), ("Planet Oceans", 2022, ["Documentary"], 8.9, 1, 6, 3.2),
]
PALETTE = ["#e05252", "#4f9cf9", "#27c24c", "#ffa500", "#7c5cfc", "#13b5a5", "#d94f9b", "#8a6d3b"]
# on the demo Jellyfin only, so Library Review lists them as "Not in Radarr/Sonarr"
JELLYFIN_ONLY = [("Home Video 2019", "Movie", 2019, ["Documentary"], 3.2), ("Grandpa's Westerns", "Movie", 1965, ["Western"], 6.4),
                 ("Cartoon Classics", "Series", 1990, ["Animation", "Kids"], 0)]
lock = threading.Lock()


def poster(title, n):
    words, lines = title.split(), [""]
    for w in words:  # naive wrap at ~12 chars
        lines[-1:] = [lines[-1] + " " + w] if len(lines[-1]) + len(w) < 12 else [lines[-1], w]
    text = "".join(f'<text x="100" y="{170 + i * 30}" font-size="24" text-anchor="middle" fill="#fff" '
                   f'font-family="sans-serif" font-weight="bold">{t.strip()}</text>' for i, t in enumerate(lines))
    c = PALETTE[n % len(PALETTE)]
    svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 200 300"><defs><linearGradient id="g" x1="0" y1="0" x2="0" y2="1">'
           f'<stop offset="0" stop-color="{c}"/><stop offset="1" stop-color="#111"/></linearGradient></defs>'
           f'<rect width="200" height="300" fill="url(#g)"/><circle cx="100" cy="90" r="40" fill="#fff" opacity=".15"/>{text}</svg>')
    return [{"coverType": "poster", "remoteUrl": "data:image/svg+xml;base64," + base64.b64encode(svg.encode()).decode()}]


def overview(title, genres):
    return f"{title} is a sample {' / '.join(genres).lower()} title from the Erasarr demo library. Nothing here is real."


movies = {i: {"id": i, "title": t, "year": y, "genres": g, "ratings": {"imdb": {"value": r}}, "monitored": True, "tags": [],
              "hasFile": True, "sizeOnDisk": int(s * GB), "movieFile": {"id": i, "size": int(s * GB)}, "images": poster(t, i),
              "overview": overview(t, g), "added": f"20{10 + i % 15:02d}-0{1 + i % 9}-1{i % 9}T12:00:00Z", "imdbId": f"tt{9000000 + i}",
              "path": f"/movies/{'kids' if 'Family' in g else 'films'}/{t} ({y})"}
          for i, (t, y, g, r, s) in enumerate(MOVIES, 1)}
series, episodes = {}, {}
for sid, (t, y, g, r, ns, ne, gb) in enumerate(SHOWS, 1):
    series[sid] = {"id": sid, "title": t, "year": y, "genres": g, "ratings": {"value": r}, "monitored": True, "tags": [], "status": ("continuing", "ended", "ended", "continuing", "upcoming")[sid % 5],
                   "images": poster(t, sid + 3), "overview": overview(t, g), "added": f"20{12 + sid:02d}-05-01T12:00:00Z", "tvdbId": 70000 + sid,
                   "path": f"/tv/{'kids' if 'Kids' in g else 'shows'}/{t}",
                   "seasons": [{"seasonNumber": n, "monitored": True} for n in range(1, ns + 1)]}
    for n in range(1, ns + 1):
        for e in range(1, ne + 1):
            eid = sid * 10000 + n * 100 + e
            episodes[eid] = {"id": eid, "seriesId": sid, "seasonNumber": n, "episodeNumber": e, "monitored": True,
                             "hasFile": True, "episodeFileId": eid, "size": int(gb * GB)}


jellyfin = {f"jf{n}": {"Id": f"jf{n}", "Name": t, "Type": typ, "ProductionYear": y, "Genres": g, "CommunityRating": 6.0,
                       "ProviderIds": {"Imdb": f"tt{8000000 + n}"}, "Overview": overview(t, g), "DateCreated": "2015-01-01T00:00:00Z",
                       "Path": f"/media/{'home/' + t + '/file.mkv' if typ == 'Movie' else 'tv-other/' + t}",
                       "MediaSources": [{"Size": int(gb * GB)}] if gb else [], **({"Status": "Ended"} if typ == "Series" else {})}
            for n, (t, typ, y, g, gb) in enumerate(JELLYFIN_ONLY)}
# plus the arr movies/shows (matched by id → not listed twice)
jellyfin.update({f"m{i}": {"Id": f"m{i}", "Name": m["title"], "Type": "Movie", "ProviderIds": {"Imdb": m["imdbId"]}} for i, m in movies.items()})
jellyfin.update({f"s{i}": {"Id": f"s{i}", "Name": x["title"], "Type": "Series", "ProviderIds": {"Tvdb": str(x["tvdbId"])}}
                 for i, x in series.items()})


def series_view(s):
    """Sonarr computes statistics from the episode files; so do we, so deletes show up."""
    eps = [e for e in episodes.values() if e["seriesId"] == s["id"] and e["episodeFileId"]]
    for season in s["seasons"]:
        se = [e for e in eps if e["seasonNumber"] == season["seasonNumber"]]
        season["statistics"] = {"sizeOnDisk": sum(e["size"] for e in se), "episodeFileCount": len(se)}
    return {**s, "statistics": {"sizeOnDisk": sum(e["size"] for e in eps), "episodeFileCount": len(eps)}}


class Handler(BaseHTTPRequestHandler):
    app = ""

    def log_message(self, fmt, *a):
        if self.command != "GET":
            print(f"[{self.app}] {self.command} {self.path.split('?')[0]}", flush=True)

    def reply(self, data, code=200, ctype="application/json"):
        body = data if isinstance(data, bytes) else json.dumps(data).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def parts(self):
        u = urllib.parse.urlsplit(self.path)
        return u.path.removeprefix("/api/v3"), urllib.parse.parse_qs(u.query)

    def body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n)) if n else {}

    def do_GET(self):
        path, q = self.parts()
        m = re.fullmatch(r"/(\w+)/(\d+)", path)
        with lock:
            if self.app == "Jellyfin":
                if path == "/System/Ping":
                    return self.reply("Jellyfin Server")
                if path == "/System/Info":
                    return self.reply({"ServerName": "demo-jellyfin"})
                if path == "/Users":
                    return self.reply([{"Id": "demo", "Name": "demo", "Policy": {}}])
                if path.endswith("/Items") and ("userId" in q or path.startswith("/Users/")):
                    return self.reply({"Items": [], "TotalRecordCount": 0})  # no watch history in the demo
                if path == "/Items":
                    return self.reply({"Items": list(jellyfin.values()), "TotalRecordCount": len(jellyfin)})
                m = re.fullmatch(r"/Items/(\w+)/Images/Primary", path)
                if m and m[1] in jellyfin:
                    svg = base64.b64decode(poster(jellyfin[m[1]]["Name"], 5)[0]["remoteUrl"].split(",")[1])
                    return self.reply(svg, ctype="image/svg+xml")
                return self.reply({"error": path}, 404)
            if path == "/system/status":
                return self.reply({"appName": self.app, "version": "demo"})
            if path == "/tag":
                return self.reply([])
            if self.app == "Radarr":
                if path == "/movie":
                    return self.reply(list(movies.values()))
                if m and m[1] == "movie" and int(m[2]) in movies:
                    return self.reply(movies[int(m[2])])
            else:
                sid = int(q.get("seriesId", ["0"])[0])
                if path == "/series":
                    return self.reply([series_view(s) for s in series.values()])
                if m and m[1] == "series" and int(m[2]) in series:
                    return self.reply(series_view(series[int(m[2])]))
                if path == "/episode":
                    return self.reply([e for e in episodes.values() if e["seriesId"] == sid])
                if path == "/episodefile":
                    return self.reply([{"id": e["episodeFileId"], "seasonNumber": e["seasonNumber"], "size": e["size"]}
                                       for e in episodes.values() if e["seriesId"] == sid and e["episodeFileId"]])
        self.reply({"error": path}, 404)

    def do_PUT(self):
        path, _ = self.parts()
        body, m = self.body(), re.fullmatch(r"/(\w+)/(\d+)", path)
        with lock:
            if path == "/episode/monitor":
                for eid in body["episodeIds"]:
                    episodes[eid]["monitored"] = body["monitored"]
                return self.reply([], 202)
            store = {"movie": movies, "series": series}.get(m and m[1])
            if store is not None and int(m[2]) in store:
                body.pop("statistics", None)
                store[int(m[2])].update(body)
                return self.reply(store[int(m[2])], 202)
        self.reply({"error": path}, 404)

    def do_DELETE(self):
        path, _ = self.parts()
        if self.app == "Jellyfin":
            with lock:
                jellyfin.pop(path.removeprefix("/Items/"), None)
            return self.reply({})
        m = re.fullmatch(r"/(\w+)/(\d+)", path)
        kind, i = (m[1], int(m[2])) if m else ("", 0)
        with lock:
            if kind == "movie":
                movies.pop(i, None)
            elif kind == "moviefile":
                for mv in movies.values():
                    if mv.get("movieFile", {}).get("id") == i:
                        mv.pop("movieFile"); mv["hasFile"], mv["sizeOnDisk"] = False, 0
            elif kind == "series":
                series.pop(i, None)
                for eid in [e for e, ep in episodes.items() if ep["seriesId"] == i]:
                    episodes.pop(eid)
            elif kind == "episodefile":
                for ep in episodes.values():
                    if ep["episodeFileId"] == i:
                        ep["episodeFileId"], ep["hasFile"] = 0, False
        self.reply({})


def serve(app, port):
    handler = type(app, (Handler,), {"app": app})
    ThreadingHTTPServer(("0.0.0.0", port), handler).serve_forever()


if __name__ == "__main__":
    threading.Thread(target=serve, args=("Radarr", 7878), daemon=True).start()
    threading.Thread(target=serve, args=("Jellyfin", 8096), daemon=True).start()
    print(f"demo Radarr :7878 ({len(movies)} movies), Sonarr :8989 ({len(series)} shows), "
          f"Jellyfin :8096 ({len(JELLYFIN_ONLY)} items not in Radarr/Sonarr), any API key", flush=True)
    serve("Sonarr", 8989)
