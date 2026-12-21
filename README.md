# Erasarr

**Automatic media cleanup for Emby/Jellyfin → Sonarr/Radarr**

No Trakt.tv required. Reads watch history directly from your media server.

---

## What it does

1. Connects to your **Emby** or **Jellyfin** server(s)
2. Checks which movies/episodes specific users have watched
3. Finds those items in **Radarr** (movies) and/or **Sonarr** (TV shows)
4. Optionally applies a **precondition tag** — only process items you've tagged
5. Takes configurable **actions** per rule: unmonitor, delete file, add tag
6. Respects a **delay** — wait N days after watching before acting
7. Runs on a **schedule** you define, or manually via the web UI
8. **Library Review** (off by default, turn it on under *Actions → Library Review*) — manual cleanup when you need
   space, separate from the automatic rules. Go through everything on disk in Radarr/Sonarr and decide keep or
   delete:
   - **Views** like Sonarr/Radarr: swipe cards (phone), list, small or large posters; pages with 50/100/250/500 per
     page; single and multi-select (select-all covers everything the filters match).
   - **Filters:** source (also items only on Jellyfin/Emby, not in Radarr/Sonarr), folder, type, show status
     (continuing/ended/upcoming), genre include/exclude, rating min/max, year from/to, search, sort.
   - **Shows:** delete the whole show or chosen seasons (expand a show in the list, or tap its card when swiping).
   - **⚙ Options:** *delete files, keep entry* (unmonitored, keeps its history, nothing downloads again; default) or
     *remove from Radarr/Sonarr* (optional import list exclusion). Swipe left deletes after a **3-second countdown**
     you can cancel (can be turned off); deleting several items always asks first, single items only if you turn
     that on.
   - Movie quality (e.g. Bluray-1080p from Radarr, or the resolution from Jellyfin/Emby) on posters, list and cards.
   - Decisions (keep/delete) are remembered; ✕ Finish shows the space freed per folder.
   - Items only on Jellyfin/Emby are listed with a badge and deleted through the media server.
   - While it's off (also via ⚙ Options) it isn't in the menu and your library is never loaded; turning it off
     deletes the saved decisions.
   - Try it on sample data: `docker compose -f docker-compose.demo.yml up --build -d` (fake Radarr, Sonarr,
     Jellyfin and Emby).
9. Optional **two-factor login** (TOTP, any authenticator app), **passkeys** (login without password, or instead of the code) and **single sign-on** (OpenID Connect: Authentik, Keycloak, Authelia…) under *Account & 2FA*
10. **Config export/import with optional password**: the export (it holds your API keys) can be encrypted in the
   browser (AES-256-GCM, PBKDF2-SHA256 600k); import detects an encrypted file and asks for the password. Needs HTTPS.
11. **Web UI in the Sonarr/Radarr style**: light and dark theme, desktop and phone layouts.

---

## Quick Start (prebuilt image — no build step)

Skip cloning the repo and building locally — pull the published image straight from GHCR:

```bash
docker run -d \
  --name erasarr \
  -p 5000:5000 \
  -v ./data:/data \
  ghcr.io/nenchi/erasarr:latest
```

Or in your own `docker-compose.yml`, use `image:` instead of `build: .`:

```yaml
services:
  erasarr:
    image: ghcr.io/nenchi/erasarr:latest
    ports:
      - "5000:5000"
    volumes:
      - ./data:/data
    restart: unless-stopped
```

---

## Quick Start (Python / manual)

```bash
pip install -r requirements.txt
DATA_DIR=./data python app.py
```

Or CLI-only (no web UI):

```bash
python cli.py              # normal run
python cli.py --dry-run    # preview, no changes made
python cli.py --data /custom/path   # custom data directory
```

---

## Configuration (via Web UI)

1. **Media Servers** → Add your Jellyfin/Emby address + API key
2. **Arr Apps** → Add Radarr and/or as many Sonarr instances as you need
3. **Actions** → Create actions that define what happens when media is watched
4. **Schedule** → Choose manual, interval, cron, or monthly
5. **Account & 2FA** → change your password, turn on two-factor login, add passkeys, set up single sign-on
6. **Library Review** → optional: turn it on under Actions to clean up by hand when you need space

### Actions

Each action is an independent policy that can target:

- **Specific media servers** — All servers or a custom selection
- **Specific users** — All users or individual user accounts
- **Content type** — All, Movies only, or Episodes only

Actions are processed in order. You can create multiple actions for different scenarios (e.g. one for movies, another for TV with a longer delay).

### Precondition Tag (important!)

If you set a **Precondition Tag** on a rule (e.g. `erasarr`), only items that have that tag in Radarr/Sonarr will be processed. This is the safest way to run — you explicitly opt in each title.

**Workflow:**
1. In Radarr: Settings → Tags → create tag `erasarr`
2. Apply the tag to any movie you want auto-managed after watching
3. Set `erasarr` as the precondition tag in the rule
4. Same for Sonarr series

Leave the precondition tag **empty** to process all watched items.

---

## Actions Explained

| Action | What happens |
|--------|-------------|
| **Unmonitor** | Tells Radarr/Sonarr to stop looking for upgrades |
| **Unmonitor Season** | Off by default. Unmonitors a Sonarr season once none of its episodes are monitored any more, including seasons finished earlier (also when their files were deleted). The newest season of a show Sonarr marks as *continuing* is never unmonitored: Sonarr would add its upcoming episodes as unmonitored |
| **↳ Force When Last Episode Watched** | Sub-option: unmonitors the season as soon as its last episode is watched, even if earlier episodes were skipped |
| **Delete File** | Deletes the media file from disk (⚠ irreversible!) |
| **Delete from Emby/Jellyfin** | Removes items not in Sonarr/Radarr via the media server API |
| **Add Tag** | Adds a tag to the movie/show (e.g. `processed`) |
| **Delay** | Waits N days after watched before doing anything |
| **Keep Last N Episodes** | Protects the N most recent episodes per show from deletion |
| **Require All Users Watched** | Only acts when every user covered by the rule has watched the item |

You can combine any of these. A common setup:
- Unmonitor ✓, Delete File ✓, Delay = 7 days
- This means: wait a week, then unmonitor + delete

---

## Multiple Sonarr Instances

You can add multiple Sonarr instances (e.g. Sonarr SD + Sonarr 4K).
Erasarr will check all of them for each watched episode.

---

## State & History

Erasarr keeps a state file (`data/state.json`) to remember what it has already
processed so it doesn't act on the same item twice.

- **Pending** items = watched but delay hasn't elapsed yet
- **Processed** items = action already taken, won't be touched again

You can clear the state from the Dashboard if needed.

---

## Storage

All configuration and credentials are stored in a **SQLite database** (`data/erasarr.db`).
Passwords are hashed with PBKDF2 (via werkzeug) — never stored in plain text.

If you have an existing `config.json` or `auth.json` from an earlier version, Erasarr will automatically migrate them into the database on first run.

---

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `DATA_DIR` | `/data` | Where the database and state file are stored |
| `PORT` | `5000` | Web UI port |
| `SECRET_KEY` | random | Flask session key (set a fixed value to keep sessions across restarts) |

---

## File Structure

```
erasarr/
├── Dockerfile
├── docker-compose.yml
├── docker-compose.demo.yml # demo with fake Radarr/Sonarr/Jellyfin/Emby
├── app/
│   ├── app.py              # Flask web application
│   ├── monitor.py          # Core monitoring logic
│   ├── cli.py              # Command-line interface (also --disable-2fa, --disable-passkeys)
│   ├── requirements.txt
│   ├── static/             # logo, app icons
│   └── templates/          # dashboard, review (Library Review), servers, arr, settings (Actions),
│                           # account (password + 2FA), login, login_2fa, register, …
├── tests/
│   ├── smoke_test.py       # end-to-end test against fake servers (CI)
│   ├── ui_check.js         # browser-side logic, Node only (CI)
│   └── demo_arr.py         # fake servers for the demo
└── data/                   # Created automatically (mount as volume)
    ├── erasarr.db          # SQLite database (config, auth, 2FA, review decisions, run log)
    └── state.json          # Processed item tracking
```

---

## Tests and releases

`tests/smoke_test.py` (standard library only) runs the app end to end against fake Jellyfin, Emby, Radarr and
Sonarr servers:

- web UI: first-user registration, login/logout, every page, config import/export
- two-factor login: setup with QR code, wrong and replayed codes refused, password alone not enough; `--disable-2fa`
- passkeys (software authenticator): adding needs the password, login without password, instead of the 2FA code, bad signature refused; `--disable-passkeys`
- single sign-on (fake OpenID Connect provider): unlinked account refused, linking needs the password, then login
- Library Review: library from Radarr, Sonarr and Jellyfin/Emby (ratings, seasons, show status, posters), saved
  decisions, both delete modes (with import list exclusion), single seasons, items only on a media server
- a dry run changes nothing; then a live run with four rules:
  - movies (Jellyfin and Emby users): unmonitored, tagged, file deleted; a movie watched just now waits for the delay
  - episodes with *keep last 2*: only the older watched files are deleted, unwatched episodes stay
  - episodes with a precondition tag: only the tagged show is touched, also when Sonarr's tag API is down
  - seasons: only with *Unmonitor Season* on, once no episode is monitored; with *force* as soon as the last episode is watched
- a second run changes nothing; Jellyfin gets only the `Authorization` header, Emby only `X-Emby-Token`
- the CLI (`cli.py --dry-run`, a live run, a missing database) on the same data

```bash
pip install -r app/requirements.txt
(cd app && DATA_DIR=/tmp/erasarr-test python app.py) &
CLI="python app/cli.py --data /tmp/erasarr-test" python3 tests/smoke_test.py http://127.0.0.1:5000
```

Browser-side logic is checked with Node, no packages: `node tests/ui_check.js` (Library Review filters, pages,
poster views, swipe delete with countdown, seasons, options, stats; config export encryption).

CI (`.github/workflows/docker-publish.yml`) builds the image and runs that test against the container on every pull
request and push, on `ubuntu-latest` and `ubuntu-26.04`. Only when it passes does it publish `ghcr.io/nenchi/erasarr`: `latest` on pushes to main,
`x.y.z` + `latest` on a `vx.y.z` tag.

**Dependencies are pinned** (`app/requirements.txt`, the Python image in the `Dockerfile`). Renovate opens a PR
for each update and the test runs on it. **Minor and patch updates of the pip packages** (flask 3.1.3 → 3.2.0) and
**Python patch updates** (3.14.9 → 3.14.10) are merged by Renovate once the test is green, and the merge makes an
**automatic patch release** (1.1.3 → 1.1.4) with notes like "Bump flask 3.1.3 → 3.2.0". **Major updates** and a new
**Python minor** version (3.14 → 3.15) stay a PR to merge by hand.

**Manual release:** bump `APP_VERSION` in `app/app.py`, commit, tag `vX.Y.Z` (CI checks that the tag matches) and
push the tag. A push that changes `APP_VERSION` itself makes no automatic release, even if requirements changed too. Then create the GitHub
Release for the tag (a tag alone makes none). Changes to docs or code only (no base image or requirements change)
make no release.

**Try a PR on a real install before merging:** Actions → *Test, build and publish Docker image* → *Run workflow* →
pick the PR's branch. After the tests it publishes only `ghcr.io/nenchi/erasarr:<branch>`: no `latest`, no version
tag, no release.

---

## Reverse Proxy (Nginx example)

```nginx
server {
    listen 80;
    server_name erasarr.yourdomain.com;

    location / {
        proxy_pass http://127.0.0.1:5000;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
    }
}
```

Add SSL via Let's Encrypt / Certbot.

---

## Troubleshooting

**Can't connect to Jellyfin/Emby?**
- Check the address includes `http://` and the correct port
- Make sure the API key has read access
- Test connection in the web UI before saving

**Items not being processed?**
- Check the precondition tag — is it applied to the media in Radarr/Sonarr?
- Check the delay — items may be in "Pending" status
- Try a Dry Run first to see what would happen

**2FA code refused?**
- Codes up to 60 s early or late are accepted. The error message says why a code failed:
  - *"that is the code from 150 s ago: set your device's clock to automatic"*: the phone's clock is off
  - *"not a code for this account"*: the code comes from another authenticator entry (an old setup, another Erasarr).
    Entries are named `Erasarr (<address>)` since 2.2.0. Run `--disable-2fa` (below) and set 2FA up again
- No time to fix it now: log in with a passkey, or use *Use a passkey instead* on the 2FA page

**Lost your 2FA device?**
- `docker exec erasarr python cli.py --data /data --disable-2fa <user>`, then log in with your password

**Lost a passkey device?**
- `docker exec erasarr python cli.py --data /data --disable-passkeys <user>` removes all passkeys of that user

**Passkeys and single sign-on behind a reverse proxy**
- The proxy must send `X-Forwarded-Proto` (Traefik, Caddy and nginx proxy manager do) and use HTTPS: browsers allow passkeys only there (or on `localhost`)
- A passkey works only on the address it was added on: using Erasarr at two addresses means one passkey per address
- Single sign-on: create an OAuth2/OpenID client (confidential) at your provider with the redirect URL shown under *Account & 2FA* (`https://<your address>/login/sso/callback`), enter issuer URL, client ID and secret, then *Link* your account once. Erasarr's 2FA is not asked on that path: the provider does its own
- Authentik example: *Applications → Providers → Create → OAuth2/OpenID Provider*, client type *Confidential*,
  redirect URIs (strict) `https://<your address>/login/sso/callback` for each address, then an application using it.
  Issuer URL in Erasarr: `https://<authentik>/application/o/<application slug>/`. Users are matched by the provider's
  `sub`, not by name: link once from *Account & 2FA* while logged in

**Want to reprocess something?**
- Clear state from the Dashboard (resets all tracking)
- Or manually edit `data/state.json`


---

## Disclaimer

This tool is provided **as-is**, for personal use only, as an automation utility.

- The author(s) take **no responsibility** for any data loss, deleted files, or unintended consequences resulting from the use of this software.
- **You are solely responsible** for how you configure and run this tool on your own systems.
- This project does **not** download, distribute, or interact with copyrighted content in any way — it only manages metadata and local files you already own and store on your own infrastructure.
- Use this software **at your own risk**. Always test with a **Dry Run** before enabling live deletions.

---

## Credits

App logos in `app/static/icons/` (Radarr, Sonarr, Jellyfin, Emby) are from
[homarr-labs/dashboard-icons](https://github.com/homarr-labs/dashboard-icons) (Apache-2.0). The names and logos belong
to their projects; they are only used to show which app a connection is for.

## License

MIT — free to use, modify, fork, and distribute. See [LICENSE](LICENSE) for the full text.
