# CLAUDE.md

Guide for AI coding sessions (and people) working on this repository.

## What this is

A dashboard that tracks about 23 college baseball players for family. It must
stay **free** (GitHub Actions, a Google Sheet, GitHub Pages, public school
websites) and the repository is **public**.

```
school websites (Sidearm) ──> scraper.py / scrape_schedule.py on GitHub Actions
                                   │  (service account, Sheets scope only)
                                   v
                           Google Sheet (public, read-only to the world)
                                   │  (gviz CSV, no login)
                                   v
                     index.html on GitHub Pages (+ ESPN live scores)
```

## Files

| File | What it does |
|---|---|
| `scraper.py` | Stats: loads each player's stats page once per run (Playwright), reads batting/pitching/fielding, writes the current-stats tabs and history snapshots in one batch per tab |
| `scrape_schedule.py` | Schedules: fetches each school's `?print=true` schedule page (requests + BeautifulSoup) and rewrites the Schedule tab |
| `index.html` | The whole dashboard (vanilla JS + Chart.js). Reads the sheet's tabs as CSV |
| `season.json`, `season.py` | The tracked season and the rules that turn it into URLs and dates |
| `schools.json` | One entry per school: schedule URL template, division, ESPN team ID, optional layout overrides, optional `first_season` / `last_season` (a school added ahead of time is skipped until then) |
| `roster_watch.json`, `roster_watch.py` | Next season's roster changes, checked weekly against each school's official roster page (number, position, class, two-way) into one issue labelled `roster-watch`. Report only |
| `sites.py` | Browser user agent and per-site layout overrides |
| `run_status.py` | End-of-run summary: Run_Log tab, job summary, exit 1 when >25% failed |
| `check_season.py` | Preseason check that every schedule/stats URL works for a season |
| `backup_sheet.py` | Nightly CSV backup of every tab to the `data-backup` branch |
| `fix_players_sheet.py`, `repair_history.py`, `fix_history.py` | Manual maintenance, dry run by default (`--apply` to write) |
| `check_espn_ids.py` | Verifies `espn_team_id` values against ESPN's baseball team list |
| `security_report.py` | Builds the weekly security report issue |
| `tests/` | Offline tests: saved real pages in `tests/fixtures/`, an in-memory fake of gspread in `tests/fake_sheets.py` |

## Sheet tabs

- **Players**: `PlayerID, Name, School, Division (D1/D2/D3/NJCAA), Type (Hitter/Pitcher), Jersey, Stats_URL`. Hitters get batting + fielding, pitchers get pitching.
- **Batting, Pitching, Defense**: one current row per player: `Last_Updated, PlayerID, Name, School, Division`, the stat columns (`BATTING_COLS`, `PITCHING_COLS`, `DEFENSE_COLS` in `scraper.py`), `Season`.
- **Batting_History, Pitching_History, Defense_History**: a snapshot each time a player's line changes; also `Scraped_At_UTC, Business_Date_ET`.
- **Schedule**: `SCHOOL, DIVISION, DATE, TIME, OPPONENT, HOME_AWAY (H/A/N), LOCATION, TV, RESULT, ESPN_TEAM_ID, LAST_UPDATED, SEASON, STATUS, GAME_NUM, GAME_ID, NOTE`. `STATUS` is scheduled / final / postponed / cancelled / suspended (the dashboard adds "live" from ESPN); `GAME_NUM` numbers a school's games each day (doubleheaders); `GAME_ID` is the school plus the site's game or box-score ID (those repeat across sites), else school-date-number; `NOTE` holds text from the time cell such as "note date change" or "Suspended to 4/26 at 11 A.M.".
- **Scrape_Log** (one row per player per run) and **Run_Log** (one row per run: status, failures, events).

Columns are matched by header name, so order doesn't matter; new columns go after the last named header.

## Running things

```bash
pip install -r requirements-dev.txt
python -m playwright install --with-deps chromium
python -m pytest                       # offline, ~15 s

# Need GOOGLE_CREDENTIALS (service-account JSON) and SPREADSHEET_ID:
python scraper.py P002                 # one player (or TEST_PLAYER_ID=P002)
python scraper.py                      # everyone
python scrape_schedule.py              # every school
python scrape_schedule.py --today      # only schools with a game today

python check_season.py --season 2027   # preseason URL check (writes nothing)
python -m http.server 8000             # dashboard at http://localhost:8000/?debug=1
```

Environment: `GOOGLE_CREDENTIALS`, `SPREADSHEET_ID` (Actions secrets),
`SEASON` (overrides `season.json`), `TEST_PLAYER_ID`.

In a cloud session there are no sheet credentials: test with fixtures and the
fake sheet, read the live sheet through its public CSV
(`https://docs.google.com/spreadsheets/d/<id>/gviz/tq?tqx=out:csv&sheet=<tab>`),
and prove a change by dispatching the workflow on the working branch and
reading the Run_Log tab. A new workflow file can't be dispatched until it is
on main.

## Workflows

`scrape.yml` (stats; every 2 h Feb-Jun, weekly otherwise), `scrape_schedule.yml`
(every 3 h Feb-Jun, plus today's schools every 30 min in game hours; daily in
January, weekly otherwise), `backup.yml` (nightly
in season), `tests.yml`, `security.yml` (CodeQL advanced setup, pip-audit,
weekly report issue), `maintenance.yml` (monthly keep-alive, January
checklist), `roster_watch.yml` (weekly roster report issue), and manual ones: `preseason.yml`, `fix_players.yml`,
`repair_history.yml`, `fix_history.yml`. Everything that writes the stats tabs
shares the `sheet-stats` concurrency group.

## Site quirks worth knowing

- Sidearm stats pages come in two layouts. **Classic**: every table is on the
  page. **Dropdown** (Nuxt): one table shows; the rest are in the page's
  embedded data (`individualStats`). The scraper uses the visible table, then
  the embedded data, then the Batting/Pitching/Fielding dropdown.
- `SB-ATT` is steals-attempts; **CS = attempts - steals**.
- Innings like `7.2` mean 7 2/3: use `innings_to_outs()` / `innings_value()`.
- A season's page that isn't published yet **redirects** to the base page.
  Virginia Wesleyan moved to battenathletics.com.
- Schedule print pages: most are tables; GW's is embedded JSON
  (`schedule_layout: "json"`). ETSU gives home/away in its own "At" column.
- Iona sometimes serves a blank page; the page-load retry gets through.
- Safety rules in the scraper: a failed page raises `ScrapeError` and writes
  nothing; counting stats that go **down** within a season are refused; a
  school's previous schedule rows are kept when its scrape comes back empty
  or far shorter.

## Conventions

- **No paid services**, no new hosting. The repo is public: never commit
  credentials (`.gitignore` covers the usual files).
- **Work is tracked in GitHub issues** with milestones (Before Opening Day,
  In Season, Summer Ball). Read the issue before starting.
- **One batch of related issues per pull request**, using
  `.github/pull_request_template.md`. Open it when the tests pass and a branch
  run of the affected scrapers is clean.
- **Don't edit the Google Sheet by hand from code sessions.** Changes to
  existing history rows need the owner's go-ahead; maintenance scripts are
  dry-run first, and the nightly backup on `data-backup` is the restore point
  (`RESTORE.md`).
- **Security**: escape everything the dashboard puts into HTML (`esc()`,
  `jsArg()`); workflows get read-only tokens unless a job needs more; inputs
  reach shell commands through environment variables. See `SECURITY.md`.
- Season rollover: `PRESEASON.md`.
