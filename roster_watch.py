"""
roster_watch.py
Checks the coming season's roster changes against each school's official
roster page, and reports what it finds. Writes nothing to the sheet.

For each player in roster_watch.json:
  joining: listed on the new season's roster? With number, position, class,
           bats/throws, and whether the position says hitter, pitcher or
           two-way. Or: not listed yet / roster not published yet.
  leaving: still on the new season's roster?

Roster pages are Sidearm print pages (/sports/baseball/roster/<season>?print=true),
read with requests; both the table and the card layouts are understood. A
season that isn't published yet redirects, as the schedule pages do.

Usage:
    python roster_watch.py            # prints the report (Markdown)
    python roster_watch.py --issue    # also opens/updates the Roster Watch issue (Actions)
"""

import json
import os
import pathlib
import re
import subprocess
import sys
import time
from urllib.parse import urlparse

import requests
from bs4 import BeautifulSoup

from sites import BROWSER_UA, load_schools

WATCH_FILE = pathlib.Path(__file__).resolve().parent / "roster_watch.json"
PITCHER_POSITIONS = {"P", "RHP", "LHP", "PITCHER"}
ISSUE_LABEL = "roster-watch"


# ── reading roster pages ──────────────────────────────────────────────────────

def roster_url(school_cfg, season=None):
    """The school's roster print page (for a season, or the site's default)."""
    host = urlparse(school_cfg.get("schedule_url", "")).netloc
    path = f"/sports/baseball/roster/{season}" if season else "/sports/baseball/roster"
    return f"https://{host}{path}?print=true" if host else ""


def _clean(text):
    return " ".join(str(text or "").split())


def parse_roster(html):
    """[{name, jersey, position, year, bats_throws}] from a roster print page."""
    soup = BeautifulSoup(html, "html.parser")
    for table in soup.find_all("table"):
        rows = table.find_all("tr")
        if not rows:
            continue
        hdr = [_clean(c.get_text(" ")).lower().rstrip(".") for c in rows[0].find_all(["th", "td"])]
        if "name" not in hdr or not any(h.startswith("pos") for h in hdr):
            continue

        def col(*names):
            return next((i for i, h in enumerate(hdr) if h in names), None)
        i_no, i_name = col("no", "#", "number"), col("name")
        i_pos = next(i for i, h in enumerate(hdr) if h.startswith("pos"))
        i_yr, i_bt = col("cl", "yr", "year", "class", "academic year"), col("b/t", "bats/throws")
        players = []
        for row in rows[1:]:
            cells = [_clean(c.get_text(" ")) for c in row.find_all(["th", "td"])]
            get = lambda i: cells[i] if i is not None and i < len(cells) else ""
            if get(i_name):
                players.append({"name": get(i_name), "jersey": get(i_no), "position": get(i_pos),
                                "year": get(i_yr), "bats_throws": get(i_bt)})
        return players

    players = []
    for card in soup.select("li.sidearm-roster-player"):
        def first(cls):
            el = card.select_one(f".{cls}")
            return _clean(el.get_text(" ")) if el else ""
        jersey = first("sidearm-roster-player-jersey-number")
        name = first("sidearm-roster-player-name")
        if jersey and name.startswith(jersey + " "):
            name = name[len(jersey) + 1:]
        positions = [_clean(e.get_text(" ")) for e in card.select(".sidearm-roster-player-position-long-short")]
        bt = first("sidearm-roster-player-custom1")
        players.append({"name": name, "jersey": jersey,
                        "position": positions[-1] if positions else first("sidearm-roster-player-position"),
                        "year": first("sidearm-roster-player-academic-year"),
                        "bats_throws": bt if re.fullmatch(r"[LRS]\s*[-/]\s*[LR]", bt) else ""})
    return players


def season_of_page(html):
    """The season a roster page shows, from its title ("2026 Baseball Roster - ...")."""
    soup = BeautifulSoup(html, "html.parser")
    m = re.search(r"\b(20\d\d)\b", soup.title.get_text() if soup.title else "")
    return int(m.group(1)) if m else None


def fetch(url):
    """(status, html, redirect location)."""
    resp = requests.get(url, headers={"User-Agent": BROWSER_UA}, timeout=30, allow_redirects=False)
    return resp.status_code, resp.text, resp.headers.get("Location", "")


# ── matching ──────────────────────────────────────────────────────────────────

def _tokens(name):
    name = _clean(name)
    if "," in name:  # "Bowden, Michael"
        last, _, first_ = name.partition(",")
        name = f"{first_} {last}"
    return [t for t in re.sub(r"[^a-z' -]", "", name.lower()).replace("-", " ").split() if t]


def find_player(name, roster):
    """Roster entries matching name: every given name part must match (a surname
    alone matches any first name)."""
    want = _tokens(name)
    if not want:
        return []
    hits = []
    for p in roster:
        have = _tokens(p["name"])
        if want[-1] in have and all(t in have for t in want[:-1]):
            hits.append(p)
    return hits


def player_type(position):
    """Hitter, Pitcher or Two-way from a roster position like "RHP", "OF" or "INF/RHP"."""
    parts = {p.upper() for p in re.split(r"[/,\s]+", str(position or "")) if p}
    if not parts:
        return "unknown"
    pitch = bool(parts & PITCHER_POSITIONS)
    other = bool(parts - PITCHER_POSITIONS)
    return "Two-way" if pitch and other else "Pitcher" if pitch else "Hitter"


# ── report ────────────────────────────────────────────────────────────────────

def check_school(school_cfg, season, cache):
    """{"state": published|not_published|error, "season": shown season, "roster": [...], "detail": str}."""
    key = school_cfg.get("school")
    if key in cache:
        return cache[key]
    result = {"state": "error", "season": None, "roster": [], "detail": ""}
    try:
        status, html, location = fetch(roster_url(school_cfg, season))
        if status in (301, 302, 303, 307, 308):
            # Not published yet: look at the default page for what's there now.
            result.update(state="not_published", detail=f"{season} roster not published yet")
            d_status, d_html, _ = fetch(roster_url(school_cfg))
            if d_status == 200:
                result.update(season=season_of_page(d_html), roster=parse_roster(d_html))
        elif status == 200:
            # No year in the title (Gardner-Webb): it is still the page asked
            # for, since the season's address didn't redirect.
            shown = season_of_page(html) or season
            roster = parse_roster(html)
            if shown == season and roster:
                result.update(state="published", season=shown, roster=roster)
            else:
                result.update(state="not_published", season=shown, roster=roster,
                              detail=(f"{season} page lists no players (not posted yet, or a page layout "
                                      f"the watch can't read)") if shown == season
                              else f"page shows the {shown} roster")
        else:
            result["detail"] = f"HTTP {status}"
    except requests.ConnectionError:
        result["detail"] = "could not connect to the site"
    except Exception as e:
        result["detail"] = str(e).splitlines()[0][:120]
    cache[key] = result
    time.sleep(1)
    return result


def _line(p):
    bits = [f"#{p['jersey']}" if p.get("jersey") else "no number yet", p.get("position", ""),
            p.get("year", ""), p.get("bats_throws", "")]
    return ", ".join(b for b in bits if b) + f" ({player_type(p.get('position'))})"


def build_report(watch, schools, check=check_school):
    season = watch["season"]
    by_name = {s["school"]: s for s in schools}
    cache = {}
    lines = [f"# Roster watch: {season} season", "",
             "Checked against each school's official roster. Updated weekly by the Roster Watch workflow; "
             "edit `roster_watch.json` to change the list.", "", "## Joining", ""]
    counts = {"found": 0, "waiting": 0, "problem": 0}
    for entry in watch.get("joining", []):
        name, expect = entry["name"], entry.get("expect", "unknown")
        found = []
        notes = []
        for school in [entry["school"]] + entry.get("also_check", []):
            cfg = by_name.get(school)
            if not cfg:
                notes.append(f"{school}: not in schools.json")
                continue
            res = check(cfg, season, cache)
            hits = find_player(name, res["roster"]) if res["state"] == "published" else []
            if hits:
                found += [(school, h) for h in hits]
            elif res["state"] == "published":
                notes.append(f"{school}: not on the {season} roster")
            elif res["state"] == "not_published":
                earlier = find_player(name, res["roster"])
                seen = f"; listed on the {res['season']} roster" if earlier and res["season"] else ""
                notes.append(f"{school}: {res['detail']}{seen}")
            else:
                notes.append(f"{school}: could not check ({res['detail']})")
        if found:
            counts["found"] += 1
            detail = "; ".join(f"{s}: {_line(h)}" for s, h in found)
            flag = ""
            types = {player_type(h.get("position")) for _, h in found}
            if expect != "unknown" and types != {expect}:
                flag = f" — expected {expect}, check"
            if len(found) > 1:
                flag += " — more than one match, check"
            lines.append(f"- [x] **{name}**: {detail}{flag}")
        else:
            counts["problem" if any("could not check" in n or "not in schools.json" in n for n in notes) else "waiting"] += 1
            lines.append(f"- [ ] **{name}**: " + "; ".join(notes))
        if entry.get("note"):
            lines.append(f"  - {entry['note']}")

    lines += ["", "## Leaving", ""]
    for entry in watch.get("leaving", []):
        name, school = entry["name"], entry["school"]
        cfg = by_name.get(school)
        res = check(cfg, season, cache) if cfg else {"state": "error", "detail": "not in schools.json", "roster": []}
        if res["state"] == "published":
            hits = find_player(name, res["roster"])
            state = (f"still on the {season} roster: {_line(hits[0])}" if hits
                     else f"not on the {season} roster (confirms leaving)")
            box = "x" if not hits else " "
        else:
            state, box = (res["detail"] or "could not check"), " "
        if entry.get("confirmed"):
            box, state = "x", f"confirmed leaving; {state}"
        lines.append(f"- [{box}] **{name}** ({school}): {state}")
        if entry.get("note"):
            lines.append(f"  - {entry['note']}")

    lines += ["", f"FOUND: {counts['found']} of {len(watch.get('joining', []))}"]
    return "\n".join(lines) + "\n"


def update_issue(report, season):
    """Open or update the single Roster Watch issue (needs GH_TOKEN, GH_REPO)."""
    title = f"Roster watch: {season} season"
    subprocess.run(["gh", "label", "create", ISSUE_LABEL, "--color", "1D76DB",
                    "--description", "Opened by the Roster Watch workflow", "--force"], check=True)
    number = subprocess.run(["gh", "issue", "list", "--label", ISSUE_LABEL, "--state", "open",
                             "--json", "number", "--jq", ".[0].number // empty"],
                            check=True, capture_output=True, text=True).stdout.strip()
    with open("roster_report.md", "w", encoding="utf-8") as f:
        f.write(report)
    if number:
        subprocess.run(["gh", "issue", "edit", number, "--body-file", "roster_report.md"], check=True)
    else:
        subprocess.run(["gh", "issue", "create", "--title", title, "--label", ISSUE_LABEL,
                        "--body-file", "roster_report.md"], check=True)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    watch = json.loads(WATCH_FILE.read_text())
    report = build_report(watch, load_schools())
    print(report)
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a") as f:
            f.write(report)
    if "--issue" in argv:
        update_issue(report, watch["season"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
