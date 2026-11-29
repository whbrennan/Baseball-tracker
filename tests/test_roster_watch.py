"""roster_watch.py: reading official roster pages and reporting the coming season's changes."""

import json

import pytest

import roster_watch as R
import season
from conftest import ROOT, load_fixture


def test_card_layout_roster():
    roster = R.parse_roster(load_fixture("cnu_roster_2027"))
    assert len(roster) == 54
    bowden = R.find_player("Michael Bowden", roster)
    assert bowden == [{"name": "Michael Bowden", "jersey": "49", "position": "OF",
                       "year": "Fr.", "bats_throws": "R-R"}]


def test_table_layout_roster():
    roster = R.parse_roster(load_fixture("wm_roster_2027"))
    assert len(roster) == 39
    assert roster[0]["name"] == "Afton Koch" and roster[0]["jersey"] == "1" and roster[0]["position"] == "UTL"
    assert R.find_player("Chad Yates", roster) == []


def test_season_of_page():
    assert R.season_of_page(load_fixture("cnu_roster_2027")) == 2027
    assert R.season_of_page(load_fixture("bridgewater_roster")) == 2026


@pytest.mark.parametrize("name, roster_name, hit", [
    ("Michael Bowden", "Michael Bowden", True),
    ("Michael Bowden", "Bowden, Michael", True),
    ("Drinkwine", "Jake Drinkwine", True),        # surname only
    ("Andrew Webb", "Maddox Webb", False),        # same surname, other player
    ("Colton Hicks", "Colton Hicks-Smith", True),   # hyphenated surname: shown for a person to confirm
    ("Eddie Ridolfi", "Eddie Ridolfi", True),
])
def test_find_player(name, roster_name, hit):
    assert bool(R.find_player(name, [{"name": roster_name}])) is hit


@pytest.mark.parametrize("position, kind", [
    ("OF", "Hitter"), ("C", "Hitter"), ("UTL", "Hitter"), ("INF", "Hitter"),
    ("RHP", "Pitcher"), ("LHP", "Pitcher"), ("P", "Pitcher"),
    ("INF/RHP", "Two-way"), ("RHP/OF", "Two-way"), ("", "unknown"),
])
def test_player_type(position, kind):
    assert R.player_type(position) == kind


def test_roster_url():
    cfg = {"schedule_url": "https://www.cnusports.com/sports/baseball/schedule/{season}"}
    assert R.roster_url(cfg, 2027) == "https://www.cnusports.com/sports/baseball/roster/2027?print=true"
    assert R.roster_url(cfg) == "https://www.cnusports.com/sports/baseball/roster?print=true"


def fake_check(results):
    return lambda cfg, season, cache: results[cfg["school"]]


def test_report():
    cnu = R.parse_roster(load_fixture("cnu_roster_2027"))
    wm = R.parse_roster(load_fixture("wm_roster_2027"))
    bw = R.parse_roster(load_fixture("bridgewater_roster"))
    watch = {"season": 2027,
             "joining": [{"name": "Michael Bowden", "school": "CNU", "expect": "Hitter"},
                         {"name": "Aiden Spagna", "school": "BC", "also_check": ["Bridgewater"], "expect": "Hitter"},
                         {"name": "Eddie Ridolfi", "school": "Shenandoah", "expect": "Pitcher"},
                         {"name": "Someone", "school": "Nowhere"}],
             "leaving": [{"name": "Chad Yates", "school": "WM"}, {"name": "Chase Obstgarten", "school": "Bridgewater"}]}
    schools = [{"school": s} for s in ("CNU", "BC", "Bridgewater", "Shenandoah", "WM")]
    results = {
        "CNU": {"state": "published", "season": 2027, "roster": cnu, "detail": ""},
        "WM": {"state": "published", "season": 2027, "roster": wm, "detail": ""},
        "BC": {"state": "error", "season": None, "roster": [], "detail": "HTTP 403"},
        "Bridgewater": {"state": "not_published", "season": 2026, "roster": bw, "detail": "2027 roster not published yet"},
        "Shenandoah": {"state": "published", "season": 2027, "roster": [{"name": "Eddie Ridolfi", "jersey": "12", "position": "INF/RHP", "year": "Fr.", "bats_throws": "R-R"}], "detail": ""},
    }
    report = R.build_report(watch, schools, check=fake_check(results))
    assert "- [x] **Michael Bowden**: CNU: #49, OF, Fr., R-R (Hitter)" in report
    assert "**Aiden Spagna**: BC: could not check (HTTP 403); Bridgewater: 2027 roster not published yet" in report
    assert "**Eddie Ridolfi**: Shenandoah: #12, INF/RHP, Fr., R-R (Two-way) — expected Pitcher, check" in report
    assert "Nowhere: not in schools.json" in report
    assert "- [x] **Chad Yates** (WM): not on the 2027 roster (confirms leaving)" in report
    assert "- [ ] **Chase Obstgarten** (Bridgewater): 2027 roster not published yet" in report
    assert report.rstrip().endswith("FOUND: 2 of 4")


def test_watch_list_matches_schools_json():
    watch = json.loads((ROOT / "roster_watch.json").read_text())
    schools = {s["school"] for s in json.loads((ROOT / "schools.json").read_text())}
    for entry in watch["joining"] + watch["leaving"]:
        assert entry["school"] in schools, entry
        for other in entry.get("also_check", []):
            assert other in schools, other


# ── schools added ahead of their first season ─────────────────────────────────

def test_active_in():
    assert season.active_in({}, 2026)
    assert not season.active_in({"first_season": 2027}, 2026)
    assert season.active_in({"first_season": 2027}, 2027)
    assert not season.active_in({"last_season": 2026}, 2027)


def test_new_schools_wait_for_2027():
    import check_season as C
    schools = json.loads((ROOT / "schools.json").read_text())
    now = {label for label, _ in C.targets(2026, schools, [])}
    later = {label for label, _ in C.targets(2027, schools, [])}
    assert "schedule: Gardner-Webb" not in now and "schedule: Gardner-Webb" in later
    assert len(now) == 21 and len(later) == 25  # +6 new schools, -W&M and Harford


def test_season_page_without_a_year_in_its_title(monkeypatch):
    html = load_fixture("cnu_roster_2027").replace("2027 Baseball Roster", "Baseball Roster")
    monkeypatch.setattr(R, "fetch", lambda url: (200, html, ""))
    monkeypatch.setattr(R.time, "sleep", lambda s: None)
    res = R.check_school({"school": "X", "schedule_url": "https://x.edu/sports/baseball/schedule/{season}"}, 2027, {})
    assert res["state"] == "published" and res["season"] == 2027 and len(res["roster"]) == 54


def test_season_page_with_an_empty_roster(monkeypatch):
    monkeypatch.setattr(R, "fetch", lambda url: (200, "<title>2027 Baseball Roster</title>", ""))
    monkeypatch.setattr(R.time, "sleep", lambda s: None)
    res = R.check_school({"school": "X", "schedule_url": "https://x.edu/sports/baseball/schedule/{season}"}, 2027, {})
    assert res["state"] == "not_published" and res["detail"].startswith("2027 page lists no players")
