"""stat_events(): first appearances and thresholds, as data (no notifications)."""

import pytest

import scraper as S

PLAYER = {"PlayerID": "P1", "Name": "Pat", "School": "Univ", "Division": "D1"}


def season_row(**stats):
    row = {"Season": str(S.SEASON), "Last_Updated": f"{S.SEASON}-03-01 10:00"}
    row.update(stats)
    return row


def bat(**stats):
    base = dict.fromkeys(S.BATTING_COLS, "0")
    base.update(stats)
    return base


def pit(**stats):
    base = dict.fromkeys(S.PITCHING_COLS, "0")
    base.update(stats)
    return base


def kinds(events):
    return [(e["kind"], e.get("stat")) for e in events]


def test_first_appearance_for_a_new_player():
    events = S.stat_events(PLAYER, "batting", bat(G="1", AB="3", H="1", AVG=".333"), None)
    assert kinds(events) == [("first_appearance", None)]
    assert "Pat (Univ, D1) has arrived" in events[0]["message"]


def test_first_appearance_after_an_all_zero_row():
    old = season_row(**bat())
    assert kinds(S.stat_events(PLAYER, "batting", bat(G="1", AB="3", H="1"), old)) == [("first_appearance", None)]


def test_no_events_without_change():
    old = season_row(**bat(G="5", AB="20", H="5", HR="1", AVG=".250"))
    assert S.stat_events(PLAYER, "batting", bat(G="5", AB="20", H="5", HR="1", AVG=".250"), old) == []


def test_threshold_newly_crossed():
    old = season_row(**bat(G="5", AB="20", H="5", HR="0", AVG=".250"))
    events = S.stat_events(PLAYER, "batting", bat(G="6", AB="24", H="6", HR="1", AVG=".250"), old)
    assert kinds(events) == [("threshold", "HR")]
    assert events[0]["message"].endswith("HR 1 (was 0)")


def test_lower_is_better_threshold():
    old = season_row(**pit(G="3", IP="9.0", ERA="1.50"))
    events = S.stat_events(PLAYER, "pitching", pit(G="4", IP="12.0", ERA="0.75"), old)
    assert ("threshold", "ERA") in kinds(events)


@pytest.mark.parametrize("old_ip, new_ip, fires", [
    ("6.1", "6.2", False),   # 6 2/3 innings is still under 7
    ("6.2", "7.0", True),
    ("7.0", "7.1", False),   # already over
])
def test_innings_threshold_counts_thirds(old_ip, new_ip, fires):
    old = season_row(**pit(G="3", IP=old_ip))
    events = S.stat_events(PLAYER, "pitching", pit(G="4", IP=new_ip), old)
    assert (("threshold", "IP") in kinds(events)) is fires


def test_last_seasons_row_is_not_a_baseline(monkeypatch):
    old = {"Season": str(S.SEASON - 1), "Last_Updated": f"{S.SEASON - 1}-06-01 10:00",
           **bat(G="50", AB="200", H="60", HR="10")}
    events = S.stat_events(PLAYER, "batting", bat(G="1", AB="4", H="1", HR="1"), old)
    # A new season's first game is a first appearance, not "HR fell from 10".
    assert kinds(events) == [("first_appearance", None)]


def test_defense_has_no_events():
    assert S.stat_events(PLAYER, "defense", {"TC": "5"}, None) == []


def test_events_note():
    events = [{"message": f"m{i}"} for i in range(12)]
    assert S.events_note([]) == ""
    assert S.events_note(events[:2]) == "Events: m0; m1"
    assert S.events_note(events).endswith("m9; and 2 more")


def test_no_pushover_left():
    assert not hasattr(S, "push") and not hasattr(S, "PUSHOVER_TOKEN")
