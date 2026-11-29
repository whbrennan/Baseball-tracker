# Baseball Tracker

College baseball stats, schedules and live scores for the players our family
follows (23 players at 21 schools, D1 to NJCAA).

**Dashboard:** https://whbrennan.github.io/Baseball-tracker/
(add `?debug=1` to the address for a troubleshooting console)

Everything runs for free: scrapers on GitHub Actions read the schools' public
stats and schedule pages and write a Google Sheet; the dashboard reads the
sheet. Live scores for D1 games come from ESPN.

## Adding a player

1. **Players tab** in the Google Sheet: add a row with a new `PlayerID`
   (P024, P025, ...), `Name`, `School`, `Division` (D1, D2, D3 or NJCAA),
   `Type` (Hitter or Pitcher), `Jersey` number and `Stats_URL` (the school's
   baseball stats page, for example `https://umterps.com/sports/baseball/stats/2026`).
2. **New school?** Add it to `schools.json` with its schedule page
   (`https://<site>/sports/baseball/schedule/{season}`), division and, for D1,
   its ESPN team ID (`python check_espn_ids.py` checks it).
3. **Today tab:** add the player's name under the school in `SCHOOL_PLAYERS`
   near the top of the script in `index.html`.
4. Run **Check Players Sheet** (dry run) and then **Baseball Stats Scraper**
   from the Actions tab, and look at the Run_Log tab.

## Each season

Follow [PRESEASON.md](PRESEASON.md) in January: set the season in
`season.json`, run the Preseason URL Check, review the roster. The Maintenance
workflow opens it as a checklist issue.

## Safety nets

- **Backups:** every tab is saved nightly in season (weekly otherwise) to the
  `data-backup` branch. [RESTORE.md](RESTORE.md) explains putting data back.
- **Run_Log tab:** one line per scraper run; a run that fails badly turns the
  Actions run red, and GitHub emails the owner.
- **Security:** code scanning, dependency checks and a weekly report issue.
  See [SECURITY.md](SECURITY.md).

## For developers

See [CLAUDE.md](CLAUDE.md) for how the code fits together, how to run each
scraper and the tests, and the project's conventions. Planned work is in the
GitHub issues, grouped by milestone.

    pip install -r requirements-dev.txt
    python -m playwright install --with-deps chromium
    python -m pytest
