"""Transform raw_nba_* JSON into the app's games / players / player_game_stats rows.

Reads the schedule and the 11 stored box-score endpoints per game, maps them
into the 147-column player_game_stats schema (identical to how the historical
171k rows were built), and fills the FK parents (games, and any player not yet
in players) first. Runs as a dry run unless --commit is passed.

Usage:
    python -m jobs.bridge [--since YYYY-MM-DD] [--commit]
"""

import argparse
import re
import sys
import time
import unicodedata
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import psycopg2.errors
import psycopg2.extras
import requests

from jobs.db import connect
from jobs.nba import GAME_TYPES, current_season

ET = ZoneInfo("America/New_York")
GAME_TYPE_LABEL = {"002": "regular", "004": "playoff", "005": "playoff"}

# player_game_stats column <- camelCase field, grouped by the endpoint it comes from.
TRAD = {
    "pts": "points", "rebs": "reboundsTotal", "asts": "assists", "stls": "steals",
    "blks": "blocks", "fg3m": "threePointersMade", "tovs": "turnovers",
    "fga": "fieldGoalsAttempted", "fgm": "fieldGoalsMade", "fta": "freeThrowsAttempted",
    "ftm": "freeThrowsMade", "fg3a": "threePointersAttempted", "oreb": "reboundsOffensive",
    "dreb": "reboundsDefensive", "fouls_personal": "foulsPersonal",
    "fg_pct": "fieldGoalsPercentage", "fg3_pct": "threePointersPercentage",
    "ft_pct": "freeThrowsPercentage", "plus_minus": "plusMinusPoints",
}
ADV = {
    "efg_pct": "effectiveFieldGoalPercentage", "ts_pct": "trueShootingPercentage",
    "offensive_rating": "offensiveRating", "defensive_rating": "defensiveRating",
    "net_rating": "netRating", "estimated_offensive_rating": "estimatedOffensiveRating",
    "estimated_defensive_rating": "estimatedDefensiveRating",
    "estimated_net_rating": "estimatedNetRating", "usage_rate": "usagePercentage",
    "estimated_usage_pct": "estimatedUsagePercentage", "pace": "pace",
    "estimated_pace": "estimatedPace", "pace_per40": "pacePer40",
    "possessions": "possessions", "pie": "PIE", "assist_pct": "assistPercentage",
    "assist_to_turnover": "assistToTurnover", "assist_ratio": "assistRatio",
    "turnover_ratio": "turnoverRatio", "offensive_rebound_pct": "offensiveReboundPercentage",
    "defensive_rebound_pct": "defensiveReboundPercentage", "rebound_pct": "reboundPercentage",
}
MISC = {
    "points_off_turnovers": "pointsOffTurnovers", "points_second_chance": "pointsSecondChance",
    "points_fast_break": "pointsFastBreak", "points_paint": "pointsPaint",
    "opp_points_off_turnovers": "oppPointsOffTurnovers",
    "opp_points_second_chance": "oppPointsSecondChance",
    "opp_points_fast_break": "oppPointsFastBreak", "opp_points_paint": "oppPointsPaint",
    "blocks_against": "blocksAgainst", "fouls_drawn": "foulsDrawn",
}
SCORING = {
    "pct_fga_2pt": "percentageFieldGoalsAttempted2pt",
    "pct_fga_3pt": "percentageFieldGoalsAttempted3pt", "pct_pts_2pt": "percentagePoints2pt",
    "pct_pts_midrange_2pt": "percentagePointsMidrange2pt", "pct_pts_3pt": "percentagePoints3pt",
    "pct_pts_fast_break": "percentagePointsFastBreak", "pct_pts_ft": "percentagePointsFreeThrow",
    "pct_pts_off_tov": "percentagePointsOffTurnovers", "pct_pts_paint": "percentagePointsPaint",
    "pct_assisted_2pt": "percentageAssisted2pt", "pct_unassisted_2pt": "percentageUnassisted2pt",
    "pct_assisted_3pt": "percentageAssisted3pt", "pct_unassisted_3pt": "percentageUnassisted3pt",
    "pct_assisted_fgm": "percentageAssistedFGM", "pct_unassisted_fgm": "percentageUnassistedFGM",
}
USAGE = {
    "pct_fgm_team": "percentageFieldGoalsMade", "pct_fga_team": "percentageFieldGoalsAttempted",
    "pct_fg3m_team": "percentageThreePointersMade", "pct_fg3a_team": "percentageThreePointersAttempted",
    "pct_ftm_team": "percentageFreeThrowsMade", "pct_fta_team": "percentageFreeThrowsAttempted",
    "pct_reb_offensive": "percentageReboundsOffensive",
    "pct_reb_defensive": "percentageReboundsDefensive", "pct_reb_total": "percentageReboundsTotal",
    "pct_assists": "percentageAssists", "pct_turnovers": "percentageTurnovers",
    "pct_steals": "percentageSteals", "pct_blocks": "percentageBlocks",
    "pct_blocks_allowed": "percentageBlocksAllowed", "pct_personal_fouls": "percentagePersonalFouls",
    "pct_personal_fouls_drawn": "percentagePersonalFoulsDrawn", "pct_points": "percentagePoints",
}
FOUR = {
    "ft_attempt_rate": "freeThrowAttemptRate", "team_tov_pct": "teamTurnoverPercentage",
    "opp_efg_pct": "oppEffectiveFieldGoalPercentage", "opp_ft_attempt_rate": "oppFreeThrowAttemptRate",
    "opp_team_tov_pct": "oppTeamTurnoverPercentage", "opp_oreb_pct": "oppOffensiveReboundPercentage",
}
TRACK = {
    "speed": "speed", "distance": "distance", "rebound_chances_offensive": "reboundChancesOffensive",
    "rebound_chances_defensive": "reboundChancesDefensive", "rebound_chances_total": "reboundChancesTotal",
    "touches": "touches", "secondary_assists": "secondaryAssists", "ft_assists": "freeThrowAssists",
    "passes": "passes", "contested_fgm": "contestedFieldGoalsMade",
    "contested_fga": "contestedFieldGoalsAttempted", "contested_fg_pct": "contestedFieldGoalPercentage",
    "uncontested_fgm": "uncontestedFieldGoalsMade", "uncontested_fga": "uncontestedFieldGoalsAttempted",
    "uncontested_fg_pct": "uncontestedFieldGoalsPercentage", "defended_at_rim_fgm": "defendedAtRimFieldGoalsMade",
    "defended_at_rim_fga": "defendedAtRimFieldGoalsAttempted",
    "defended_at_rim_fg_pct": "defendedAtRimFieldGoalPercentage", "field_goal_pct": "fieldGoalPercentage",
}
HUSTLE = {
    "contested_shots": "contestedShots", "contested_shots_2pt": "contestedShots2pt",
    "contested_shots_3pt": "contestedShots3pt", "deflections": "deflections",
    "charges_drawn": "chargesDrawn", "screen_assists": "screenAssists",
    "screen_assist_points": "screenAssistPoints",
    "loose_balls_recovered_offensive": "looseBallsRecoveredOffensive",
    "loose_balls_recovered_defensive": "looseBallsRecoveredDefensive",
    "loose_balls_recovered_total": "looseBallsRecoveredTotal",
    "offensive_box_outs": "offensiveBoxOuts", "defensive_box_outs": "defensiveBoxOuts",
    "box_out_player_team_rebounds": "boxOutPlayerTeamRebounds",
    "box_out_player_rebounds": "boxOutPlayerRebounds", "box_outs": "boxOuts",
}
DEF = {
    "matchup_minutes": "matchupMinutes", "partial_possessions": "partialPossessions",
    "switches_on": "switchesOn", "player_points": "playerPoints",
    "defensive_rebounds": "defensiveRebounds", "matchup_assists": "matchupAssists",
    "matchup_turnovers": "matchupTurnovers", "matchup_fgm": "matchupFieldGoalsMade",
    "matchup_fga": "matchupFieldGoalsAttempted", "matchup_fg_pct": "matchupFieldGoalPercentage",
    "matchup_fg3m": "matchupThreePointersMade", "matchup_fg3a": "matchupThreePointersAttempted",
    "matchup_fg3_pct": "matchupThreePointerPercentage",
}
ENDPOINT_MAPS = {
    "BoxScoreTraditionalV3": TRAD, "BoxScoreAdvancedV3": ADV, "BoxScoreMiscV3": MISC,
    "BoxScoreScoringV3": SCORING, "BoxScoreUsageV3": USAGE, "BoxScoreFourFactorsV3": FOUR,
    "BoxScorePlayerTrackV3": TRACK, "BoxScoreHustleV2": HUSTLE, "BoxScoreDefensiveV2": DEF,
}
STAT_COLUMNS = ["player_id", "game_id", "team_id", "opponent_team_id", "minutes", "home_away",
                "was_starter", "dnp_reason", "injury_status", "days_rest"]
for _m in ENDPOINT_MAPS.values():
    STAT_COLUMNS.extend(_m)


def _num(v):
    """NBA sends numbers as numbers already; empty string / None become NULL."""
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def parse_minutes(v):
    """'28:23' -> 28.383; '' (DNP) -> None."""
    if not v or ":" not in str(v):
        return None
    mm, ss = str(v).split(":")[:2]
    return int(mm) + int(ss) / 60


def _body(payload: dict) -> dict:
    return next(v for k, v in payload.items() if k != "meta")


# BoxScoreDefensiveV2 has served season-scale totals instead of one game's
# (e.g. 3,856 matchup FGA for one player; the historical max is 42). One bad
# player means the whole game's block is bad, so a game's defensive columns are
# blanked together rather than loaded as truth. Limits sit above the
# historical per-game maxima across 171k rows.
DEF_LIMITS = {"matchup_fga": 60, "matchup_fgm": 30, "matchup_fg3a": 25, "matchup_fg3m": 15,
              "partial_possessions": 200, "player_points": 60, "matchup_turnovers": 15,
              "matchup_assists": 20}


def _defense_implausible(row: dict) -> bool:
    if any(row.get(c) is not None and row[c] > lim for c, lim in DEF_LIMITS.items()):
        return True
    # defensive_rebounds duplicates dreb, so a mismatch shows the block is off too.
    return row.get("defensive_rebounds") is not None and row["defensive_rebounds"] != row.get("dreb")


def blank_implausible_defense(game_rows: list[dict]) -> int:
    """Blanks the defensive block for every row of a game if any row looks wrong.

    Returns the number of rows blanked.
    """
    if not any(_defense_implausible(r) for r in game_rows):
        return 0
    for r in game_rows:
        for c in DEF:
            r[c] = None
    return len(game_rows)


def recompute_days_rest(conn, since: date, commit: bool, attempts: int = 4) -> int:
    """Set days_rest for rows on or after `since` the way the historical rows have it.

    days_rest is days between the player's previous box-score row (DNPs included,
    across seasons) and this one, minus one: back-to-back = 0, first row ever = NULL.
    It depends on every earlier row, so it is recomputed after inserts rather than
    at build time (a game loaded late shifts the rest of the next one). Only rows
    whose value changes are written. Returns that count.

    The scan-then-update transaction is long enough that CockroachDB sometimes
    aborts it with a serialization retry when other sessions touch the table;
    it is recomputed from scratch, so retrying is safe.
    """
    for attempt in range(attempts):
        try:
            return _recompute_days_rest_once(conn, since, commit)
        except psycopg2.errors.SerializationFailure:
            conn.rollback()
            if attempt == attempts - 1:
                raise
            print(f"days_rest update hit a serialization retry; retrying ({attempt + 1}/{attempts - 1})")
            time.sleep(2 ** attempt)


def _recompute_days_rest_once(conn, since: date, commit: bool) -> int:
    with conn.cursor() as cur:
        cur.execute(
            "WITH r AS (SELECT p.player_id, p.game_id, p.days_rest, g.game_date, "
            "  (g.game_date - lag(g.game_date) OVER (PARTITION BY p.player_id "
            "   ORDER BY g.game_date, p.game_id)) - 1 AS rest "
            "  FROM player_game_stats p JOIN games g USING (game_id)) "
            "SELECT player_id, game_id, rest FROM r "
            "WHERE game_date >= %s AND days_rest IS DISTINCT FROM rest", (since,))
        changes = cur.fetchall()
        if commit:
            for pid, gid, rest in changes:
                cur.execute("UPDATE player_game_stats SET days_rest=%s "
                            "WHERE player_id=%s AND game_id=%s", (rest, pid, gid))
    if commit:
        conn.commit()
    if changes:
        print(f"{'set' if commit else 'would set'} days_rest on {len(changes)} rows since {since}")
    return len(changes)


# players.position is CHECK-constrained to the five-position set; ESPN only has
# coarse labels for some players, so G/F are approximated (G -> PG, F -> SF).
POSITION_MAP = {"PG": "PG", "SG": "SG", "SF": "SF", "PF": "PF", "C": "C", "G": "PG", "F": "SF"}
ESPN = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba"


def _norm(name: str) -> str:
    """Accent-, case-, punctuation- and suffix-insensitive key for matching names across feeds."""
    s = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower()
    s = re.sub(r"[^a-z ]", "", s.replace("-", " "))
    return " ".join(w for w in s.split() if w not in ("jr", "sr", "ii", "iii", "iv"))


def _get(url: str) -> dict:
    for attempt in range(3):
        try:
            r = requests.get(url, timeout=30)
            r.raise_for_status()
            return r.json()
        except Exception:  # noqa: BLE001
            if attempt == 2:
                raise
            time.sleep(3 * (attempt + 1))


def espn_bios() -> dict[str, dict]:
    """Every rostered player's bio from ESPN's public team rosters, keyed by normalized name.

    stats.nba.com is unreachable from the cloud, so new players' birthdates
    (players.date_of_birth is NOT NULL) come from ESPN instead.
    """
    bios: dict[str, dict] = {}
    teams = _get(f"{ESPN}/teams")["sports"][0]["leagues"][0]["teams"]
    for t in teams:
        for a in _get(f"{ESPN}/teams/{t['team']['id']}/roster").get("athletes", []):
            dob = (a.get("dateOfBirth") or "")[:10]
            if not dob:
                continue
            inches = a.get("height")
            bios[_norm(a["fullName"])] = {
                "first_name": a.get("firstName") or "",
                "last_name": a.get("lastName") or "",
                "full_name": a["fullName"],
                "position": POSITION_MAP.get(a.get("position", {}).get("abbreviation"), "NA"),
                "height": f"{int(inches) // 12}ft{int(inches) % 12}in" if inches else None,
                "weight": int(a["weight"]) if a.get("weight") else None,
                "date_of_birth": dob,
                "country": {"United States": "USA"}.get(
                    a.get("birthPlace", {}).get("country"), a.get("birthPlace", {}).get("country")),
                "years_exp": a.get("experience", {}).get("years"),
                "draft_year": None,
                "is_active": True,
            }
    return bios


def build_rows(game: dict, eps: dict[str, dict]) -> list[dict]:
    """One player_game_stats dict per player in the game's traditional box score.

    days_rest is left NULL; recompute_days_rest fills it once the rows are stored.
    """
    trad = eps["BoxScoreTraditionalV3"]
    sides = {"homeTeam": ("home", "awayTeam"), "awayTeam": ("away", "homeTeam")}
    # Index every endpoint's players by (team_id, person_id) -> statistics.
    indexed: dict[str, dict] = {}
    for name, payload in eps.items():
        if name not in ENDPOINT_MAPS:
            continue
        body = _body(payload)
        idx = {}
        for side in ("homeTeam", "awayTeam"):
            for p in body.get(side, {}).get("players", []):
                idx[str(p["personId"])] = p.get("statistics", {})
        indexed[name] = idx

    rows = []
    tbody = _body(trad)
    for side, (home_away, opp_side) in sides.items():
        team_id = str(tbody[side]["teamId"])
        opp_id = str(tbody[opp_side]["teamId"])
        for p in tbody[side].get("players", []):
            pid = str(p["personId"])
            row = {
                "player_id": pid, "game_id": game["gameId"], "team_id": team_id,
                "opponent_team_id": opp_id, "home_away": home_away,
                "minutes": parse_minutes(p.get("statistics", {}).get("minutes")),
                "was_starter": bool(p.get("position")),
                "dnp_reason": p.get("comment") or None, "injury_status": None,
                "days_rest": None,
            }
            for name, colmap in ENDPOINT_MAPS.items():
                stats = indexed.get(name, {}).get(pid, {})
                for col, field in colmap.items():
                    row[col] = _num(stats.get(field))
            rows.append(row)
    return rows


UNKNOWN_DOB = "1900-01-01"  # players.date_of_birth is NOT NULL; this marks "no source has it yet"


def espn_search_bio(name: str) -> dict | None:
    """Fallback for players on no current roster (just signed/waived): ESPN's player search.

    Usually has no birthdate for these players, so the date falls back to
    UNKNOWN_DOB and is replaced once a roster lists a real one (see heal_unknown_dobs).
    """
    try:
        items = _get("https://site.web.api.espn.com/apis/common/v3/search"
                     f"?query={requests.utils.quote(name)}&limit=5&type=player")["items"]
        hit = next(i for i in items if i.get("league") == "nba" and _norm(i["displayName"]) == _norm(name))
        a = _get(f"https://site.web.api.espn.com/apis/common/v3/sports/basketball/nba/athletes/{hit['id']}")["athlete"]
    except Exception:  # noqa: BLE001 - no usable hit; caller skips the player
        return None
    inches = a.get("height")
    return {
        "first_name": a.get("firstName") or name.split()[0],
        "last_name": a.get("lastName") or name.split()[-1],
        "full_name": a.get("fullName") or name,
        "position": POSITION_MAP.get((a.get("position") or {}).get("abbreviation"), "NA"),
        "height": f"{int(inches) // 12}ft{int(inches) % 12}in" if inches else None,
        "weight": int(a["weight"]) if a.get("weight") else None,
        "date_of_birth": (a.get("dateOfBirth") or "")[:10] or UNKNOWN_DOB,
        "country": None, "years_exp": None, "draft_year": None, "is_active": True,
    }


def heal_unknown_dobs(conn, bios: dict[str, dict]) -> int:
    """Replace UNKNOWN_DOB placeholders once an ESPN roster lists a real birthdate."""
    healed = 0
    with conn.cursor() as cur:
        cur.execute("SELECT player_id, full_name FROM players WHERE date_of_birth = %s", (UNKNOWN_DOB,))
        for pid, name in cur.fetchall():
            bio = bios.get(_norm(name))
            if bio and bio["date_of_birth"] != UNKNOWN_DOB:
                cur.execute("UPDATE players SET date_of_birth=%s WHERE player_id=%s",
                            (bio["date_of_birth"], pid))
                healed += 1
    conn.commit()
    if healed:
        print(f"filled in real birthdates for {healed} previously unknown players")
    return healed


def ensure_players(conn, missing: dict[str, tuple[str, str]], known_players: set[str]) -> None:
    """Create players rows (FK parents) from ESPN, and upgrade placeholder birthdates."""
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM players WHERE date_of_birth = %s", (UNKNOWN_DOB,))
        has_unknown = cur.fetchone()[0] > 0
    bios = espn_bios() if (missing or has_unknown) else {}
    heal_unknown_dobs(conn, bios)
    for pid in sorted(missing):
        name, team_id = missing[pid]
        bio = bios.get(_norm(name)) or espn_search_bio(name)
        if not bio:
            # No source knows this player yet (e.g. two-way signee ESPN doesn't list). Keep his
            # box-score rows rather than lose them; heal_unknown_dobs fills the rest in later.
            name = name.replace(",", "")
            first, _, last = name.partition(" ")
            print(f"  no ESPN bio for {name} ({pid}); creating with placeholder birthdate")
            bio = {"first_name": first, "last_name": last, "full_name": name, "position": "NA",
                   "height": None, "weight": None, "date_of_birth": UNKNOWN_DOB, "country": None,
                   "years_exp": None, "draft_year": None, "is_active": True}
        info = {"player_id": pid, "team_id": team_id, **bio}
        cols = list(info)
        with conn.cursor() as cur:
            cur.execute(f"INSERT INTO players ({','.join(cols)}) VALUES ({','.join(['%s']*len(cols))}) "
                        f"ON CONFLICT (player_id) DO NOTHING", [info[c] for c in cols])
        conn.commit()
        known_players.add(pid)


def _unknown_players(eps_trad: dict, known: set[str]) -> dict[str, tuple[str, str]]:
    body = _body(eps_trad)
    return {str(pl["personId"]): (f"{pl['firstName']} {pl['familyName']}".strip(), str(body[side]["teamId"]))
            for side in ("homeTeam", "awayTeam") for pl in body[side]["players"]
            if str(pl["personId"]) not in known}


# defensive_matchups column <- BoxScoreMatchupsV3 statistics field. The payload nests
# offensive players under the defender guarding them; matchup_minutes comes from the
# "m:ss" string (the sort field is in seconds).
MATCHUP_FIELDS = {
    "partial_possessions": "partialPossessions",
    "percentage_defender_total_time": "percentageDefenderTotalTime",
    "percentage_offensive_total_time": "percentageOffensiveTotalTime",
    "percentage_total_time_both_on": "percentageTotalTimeBothOn",
    "switches_on": "switchesOn", "player_points": "playerPoints", "team_points": "teamPoints",
    "matchup_assists": "matchupAssists", "matchup_potential_assists": "matchupPotentialAssists",
    "matchup_turnovers": "matchupTurnovers", "matchup_blocks": "matchupBlocks",
    "matchup_field_goals_made": "matchupFieldGoalsMade",
    "matchup_field_goals_attempted": "matchupFieldGoalsAttempted",
    "matchup_field_goal_percentage": "matchupFieldGoalsPercentage",
    "matchup_three_pointers_made": "matchupThreePointersMade",
    "matchup_three_pointers_attempted": "matchupThreePointersAttempted",
    "matchup_three_point_percentage": "matchupThreePointersPercentage",
    "help_blocks": "helpBlocks", "help_field_goals_made": "helpFieldGoalsMade",
    "help_field_goals_attempted": "helpFieldGoalsAttempted",
    "help_field_goal_percentage": "helpFieldGoalsPercentage",
    "matchup_free_throws_made": "matchupFreeThrowsMade",
    "matchup_free_throws_attempted": "matchupFreeThrowsAttempted",
    "shooting_fouls": "shootingFouls",
}
MATCHUP_COLUMNS = ["off_player_id", "def_player_id", "def_team_id", "game_id", "matchup_minutes",
                   *MATCHUP_FIELDS, "is_primary_defender"]
# One game's matchup block with a value past these is the season-scale kind of bad
# payload (see DEF_LIMITS); limits sit above the historical per-game maxima.
MATCHUP_LIMITS = {"matchup_minutes": 48, "matchup_field_goals_attempted": 60,
                  "partial_possessions": 200, "player_points": 80}
# A defender is only "primary" for an offensive player he guarded at least this many
# minutes; among those, the most partial possessions wins. This rule reproduces the
# flag on 99.94% of 472k historical rows (the rest are possession ties).
PRIMARY_MIN_MINUTES = 1.0


def build_matchup_rows(payload: dict) -> list[dict]:
    """One defensive_matchups dict per (defender, offensive player) pair in a game."""
    body = _body(payload)
    rows = []
    for side in ("homeTeam", "awayTeam"):
        team_id = str(body[side]["teamId"])
        for defender in body[side].get("players", []):
            for matchup in defender.get("matchups", []):
                stats = matchup.get("statistics", {})
                row = {"off_player_id": str(matchup["personId"]),
                       "def_player_id": str(defender["personId"]), "def_team_id": team_id,
                       "game_id": body["gameId"], "matchup_minutes": parse_minutes(stats.get("matchupMinutes"))}
                for column, field in MATCHUP_FIELDS.items():
                    row[column] = _num(stats.get(field))
                row["is_primary_defender"] = False
                rows.append(row)
    best: dict[str, dict] = {}
    for row in rows:
        if (row["matchup_minutes"] or 0) < PRIMARY_MIN_MINUTES:
            continue
        top = best.get(row["off_player_id"])
        if top is None or (row["partial_possessions"] or 0) > (top["partial_possessions"] or 0):
            best[row["off_player_id"]] = row
    for row in best.values():
        row["is_primary_defender"] = True
    return rows


def load_matchups(conn, game_ids: list[str], known_players: set[str], commit: bool) -> int:
    """Insert defensive_matchups for games that have a stored BoxScoreMatchupsV3 payload.

    A game is loaded once, as a whole: games that already have matchup rows are skipped
    (the NBA publishes this table late, so later runs pick up games it was missing for),
    and pairs naming a player not in players are dropped. Returns rows inserted (or that
    would be).
    """
    if not game_ids:
        return 0
    with conn.cursor() as cur:
        cur.execute("SELECT DISTINCT game_id FROM defensive_matchups WHERE game_id = ANY(%s)", (game_ids,))
        loaded = {r[0] for r in cur.fetchall()}
        cur.execute("SELECT game_id, payload FROM raw_nba_boxscores "
                    "WHERE endpoint='BoxScoreMatchupsV3' AND game_id = ANY(%s) ORDER BY game_id",
                    ([g for g in game_ids if g not in loaded],))
        payloads = cur.fetchall()
    total = games = 0
    for gid, payload in payloads:
        rows = build_matchup_rows(payload)
        if any(r[c] is not None and r[c] > lim for r in rows for c, lim in MATCHUP_LIMITS.items()):
            print(f"  {gid}: matchup values past plausible limits; not loaded")
            continue
        kept = [r for r in rows if r["off_player_id"] in known_players and r["def_player_id"] in known_players]
        if not kept:
            continue
        if len(kept) < len(rows):
            print(f"  {gid}: dropped {len(rows) - len(kept)} matchup rows naming unknown players")
        total += len(kept)
        games += 1
        if commit:
            with conn.cursor() as cur:
                psycopg2.extras.execute_values(
                    cur, f"INSERT INTO defensive_matchups ({','.join(MATCHUP_COLUMNS)}) VALUES %s",
                    [[r[c] for c in MATCHUP_COLUMNS] for r in kept], page_size=500)
            conn.commit()
    if total:
        print(f"{'loaded' if commit else 'would load'} {total} defensive_matchups rows for {games} games")
    return total


BACKFILL_COLUMNS = [c for m in ENDPOINT_MAPS.values() for c in m]


def backfill(conn, game_ids: list[str], sched: dict, commit: bool,
             known_players: set[str] = frozenset()) -> int:
    """Fill NULL stat columns of already-bridged games from payloads stored since.

    The NBA publishes tracking/defensive/matchup tables hours or days after the
    final buzzer (sometimes never at first), so a game can be bridged without
    them. Only NULLs are filled (COALESCE-style), never overwritten, so this is
    idempotent and safe to run on every bridge.
    """
    filled_cells = touched_games = 0
    for gid in game_ids:
        with conn.cursor() as cur:
            cur.execute("SELECT endpoint, payload FROM raw_nba_boxscores WHERE game_id=%s", (gid,))
            eps = dict(cur.fetchall())
            if "BoxScoreTraditionalV3" not in eps:
                continue
            cur.execute(f"SELECT player_id, {','.join(BACKFILL_COLUMNS)} FROM player_game_stats "
                        "WHERE game_id=%s", (gid,))
            current = {r[0]: dict(zip(BACKFILL_COLUMNS, r[1:])) for r in cur.fetchall()}
        rows = build_rows(sched[gid], eps)
        blank_implausible_defense(rows)
        game_cells = 0
        for row in rows:
            have = current.get(row["player_id"])
            if have is None:
                # A player skipped earlier (no bio source yet) who now has a players row.
                if row["player_id"] in known_players:
                    game_cells += 1
                    if commit:
                        with conn.cursor() as cur:
                            cur.execute(f"INSERT INTO player_game_stats ({','.join(STAT_COLUMNS)}) "
                                        f"VALUES ({','.join(['%s'] * len(STAT_COLUMNS))})",
                                        [row[c] for c in STAT_COLUMNS])
                continue
            fill = {c: row[c] for c in BACKFILL_COLUMNS if have[c] is None and row[c] is not None}
            if not fill:
                continue
            game_cells += len(fill)
            if commit:
                with conn.cursor() as cur:
                    cur.execute(f"UPDATE player_game_stats SET {','.join(f'{c}=%s' for c in fill)} "
                                "WHERE player_id=%s AND game_id=%s",
                                [*fill.values(), row["player_id"], gid])
        if game_cells:
            touched_games += 1
            filled_cells += game_cells
            if commit:
                conn.commit()
    if filled_cells:
        print(f"{'backfilled' if commit else 'would backfill'} {filled_cells} NULL cells "
              f"across {touched_games} already-bridged games")
    return filled_cells


SCHEDULE_LOOKAHEAD_DAYS = 7
FINAL_GAME_STATUS = 3


def _teams_decided(game: dict) -> bool:
    """True once both sides of a scheduled game are known (a TBD side has team id 0)."""
    return all(
        str(game.get(side, {}).get("teamId") or "0") != "0"
        for side in ("homeTeam", "awayTeam")
    )


def upsert_scheduled_games(conn, games: list[dict], season: str, today: date, commit: bool) -> int:
    """Insert not-yet-final games from today onward so the app can see tonight's slate.

    Box scores only exist after tip-off, so bridging them alone leaves ``games``
    without any upcoming fixture and the daily inference job finds no players.
    A game already marked final is left alone; a rescheduled one gets its new date.
    A game whose teams are not decided yet (NBA Cup knockouts, play-in, playoffs
    list them with team id 0) is skipped until they are: team id 0 is not in
    ``teams``, and the failed insert used to stop the bridge before any box score.
    """
    horizon = today + timedelta(days=SCHEDULE_LOOKAHEAD_DAYS)
    upcoming = [
        g for g in games
        if g["gameId"][:3] in GAME_TYPE_LABEL
        and g.get("gameStatus") != FINAL_GAME_STATUS
        and today <= date.fromisoformat(g["gameDateEst"][:10]) <= horizon
        and _teams_decided(g)
    ]
    if commit:
        with conn.cursor() as cur:
            for g in upcoming:
                cur.execute(
                    "INSERT INTO games (game_id, game_date, season, game_type, home_team_id, "
                    "away_team_id, tipoff_time_utc, status) VALUES (%s,%s,%s,%s,%s,%s,%s,'scheduled') "
                    "ON CONFLICT (game_id) DO UPDATE SET game_date = EXCLUDED.game_date, "
                    "tipoff_time_utc = EXCLUDED.tipoff_time_utc WHERE games.status <> 'final'",
                    (g["gameId"], g["gameDateEst"][:10], season, GAME_TYPE_LABEL[g["gameId"][:3]],
                     str(g["homeTeam"]["teamId"]), str(g["awayTeam"]["teamId"]), g["gameDateTimeUTC"]))
        conn.commit()
    print(f"{'COMMIT' if commit else 'DRY RUN'} | {len(upcoming)} upcoming games through {horizon}")
    return len(upcoming)


def run(since: date, commit: bool) -> int:
    with connect() as conn:
        season = current_season(datetime.now(ET).date())
        with conn.cursor() as cur:
            cur.execute("SELECT payload FROM raw_nba_schedule WHERE season = %s", (season,))
            srow = cur.fetchone()
            if not srow:
                print(f"no schedule for {season}; run jobs.nba first")
                return 0
            games = [g for d in srow[0]["leagueSchedule"]["gameDates"] for g in d["games"]]

            cur.execute("SELECT DISTINCT game_id FROM player_game_stats")
            done = {r[0] for r in cur.fetchall()}
            cur.execute("SELECT game_id FROM raw_nba_boxscores "
                        "WHERE endpoint='BoxScoreTraditionalV3'")
            collected = {r[0] for r in cur.fetchall()}
            cur.execute("SELECT player_id FROM players")
            known_players = {r[0] for r in cur.fetchall()}

        upsert_scheduled_games(conn, games, season, datetime.now(ET).date(), commit)
        sched = {g["gameId"]: g for g in games}
        todo = sorted(gid for gid in collected
                      if gid not in done and sched.get(gid, {}).get("gameDateEst", "")[:10] >= since.isoformat())
        in_window = sorted(gid for gid in collected & done
                           if sched.get(gid, {}).get("gameDateEst", "")[:10] >= since.isoformat())
        if commit:  # players skipped earlier (no bio source then) get their rows now
            late = {}
            for gid in in_window:
                with conn.cursor() as cur:
                    cur.execute("SELECT payload FROM raw_nba_boxscores WHERE game_id=%s "
                                "AND endpoint='BoxScoreTraditionalV3'", (gid,))
                    late.update(_unknown_players(cur.fetchone()[0], known_players))
            ensure_players(conn, late, known_players)
        backfill(conn, in_window, sched, commit, known_players)
        load_matchups(conn, in_window, known_players, commit)
        if not todo:
            recompute_days_rest(conn, since, commit)
            print("nothing to bridge (all collected games already in player_game_stats)")
            return 0

        all_rows, new_games, missing_players, blanked = [], [], {}, 0
        for gid in todo:
            with conn.cursor() as cur:
                cur.execute("SELECT endpoint, payload FROM raw_nba_boxscores WHERE game_id=%s", (gid,))
                eps = dict(cur.fetchall())
            if "BoxScoreTraditionalV3" not in eps:
                continue
            g = sched[gid]
            rows = build_rows(g, eps)
            blanked += blank_implausible_defense(rows)
            all_rows.extend(rows)
            new_games.append(g)
            for side in ("homeTeam", "awayTeam"):
                for pl in _body(eps["BoxScoreTraditionalV3"])[side]["players"]:
                    pid = str(pl["personId"])
                    if pid not in known_players:
                        missing_players[pid] = (f"{pl['firstName']} {pl['familyName']}".strip(),
                                                str(_body(eps["BoxScoreTraditionalV3"])[side]["teamId"]))

        print(f"{'COMMIT' if commit else 'DRY RUN'} | season {season} | {len(todo)} games to bridge | "
              f"{len(all_rows)} player rows | {len(missing_players)} new players to fetch | "
              f"{blanked} rows with defensive-matchup block blanked as implausible")
        if all_rows:
            sample = all_rows[0]
            filled = sum(1 for c in STAT_COLUMNS if sample.get(c) is not None)
            print(f"  sample row {sample['player_id']} g{sample['game_id']}: "
                  f"pts={sample['pts']} rebs={sample['rebs']} asts={sample['asts']} min={sample['minutes']} "
                  f"ts_pct={sample['ts_pct']} matchup_fga={sample['matchup_fga']} | {filled}/{len(STAT_COLUMNS)} cols filled")

        if not commit:
            print("  (dry run — pass --commit to write)")
            return 0

        # 1) new players (FK) via ESPN roster bios
        ensure_players(conn, missing_players, known_players)

        # 2) games (FK)
        for g in new_games:
            tbody_scores = {}
            with conn.cursor() as cur:
                cur.execute("SELECT payload FROM raw_nba_boxscores WHERE game_id=%s AND endpoint='BoxScoreTraditionalV3'", (g["gameId"],))
                body = _body(cur.fetchone()[0])
                for side, key in (("homeTeam", "home_score"), ("awayTeam", "away_score")):
                    tbody_scores[key] = _num(body[side].get("statistics", {}).get("points"))
                cur.execute(
                    "INSERT INTO games (game_id, game_date, season, game_type, home_team_id, "
                    "away_team_id, tipoff_time_utc, status, home_score, away_score) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,'final',%s,%s) ON CONFLICT (game_id) DO UPDATE SET status = 'final', "
                    "home_score = EXCLUDED.home_score, away_score = EXCLUDED.away_score",
                    (g["gameId"], g["gameDateEst"][:10], season,
                     GAME_TYPE_LABEL.get(g["gameId"][:3], "regular"),
                     str(g["homeTeam"]["teamId"]), str(g["awayTeam"]["teamId"]),
                     g["gameDateTimeUTC"],
                     int(tbody_scores["home_score"]) if tbody_scores["home_score"] else None,
                     int(tbody_scores["away_score"]) if tbody_scores["away_score"] else None))
            conn.commit()

        # 3) player_game_stats (skip rows whose player couldn't be created)
        inserted = 0
        for row in all_rows:
            if row["player_id"] not in known_players:
                continue
            cols = [c for c in STAT_COLUMNS]
            with conn.cursor() as cur:
                cur.execute(f"INSERT INTO player_game_stats ({','.join(cols)}) "
                            f"VALUES ({','.join(['%s']*len(cols))})", [row[c] for c in cols])
            inserted += 1
        conn.commit()
        print(f"  committed {len(new_games)} games, {inserted} player_game_stats rows")
        recompute_days_rest(conn, since, commit)
        load_matchups(conn, todo, known_players, commit)
        return inserted


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--since", type=date.fromisoformat,
                        default=datetime.now(ET).date() - timedelta(days=30))
    parser.add_argument("--commit", action="store_true")
    run(parser.parse_args().since, parser.parse_args().commit)
    sys.exit(0)
