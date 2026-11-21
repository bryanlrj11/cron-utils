"""Snapshot NBA player-prop odds into CockroachDB.

Usage:
    python -m jobs.odds open     # first snapshot for games starting in the next 30h
    python -m jobs.odds close    # last pre-tip snapshot for games starting in the next 3h
    python -m jobs.odds close-watch   # stay up and take each game's closing line just before tip

GitHub drops most scheduled runs, so neither job can count on running at a
particular time. An event is fetched again (overwriting its row) when the
stored snapshot is thin (fewer than MIN_BOOKMAKERS books, as when lines are
not posted yet), or, for close, when it was taken well before tip and the game
is now about to start. Each rule fires at most once per RETRY_AFTER, so a game
costs a bounded number of credits however often the job runs.

``close-watch`` exists because of those dropped runs: a one-shot close job only
captures a game if a run happens to land in the hours before tip. The watcher
needs just one run to start, then stays up and fetches each game once, a few
minutes before tip (twice if that snapshot comes back thin).

A watcher also hands over to its successor: if it uses up its runtime budget
while games are still ahead, it dispatches the workflow again rather than wait
for a scheduled run that GitHub may drop. Only games within CHAIN_HORIZON count, so
an idle watcher exits instead of handing over to a successor with nothing to do.
"""

import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

import requests

from jobs.db import connect, ensure_schema
from jobs.keypool import KeyPool

BASE = "https://api.the-odds-api.com/v4/sports/basketball_nba"
# TAB (Australia) lists player props only as alternate ladders: several "Over X.5"
# thresholds per player, no Under. It covers all six stats, blocks and steals included.
MARKETS = [
    "player_points_alternate", "player_rebounds_alternate", "player_assists_alternate",
    "player_threes_alternate", "player_blocks_alternate", "player_steals_alternate",
]
# Two-sided main lines. TAB does not post them; Pinnacle does, and its closing price is
# the benchmark for closing-line value. Only close runs pay for these (+1 credit each).
STANDARD_MARKETS = [
    "player_points", "player_rebounds", "player_assists",
    "player_threes", "player_blocks", "player_steals",
]
CREDITS_PER_EVENT = len(MARKETS)  # an open snapshot; close adds the standard markets
BETTABLE_BOOKMAKER = "tab"
REFERENCE_BOOKMAKERS = ["pinnacle", "fanduel", "draftkings"]
# Up to 10 bookmakers bill as one region, so the reference books add no credits by themselves.
BOOKMAKERS = ",".join([BETTABLE_BOOKMAKER, *REFERENCE_BOOKMAKERS])
WINDOWS = {"open": timedelta(hours=30), "close": timedelta(hours=3)}
MIN_BOOKMAKERS = 1  # a snapshot with no bookmaker means lines are not posted yet
RETRY_AFTER = timedelta(hours=1)
CLOSE_REFRESH_WITHIN = timedelta(minutes=40)  # re-take an early close snapshot this near tip

FINAL_LEAD = timedelta(minutes=4)  # close-watch takes the closing snapshot this long before tip
FINAL_RETRY_LEAD = timedelta(seconds=75)  # ...and retries a thin one this long before tip
FINAL_ACCEPTABLE = timedelta(minutes=10)  # a snapshot taken this near tip already counts as final
WATCH_POLL = timedelta(seconds=30)
WATCH_RELIST_EVERY = timedelta(minutes=10)  # re-read tip times; delays and postponements happen
WATCH_MAX_RUNTIME = timedelta(hours=5, minutes=40)  # inside the workflow's timeout
# Games this far past the runtime budget keep a watcher up and are handed to a successor.
# A watcher with nothing nearer than this exits, so hand-overs cannot spin while idle.
CHAIN_HORIZON = timedelta(hours=8)

# The app repo's late refresh re-prices every line near tip-off, but its own cron starts
# five to seven hours late. The watcher is up before every tip-off anyway, so it starts
# the refresh when a game is this near (the refresh takes about ten minutes)...
REFRESH_LEAD = timedelta(minutes=75)
REFRESH_MIN_LEAD = timedelta(minutes=20)
# ...at most once per wave of tip-offs: a refresh prices every game not yet started.
REFRESH_SPACING = timedelta(minutes=90)
REFRESH_RETRY_AFTER = timedelta(minutes=5)  # after a failed GitHub call
APP_REPOSITORY = "bryanlrj11/advanced-nba-analytics-project"
REFRESH_WORKFLOW = "late-refresh.yml"


def markets_for(kind: str) -> list[str]:
    """Markets requested for a snapshot kind; only close runs add the two-sided mains."""
    return MARKETS + STANDARD_MARKETS if kind == "close" else MARKETS


def split_payload(payload: dict) -> tuple[dict, dict | None]:
    """Separate TAB's quotes from the reference books' in one event payload.

    The thin-snapshot checks count bookmakers in the stored payload, so TAB must stay
    alone in the original kind: another book posting lines must not hide that TAB has not.

    Returns:
        (payload with only TAB, payload with only the reference books or None if empty).
    """
    books = payload.get("bookmakers") or []
    tab = [b for b in books if b.get("key") == BETTABLE_BOOKMAKER]
    reference = [b for b in books if b.get("key") != BETTABLE_BOOKMAKER]
    return {**payload, "bookmakers": tab}, ({**payload, "bookmakers": reference} if reference else None)


class QuotaExhausted(Exception):
    pass


class BadKey(Exception):
    pass


def _get(path: str, key: str, params: dict) -> tuple[object, int | None]:
    for attempt in range(3):
        r = requests.get(f"{BASE}{path}", params={**params, "apiKey": key}, timeout=30)
        if r.status_code >= 500 and attempt < 2:
            time.sleep(2 ** attempt)
            continue
        break
    if r.status_code == 401:
        raise QuotaExhausted() if "quota" in r.text.lower() else BadKey()
    r.raise_for_status()
    remaining = r.headers.get("x-requests-remaining")
    return r.json(), int(float(remaining)) if remaining else None


def _parse(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def needs_snapshot(kind: str, stored: tuple[datetime, int] | None, commence: datetime,
                   now: datetime) -> bool:
    """Whether an event due in this run's window should be fetched.

    Args:
        kind: "open" or "close".
        stored: (fetched_at, bookmaker count) of the stored snapshot, or None.
        commence: The event's tip-off time.
        now: Current time.
    """
    if stored is None:
        return True
    fetched_at, books = stored
    if now - fetched_at < RETRY_AFTER:
        return False
    if books < MIN_BOOKMAKERS:
        return True
    return (kind == "close" and commence - fetched_at > CLOSE_REFRESH_WITHIN
            and commence - now <= CLOSE_REFRESH_WITHIN)


def _snapshot_event(conn, pool: KeyPool, kind: str, event: dict) -> str:
    """Fetch and store one event's player props.

    Returns:
        "saved", "skipped" (the key was rejected; carry on with other events) or
        "stop" (no usable keys left, or the pool could not supply one).
    """
    markets = markets_for(kind)
    credits = len(markets)
    params = {"bookmakers": BOOKMAKERS, "markets": ",".join(markets), "oddsFormat": "decimal"}
    try:
        h, key = pool.acquire(credits)
        payload, remaining = _get(f"/events/{event['id']}/odds", key, params)
    except QuotaExhausted:
        pool.mark_exhausted(h)
        conn.commit()
        print(f"key {h} exhausted; rotating")
        try:
            h, key = pool.acquire(credits)
            payload, remaining = _get(f"/events/{event['id']}/odds", key, params)
        except (QuotaExhausted, RuntimeError):
            print("no usable keys left; stopping", file=sys.stderr)
            return "stop"
    except BadKey:
        pool.mark_invalid(h)
        conn.commit()
        print(f"key {h} rejected as invalid; skipping it", file=sys.stderr)
        return "skipped"
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        return "stop"

    pool.record_remaining(h, remaining)
    tab_payload, reference_payload = split_payload(payload)
    # A later close snapshot always wins; a later open one only if it is no thinner.
    with conn.cursor() as cur:
        for stored_kind, stored_payload in ((kind, tab_payload), (f"{kind}_ref", reference_payload)):
            if stored_payload is None:
                continue
            cur.execute(
                "INSERT INTO raw_odds_snapshots (event_id, kind, commence_time, key_hash, payload) "
                "VALUES (%s,%s,%s,%s,%s) ON CONFLICT (event_id, kind) DO UPDATE SET "
                "payload=excluded.payload, key_hash=excluded.key_hash, fetched_at=now(), "
                "commence_time=excluded.commence_time "
                "WHERE excluded.kind LIKE 'close%%' OR "
                "COALESCE(jsonb_array_length(excluded.payload->'bookmakers'), 0) >= "
                "COALESCE(jsonb_array_length(raw_odds_snapshots.payload->'bookmakers'), 0)",
                (event["id"], stored_kind, event["commence_time"], h, json.dumps(stored_payload)),
            )
    conn.commit()
    print(f"saved {event['id']} via key {h} ({remaining} credits left)")
    return "saved"


def final_snapshot_due(stored: tuple[datetime, int] | None, commence: datetime,
                       now: datetime) -> bool:
    """Whether close-watch should take the closing snapshot for an event right now.

    Args:
        stored: (fetched_at, bookmaker count) of the stored close snapshot, or None.
        commence: The event's tip-off time.
        now: Current time.
    """
    if not commence - FINAL_LEAD <= now < commence:
        return False
    if stored is None:
        return True
    fetched_at, books = stored
    if fetched_at < commence - FINAL_ACCEPTABLE:
        return True
    # A near-tip snapshot exists; retry once, closer to tip, only if it came back thin.
    return (books < MIN_BOOKMAKERS and now >= commence - FINAL_RETRY_LEAD
            and commence - fetched_at > FINAL_RETRY_LEAD)


def refresh_due(pending: list[dict], now: datetime, last_refresh_at: datetime | None) -> bool:
    """Whether a game is near enough to tip for the app's late refresh to start now.

    Args:
        pending: Events that have not tipped off yet.
        now: Current time.
        last_refresh_at: When the latest late refresh was started, or None.
    """
    if last_refresh_at is not None and now - last_refresh_at < REFRESH_SPACING:
        return False
    return any(REFRESH_MIN_LEAD <= _parse(e["commence_time"]) - now <= REFRESH_LEAD
               for e in pending)


class LateRefreshTrigger:
    """Starts the app repo's late refresh before each wave of tip-offs.

    The latest late-refresh run is read from GitHub before dispatching, so a scheduled
    run, a watcher's successor or a manual dispatch is never doubled up.
    """

    def __init__(self, token: str, get=requests.get, post=requests.post):
        self._headers = {"Authorization": f"Bearer {token}",
                         "Accept": "application/vnd.github+json"}
        self._url = (f"https://api.github.com/repos/{APP_REPOSITORY}"
                     f"/actions/workflows/{REFRESH_WORKFLOW}")
        self._get, self._post = get, post
        self._last_refresh_at: datetime | None = None
        self._next_attempt_at: datetime | None = None

    def __call__(self, pending: list[dict], now: datetime) -> bool:
        """Dispatch the refresh when one is due; returns True when it was dispatched.

        Never raises: a failed GitHub call is retried after REFRESH_RETRY_AFTER, and the
        app's own cron remains the fallback.
        """
        if self._next_attempt_at is not None and now < self._next_attempt_at:
            return False
        if not refresh_due(pending, now, self._last_refresh_at):
            return False
        try:
            response = self._get(f"{self._url}/runs", headers=self._headers,
                                 params={"per_page": 1}, timeout=30)
            response.raise_for_status()
            runs = response.json().get("workflow_runs", [])
            if runs:
                self._last_refresh_at = _parse(runs[0]["created_at"])
            if not refresh_due(pending, now, self._last_refresh_at):
                return False
            self._post(f"{self._url}/dispatches", headers=self._headers,
                       json={"ref": "main"}, timeout=30).raise_for_status()
        except (requests.RequestException, ValueError, KeyError) as exc:
            print(f"late refresh: GitHub call failed ({exc}); retrying later", file=sys.stderr)
            self._next_attempt_at = now + REFRESH_RETRY_AFTER
            return False
        self._last_refresh_at = now
        print("late refresh: dispatched in the app repo")
        return True


def watch_close(list_events, load_stored, snapshot, clock=lambda: datetime.now(timezone.utc),
                sleep=time.sleep, on_budget_used=None, before_tipoffs=None) -> int:
    """Take each upcoming game's closing snapshot just before tip, then return.

    Args:
        list_events: Returns the Odds API event list (costs no credits).
        load_stored: Returns {event_id: (fetched_at, bookmaker count)} of close snapshots.
        snapshot: Fetches and stores one event; returns "saved", "skipped" or "stop".
        clock: Current time; replaceable in tests.
        sleep: Sleeps for a number of seconds; replaceable in tests.
        on_budget_used: Called with the latest event list when the runtime budget runs out
            before the games are done; the caller uses it to start a successor.
        before_tipoffs: Called on every poll with (events not yet started, now); the
            caller uses it to start the app's late refresh.

    Returns:
        The number of snapshots saved.
    """
    deadline = clock() + WATCH_MAX_RUNTIME
    events: list[dict] = []
    listed_at: datetime | None = None
    saved = 0
    while True:
        now = clock()
        if listed_at is None or now - listed_at >= WATCH_RELIST_EVERY:
            events = list_events()
            listed_at = now
        pending = [e for e in events
                   if now < _parse(e["commence_time"]) <= deadline + CHAIN_HORIZON]
        if not pending:
            print("close-watch: no upcoming games left in this run's reach")
            return saved
        if before_tipoffs is not None:
            before_tipoffs(pending, now)
        stored = load_stored()
        for event in pending:
            if final_snapshot_due(stored.get(event["id"]), _parse(event["commence_time"]), now):
                outcome = snapshot(event)
                if outcome == "stop":
                    return saved
                saved += outcome == "saved"
        sleep(WATCH_POLL.total_seconds())
        if clock() >= deadline:
            print("close-watch: runtime budget used; a later run picks up the rest")
            if on_budget_used is not None:
                on_budget_used(events)
            return saved


def dispatch_successor(events: list[dict], now: datetime, post=requests.post) -> bool:
    """Start a new close-watch run when games are still ahead of this one.

    Args:
        events: The latest Odds API event list.
        now: Current time.
        post: HTTP POST function; replaceable in tests.

    Returns:
        True when a successor run was requested. Never raises: a failed hand-over only
        means the next scheduled run starts the watch instead.
    """
    if not any(now < _parse(e["commence_time"]) <= now + CHAIN_HORIZON for e in events):
        return False
    repository, token = os.environ.get("GITHUB_REPOSITORY"), os.environ.get("GITHUB_TOKEN")
    if not repository or not token:
        print("close-watch: no GITHUB_TOKEN; leaving the hand-over to the schedule")
        return False
    try:
        response = post(
            f"https://api.github.com/repos/{repository}/actions/workflows/odds-close.yml/dispatches",
            headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"},
            json={"ref": os.environ.get("GITHUB_REF_NAME", "main")},
            timeout=30,
        )
        response.raise_for_status()
    except requests.RequestException as exc:
        print(f"close-watch: hand-over failed ({exc}); leaving it to the schedule", file=sys.stderr)
        return False
    print("close-watch: dispatched a successor run")
    return True


def run_close_watch() -> int:
    with connect() as conn:
        ensure_schema(conn)
        pool = KeyPool(conn)
        conn.commit()

        def list_events() -> list[dict]:
            _, key = pool.acquire()
            events, _ = _get("/events", key, {})  # events listing costs no credits
            return events

        def load_stored() -> dict:
            with conn.cursor() as cur:
                cur.execute("SELECT event_id, fetched_at, "
                            "COALESCE(jsonb_array_length(payload->'bookmakers'), 0) "
                            "FROM raw_odds_snapshots WHERE kind='close'")
                rows = cur.fetchall()
            conn.commit()
            return {r[0]: (r[1], r[2]) for r in rows}

        refresh_token = os.environ.get("APP_DISPATCH_TOKEN")
        if not refresh_token:
            print("close-watch: no APP_DISPATCH_TOKEN; the late refresh keeps its own cron")
        return watch_close(
            list_events, load_stored, lambda event: _snapshot_event(conn, pool, "close", event),
            on_budget_used=lambda events: dispatch_successor(events, datetime.now(timezone.utc)),
            before_tipoffs=LateRefreshTrigger(refresh_token) if refresh_token else None,
        )


def run(kind: str) -> int:
    now = datetime.now(timezone.utc)
    horizon = now + WINDOWS[kind]
    saved = 0
    with connect() as conn:
        ensure_schema(conn)
        pool = KeyPool(conn)
        conn.commit()

        h, key = pool.acquire()
        events, remaining = _get("/events", key, {})  # events listing costs no credits
        due = [e for e in events if now < _parse(e["commence_time"]) <= horizon]

        with conn.cursor() as cur:
            cur.execute("SELECT event_id, fetched_at, "
                        "COALESCE(jsonb_array_length(payload->'bookmakers'), 0) "
                        "FROM raw_odds_snapshots WHERE kind=%s", (kind,))
            stored = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
        due = [e for e in due
               if needs_snapshot(kind, stored.get(e["id"]), _parse(e["commence_time"]), now)]
        print(f"{kind}: {len(due)} events to snapshot")

        for event in due:
            outcome = _snapshot_event(conn, pool, kind, event)
            if outcome == "stop":
                break
            saved += outcome == "saved"
    return saved


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in (*WINDOWS, "close-watch"):
        sys.exit("usage: python -m jobs.odds [open|close|close-watch]")
    if sys.argv[1] == "close-watch":
        run_close_watch()
    else:
        run(sys.argv[1])
