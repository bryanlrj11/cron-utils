"""upsert_scheduled_games skips games whose teams are not decided yet."""

from datetime import date

from jobs import bridge


class FakeCursor:
    def __init__(self, executed):
        self.executed = executed

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params):
        self.executed.append(params)


class FakeConnection:
    def __init__(self):
        self.executed = []

    def cursor(self):
        return FakeCursor(self.executed)

    def commit(self):
        pass


def _game(game_id, home, away, day="2026-12-08"):
    return {
        "gameId": game_id,
        "gameDateEst": f"{day}T00:00:00Z",
        "gameDateTimeUTC": f"{day}T23:00:00Z",
        "gameStatus": 1,
        "homeTeam": {"teamId": home},
        "awayTeam": {"teamId": away},
    }


def test_skips_games_with_a_team_still_to_be_decided():
    conn = FakeConnection()
    games = [
        _game("0022600400", 1610612747, 1610612738),
        _game("0022601229", 0, 0),
        _game("0022601230", 1610612747, 0),
    ]

    count = bridge.upsert_scheduled_games(conn, games, "2026-27", date(2026, 12, 3), commit=True)

    assert count == 1
    assert [params[0] for params in conn.executed] == ["0022600400"]
