"""
database.py — SQLite layer for the Scorekeeper system.
All queries use raw sqlite3; no ORM required.
"""
import sqlite3
import os
from contextlib import contextmanager

DB_PATH = os.environ.get("SCOREKEEPER_DB", "scorekeeper.db")

# ── Connection helpers ───────────────────────────────────────────

def get_connection():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    return conn

@contextmanager
def db():
    conn = get_connection()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def row_to_dict(row):
    return dict(row) if row else None

def rows_to_list(rows):
    return [dict(r) for r in rows]

# ── Schema ───────────────────────────────────────────────────────

SCHEMA = """
CREATE TABLE IF NOT EXISTS tournaments (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    name                    TEXT    NOT NULL,
    date                    TEXT    DEFAULT (date('now')),
    status                  TEXT    DEFAULT 'setup',
    min_matches_per_team    INTEGER DEFAULT 5,
    points_win              INTEGER DEFAULT 2,
    points_tie              INTEGER DEFAULT 1,
    points_loss             INTEGER DEFAULT 0,
    goal_points             INTEGER DEFAULT 2,
    foul_penalty            INTEGER DEFAULT 1,
    major_foul_penalty      INTEGER DEFAULT 3,
    match_duration_seconds  INTEGER DEFAULT 180,
    num_alliances           INTEGER DEFAULT 4
);

CREATE TABLE IF NOT EXISTS teams (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    tournament_id   INTEGER NOT NULL REFERENCES tournaments(id),
    number          INTEGER NOT NULL,
    name            TEXT    NOT NULL,
    organization    TEXT    DEFAULT '',
    status          TEXT    DEFAULT 'active'
);

CREATE TABLE IF NOT EXISTS matches (
    id                   INTEGER PRIMARY KEY AUTOINCREMENT,
    tournament_id        INTEGER NOT NULL REFERENCES tournaments(id),
    phase                TEXT    DEFAULT 'qualification',
    match_number         INTEGER NOT NULL,
    bracket              TEXT    DEFAULT 'upper',
    round_num            INTEGER DEFAULT 1,
    status               TEXT    DEFAULT 'scheduled',
    red1_team_id         INTEGER,
    red2_team_id         INTEGER,
    blue1_team_id        INTEGER,
    blue2_team_id        INTEGER,
    substitute_team_ids  TEXT    DEFAULT '[]',
    started_at           TEXT,
    ended_at             TEXT,
    duration_seconds     INTEGER DEFAULT 180
);

CREATE TABLE IF NOT EXISTS match_scores (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    match_id                INTEGER NOT NULL REFERENCES matches(id),
    alliance                TEXT    NOT NULL CHECK(alliance IN ('red','blue')),
    goals                   INTEGER DEFAULT 0,
    minor_fouls_received    INTEGER DEFAULT 0,
    major_fouls_received    INTEGER DEFAULT 0,
    auto_bonus              INTEGER DEFAULT 0,
    total_score             INTEGER DEFAULT 0,
    confirmed               INTEGER DEFAULT 0,
    UNIQUE(match_id, alliance)
);

CREATE TABLE IF NOT EXISTS score_events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    match_id        INTEGER NOT NULL REFERENCES matches(id),
    event_type      TEXT    NOT NULL,
    match_time_ms   INTEGER DEFAULT 0,
    created_at      TEXT    DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE IF NOT EXISTS playoff_alliances (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    tournament_id       INTEGER NOT NULL REFERENCES tournaments(id),
    seed                INTEGER NOT NULL,
    captain_team_id     INTEGER NOT NULL REFERENCES teams(id),
    partner_team_id     INTEGER REFERENCES teams(id),
    name                TEXT    DEFAULT ''
);

CREATE TABLE IF NOT EXISTS rankings (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    team_id             INTEGER NOT NULL REFERENCES teams(id),
    tournament_id       INTEGER NOT NULL REFERENCES tournaments(id),
    rank                INTEGER DEFAULT 0,
    ranking_points      INTEGER DEFAULT 0,
    matches_played      INTEGER DEFAULT 0,
    wins                INTEGER DEFAULT 0,
    losses              INTEGER DEFAULT 0,
    ties                INTEGER DEFAULT 0,
    total_points_scored INTEGER DEFAULT 0,
    high_score          INTEGER DEFAULT 0,
    updated_at          TEXT    DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    UNIQUE(team_id, tournament_id)
);

CREATE TABLE IF NOT EXISTS schedule_meta (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    tournament_id   INTEGER NOT NULL REFERENCES tournaments(id),
    generated_at    TEXT    DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    seed            INTEGER NOT NULL,
    total_matches   INTEGER,
    min_per_team    INTEGER
);
"""

def init_db():
    with db() as conn:
        conn.executescript(SCHEMA)
        # Migrations for older schemas
        try:
            conn.execute("ALTER TABLE matches ADD COLUMN substitute_team_ids TEXT DEFAULT '[]'")
        except Exception:
            pass
        try:
            conn.execute("ALTER TABLE tournaments ADD COLUMN num_alliances INTEGER DEFAULT 4")
        except Exception:
            pass
        try:
            conn.execute("ALTER TABLE matches ADD COLUMN bracket TEXT DEFAULT 'upper'")
        except Exception:
            pass
        try:
            conn.execute("ALTER TABLE matches ADD COLUMN round_num INTEGER DEFAULT 1")
        except Exception:
            pass
    print(f"[DB] Initialized: {DB_PATH}")

# ── Tournament ───────────────────────────────────────────────────

def get_tournament(tid: int, conn=None):
    def _q(c): return row_to_dict(c.execute("SELECT * FROM tournaments WHERE id=?", (tid,)).fetchone())
    return _q(conn) if conn else _run(_q)

def list_tournaments(conn=None):
    def _q(c): return rows_to_list(c.execute("SELECT * FROM tournaments ORDER BY id DESC").fetchall())
    return _q(conn) if conn else _run(_q)

def create_tournament(data: dict, conn=None):
    def _q(c):
        cur = c.execute(
            """INSERT INTO tournaments (name, date, min_matches_per_team, points_win, points_tie,
               points_loss, goal_points, foul_penalty, major_foul_penalty, match_duration_seconds,
               num_alliances)
               VALUES (:name,:date,:min_matches_per_team,:points_win,:points_tie,
               :points_loss,:goal_points,:foul_penalty,:major_foul_penalty,:match_duration_seconds,
               :num_alliances)""",
            data)
        return cur.lastrowid
    return _q(conn) if conn else _run(_q)

def update_tournament(tid: int, fields: dict, conn=None):
    allowed = {"name","date","status","min_matches_per_team","points_win","points_tie",
               "points_loss","goal_points","foul_penalty","major_foul_penalty","match_duration_seconds",
               "num_alliances"}
    updates = {k: v for k, v in fields.items() if k in allowed}
    if not updates:
        return
    set_clause = ", ".join(f"{k}=?" for k in updates)
    def _q(c): c.execute(f"UPDATE tournaments SET {set_clause} WHERE id=?", (*updates.values(), tid))
    if conn: _q(conn)
    else: _run(_q)

# ── Teams ────────────────────────────────────────────────────────

def get_teams(tid: int, conn=None):
    def _q(c): return rows_to_list(c.execute(
        "SELECT * FROM teams WHERE tournament_id=? AND status='active' ORDER BY number", (tid,)).fetchall())
    return _q(conn) if conn else _run(_q)

def get_team(team_id: int, conn=None):
    def _q(c): return row_to_dict(c.execute("SELECT * FROM teams WHERE id=?", (team_id,)).fetchone())
    return _q(conn) if conn else _run(_q)

def create_team(tid: int, number: int, name: str, organization: str = "", conn=None):
    def _q(c):
        cur = c.execute(
            "INSERT INTO teams (tournament_id, number, name, organization) VALUES (?,?,?,?)",
            (tid, number, name, organization))
        return cur.lastrowid
    return _q(conn) if conn else _run(_q)

def update_team(team_id: int, fields: dict, conn=None):
    allowed = {"number", "name", "organization", "status"}
    updates = {k: v for k, v in fields.items() if k in allowed}
    if not updates:
        return
    set_clause = ", ".join(f"{k}=?" for k in updates)
    def _q(c): c.execute(f"UPDATE teams SET {set_clause} WHERE id=?", (*updates.values(), team_id))
    if conn: _q(conn)
    else: _run(_q)

def delete_team(team_id: int, conn=None):
    def _q(c): c.execute("UPDATE teams SET status='withdrawn' WHERE id=?", (team_id,))
    if conn: _q(conn)
    else: _run(_q)

# ── Matches ──────────────────────────────────────────────────────

def get_match(match_id: int, conn=None):
    def _q(c): return row_to_dict(c.execute("SELECT * FROM matches WHERE id=?", (match_id,)).fetchone())
    return _q(conn) if conn else _run(_q)

_PHASE_ORDER = """CASE phase
    WHEN 'qualification' THEN 1
    WHEN 'playoff'       THEN 2
    WHEN 'playoff_qf'   THEN 3
    WHEN 'playoff_sf'   THEN 4
    WHEN 'final'        THEN 5
    ELSE 6 END"""

def get_matches(tid: int, phase: str = None, conn=None):
    def _q(c):
        if phase:
            rows = c.execute(
                f"SELECT * FROM matches WHERE tournament_id=? AND phase=? ORDER BY {_PHASE_ORDER}, round_num, match_number",
                (tid, phase)).fetchall()
        else:
            rows = c.execute(
                f"SELECT * FROM matches WHERE tournament_id=? ORDER BY {_PHASE_ORDER}, round_num, match_number",
                (tid,)).fetchall()
        return rows_to_list(rows)
    return _q(conn) if conn else _run(_q)

def get_active_match(tid: int, conn=None):
    def _q(c): return row_to_dict(c.execute(
        "SELECT * FROM matches WHERE tournament_id=? AND status IN ('in_progress','interrupted') LIMIT 1", (tid,)).fetchone())
    return _q(conn) if conn else _run(_q)

def get_interrupted_matches(tid: int, conn=None):
    def _q(c): return rows_to_list(c.execute(
        "SELECT * FROM matches WHERE tournament_id=? AND status='interrupted' ORDER BY match_number", (tid,)).fetchall())
    return _q(conn) if conn else _run(_q)

def get_next_scheduled_match(tid: int, conn=None):
    """Return next scheduled match that has teams assigned (excludes TBD playoff slots)."""
    def _q(c): return row_to_dict(c.execute(
        f"""SELECT * FROM matches
            WHERE tournament_id=? AND status='scheduled'
              AND red1_team_id IS NOT NULL AND red1_team_id != 0
              AND blue1_team_id IS NOT NULL AND blue1_team_id != 0
            ORDER BY {_PHASE_ORDER}, round_num, match_number LIMIT 1""", (tid,)).fetchone())
    return _q(conn) if conn else _run(_q)

def update_match_teams(match_id: int, r1: int, r2: int, b1: int, b2: int, conn=None):
    """Fill in team slots for a TBD playoff match."""
    def _q(c): c.execute(
        "UPDATE matches SET red1_team_id=?, red2_team_id=?, blue1_team_id=?, blue2_team_id=? WHERE id=?",
        (r1, r2, b1, b2, match_id))
    if conn: _q(conn)
    else: _run(_q)

def insert_match(tid: int, phase: str, number: int, r1: int, r2: int, b1: int, b2: int,
                 duration: int, substitute_ids: list = None,
                 bracket: str = 'upper', round_num: int = 1, conn=None):
    import json
    subs_json = json.dumps(list(substitute_ids)) if substitute_ids else '[]'
    def _q(c):
        cur = c.execute(
            """INSERT INTO matches (tournament_id, phase, match_number, bracket, round_num,
               red1_team_id, red2_team_id, blue1_team_id, blue2_team_id,
               duration_seconds, substitute_team_ids)
               VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
            (tid, phase, number, bracket, round_num, r1, r2, b1, b2, duration, subs_json))
        return cur.lastrowid
    return _q(conn) if conn else _run(_q)

def update_match_status(match_id: int, status: str, extra: dict = None, conn=None):
    fields = {"status": status}
    if extra:
        fields.update(extra)
    set_clause = ", ".join(f"{k}=?" for k in fields)
    def _q(c): c.execute(f"UPDATE matches SET {set_clause} WHERE id=?", (*fields.values(), match_id))
    if conn: _q(conn)
    else: _run(_q)

def delete_schedule(tid: int, conn=None):
    """Delete all scheduled (not yet started) matches for a tournament."""
    def _q(c):
        c.execute("DELETE FROM matches WHERE tournament_id=? AND status='scheduled'", (tid,))
        c.execute("DELETE FROM schedule_meta WHERE tournament_id=?", (tid,))
    if conn: _q(conn)
    else: _run(_q)

# ── Match scores ─────────────────────────────────────────────────

def ensure_match_scores(match_id: int, conn):
    conn.execute("INSERT OR IGNORE INTO match_scores (match_id, alliance) VALUES (?, 'red')", (match_id,))
    conn.execute("INSERT OR IGNORE INTO match_scores (match_id, alliance) VALUES (?, 'blue')", (match_id,))

def get_match_scores(match_id: int, conn=None):
    def _q(c):
        rows = c.execute("SELECT * FROM match_scores WHERE match_id=?", (match_id,)).fetchall()
        result = {"red": None, "blue": None}
        for r in rows:
            result[r["alliance"]] = dict(r)
        return result
    return _q(conn) if conn else _run(_q)

def _recalc_score(match_id: int, alliance: str, conn, config: dict):
    row = conn.execute("SELECT * FROM match_scores WHERE match_id=? AND alliance=?",
                       (match_id, alliance)).fetchone()
    if not row:
        return 0
    total = (row["goals"] * config["goal_points"]
             + row["minor_fouls_received"] * config["foul_penalty"]
             + row["major_fouls_received"] * config["major_foul_penalty"]
             + row["auto_bonus"])
    conn.execute("UPDATE match_scores SET total_score=? WHERE match_id=? AND alliance=?",
                 (total, match_id, alliance))
    return total

# ── Score events ─────────────────────────────────────────────────

_EVENT_MAP = {
    "goal_red":         ("red",  "goals",                +1),
    "goal_blue":        ("blue", "goals",                +1),
    # Fault committed by X → points go to the OPPONENT
    "foul_red":         ("blue", "minor_fouls_received", +1),  # red commits → blue benefits
    "foul_blue":        ("red",  "minor_fouls_received", +1),  # blue commits → red benefits
    "major_foul_red":   ("blue", "major_fouls_received", +1),  # red commits → blue benefits
    "major_foul_blue":  ("red",  "major_fouls_received", +1),  # blue commits → red benefits
}

def apply_event(match_id: int, event_type: str, match_time_ms: int, conn, config: dict) -> dict:
    if event_type not in _EVENT_MAP:
        raise ValueError(f"Unknown event: {event_type}")
    alliance, field, delta = _EVENT_MAP[event_type]
    conn.execute(
        f"UPDATE match_scores SET {field} = MAX(0, {field} + ?) WHERE match_id=? AND alliance=?",
        (delta, match_id, alliance))
    conn.execute(
        "INSERT INTO score_events (match_id, event_type, match_time_ms) VALUES (?,?,?)",
        (match_id, event_type, match_time_ms))
    _recalc_score(match_id, alliance, conn, config)
    return get_match_scores(match_id, conn)

def undo_last_event(match_id: int, match_time_ms: int, conn, config: dict) -> bool:
    last = conn.execute(
        "SELECT * FROM score_events WHERE match_id=? AND event_type!='undo' ORDER BY id DESC LIMIT 1",
        (match_id,)).fetchone()
    if not last:
        return False
    inv_map = {k: (a, f, -d) for k, (a, f, d) in _EVENT_MAP.items()}
    if last["event_type"] not in inv_map:
        return False
    alliance, field, delta = inv_map[last["event_type"]]
    conn.execute(
        f"UPDATE match_scores SET {field} = MAX(0, {field} + ?) WHERE match_id=? AND alliance=?",
        (delta, match_id, alliance))
    conn.execute(
        "INSERT INTO score_events (match_id, event_type, match_time_ms) VALUES (?,'undo',?)",
        (match_id, match_time_ms))
    conn.execute("DELETE FROM score_events WHERE id=?", (last["id"],))
    _recalc_score(match_id, alliance, conn, config)
    return True

def get_score_events(match_id: int, conn=None):
    def _q(c): return rows_to_list(c.execute(
        "SELECT * FROM score_events WHERE match_id=? ORDER BY id", (match_id,)).fetchall())
    return _q(conn) if conn else _run(_q)

# ── Rankings ─────────────────────────────────────────────────────

def recalculate_rankings(tid: int, conn=None):
    def _q(c):
        t = get_tournament(tid, conn=c)
        teams = get_teams(tid, conn=c)
        stats = {t_["id"]: {"team_id": t_["id"], "tournament_id": tid,
                             "ranking_points": 0, "matches_played": 0,
                             "wins": 0, "losses": 0, "ties": 0,
                             "total_points_scored": 0, "high_score": 0}
                 for t_ in teams}

        matches = c.execute(
            "SELECT * FROM matches WHERE tournament_id=? AND phase='qualification' AND status='completed'",
            (tid,)).fetchall()

        import json
        for m in matches:
            sc = get_match_scores(m["id"], conn=c)
            rs = sc["red"]["total_score"] if sc["red"] else 0
            bs = sc["blue"]["total_score"] if sc["blue"] else 0
            subs = set(json.loads(m["substitute_team_ids"] or "[]"))

            def update(team_id, my_score, opp_score):
                if team_id not in stats:
                    return
                if team_id in subs:
                    return  # Substitute — match doesn't count for this team
                s = stats[team_id]
                s["matches_played"] += 1
                s["total_points_scored"] += my_score
                s["high_score"] = max(s["high_score"], my_score)
                if my_score > opp_score:
                    s["wins"] += 1; s["ranking_points"] += t["points_win"]
                elif my_score < opp_score:
                    s["losses"] += 1; s["ranking_points"] += t["points_loss"]
                else:
                    s["ties"] += 1; s["ranking_points"] += t["points_tie"]

            for tid_ in [m["red1_team_id"], m["red2_team_id"]]:
                update(tid_, rs, bs)
            for tid_ in [m["blue1_team_id"], m["blue2_team_id"]]:
                update(tid_, bs, rs)

        sorted_stats = sorted(stats.values(),
            key=lambda x: (-x["ranking_points"], -x["total_points_scored"], -x["high_score"]))

        for i, s in enumerate(sorted_stats):
            s["rank"] = i + 1
            c.execute("""
                INSERT INTO rankings
                    (team_id, tournament_id, rank, ranking_points, matches_played,
                     wins, losses, ties, total_points_scored, high_score, updated_at)
                VALUES (:team_id,:tournament_id,:rank,:ranking_points,:matches_played,
                        :wins,:losses,:ties,:total_points_scored,:high_score,datetime('now'))
                ON CONFLICT(team_id, tournament_id) DO UPDATE SET
                    rank=excluded.rank, ranking_points=excluded.ranking_points,
                    matches_played=excluded.matches_played, wins=excluded.wins,
                    losses=excluded.losses, ties=excluded.ties,
                    total_points_scored=excluded.total_points_scored,
                    high_score=excluded.high_score, updated_at=excluded.updated_at
            """, s)
        return sorted_stats

    return _q(conn) if conn else _run(_q)

def get_rankings(tid: int, conn=None):
    def _q(c):
        return rows_to_list(c.execute("""
            SELECT r.*, t.number AS team_number, t.name AS team_name, t.organization
            FROM rankings r JOIN teams t ON r.team_id = t.id
            WHERE r.tournament_id=? ORDER BY r.rank
        """, (tid,)).fetchall())
    return _q(conn) if conn else _run(_q)

# ── Playoffs ─────────────────────────────────────────────────────

def get_alliances(tid: int, conn=None):
    def _q(c):
        return rows_to_list(c.execute("""
            SELECT pa.*, tc.number AS captain_number, tc.name AS captain_name,
                   tp.number AS partner_number, tp.name AS partner_name
            FROM playoff_alliances pa
            JOIN teams tc ON pa.captain_team_id = tc.id
            LEFT JOIN teams tp ON pa.partner_team_id = tp.id
            WHERE pa.tournament_id=? ORDER BY pa.seed
        """, (tid,)).fetchall())
    return _q(conn) if conn else _run(_q)

def upsert_alliance(tid: int, seed: int, captain_id: int, partner_id: int, name: str, conn=None):
    def _q(c):
        c.execute("""
            INSERT INTO playoff_alliances (tournament_id, seed, captain_team_id, partner_team_id, name)
            VALUES (?,?,?,?,?)
            ON CONFLICT DO NOTHING
        """, (tid, seed, captain_id, partner_id, name))
    if conn: _q(conn)
    else: _run(_q)

# ── Internal helper ──────────────────────────────────────────────

def _run(fn):
    """Run a DB query function within a managed connection."""
    with db() as conn:
        return fn(conn)
