"""
main.py — FastAPI application entry point.

Run with:
    uvicorn main:app --host 0.0.0.0 --port 8000 --reload

Then open:
    http://localhost:8000/          → Admin panel
    http://localhost:8000/field     → Field display (TV/projector)
    http://localhost:8000/score     → Scorekeeper tablet
    http://localhost:8000/rankings  → Public rankings
"""

import asyncio
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import database as db
from scheduler import generate_schedule, schedule_stats
from ws_manager import manager

# ── App lifecycle ────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    db.init_db()
    _recover_interrupted_matches()
    task = asyncio.create_task(_timer_loop())
    yield
    task.cancel()


def _recover_interrupted_matches():
    """
    On startup, find any matches left in 'in_progress' state from a previous
    session and mark them 'interrupted'. The timer state is in-memory and cannot
    be recovered; an admin must decide to resume or replay each match.
    """
    from datetime import datetime, timezone
    tournaments = db.list_tournaments()
    recovered = []
    for t in tournaments:
        m = db.get_active_match(t["id"])
        if m:
            db.update_match_status(m["id"], "interrupted")
            recovered.append((t["name"], m["match_number"]))
    if recovered:
        print("[RECOVERY] The following matches were interrupted and need admin action:")
        for tname, mnum in recovered:
            print(f"  · {tname} — Match #{mnum}")

app = FastAPI(title="Scorekeeper", lifespan=lifespan)

# Serve static HTML pages
STATIC = Path(__file__).parent / "static"
app.mount("/static", StaticFiles(directory=str(STATIC)), name="static")

# ── Timer state (in-memory) ──────────────────────────────────────
# { tournament_id: {"match_id": int, "started_at": float (monotonic), "duration": int} }
_active_timers: dict[int, dict] = {}


async def _timer_loop():
    """Broadcasts timer:tick every second for all active matches."""
    while True:
        await asyncio.sleep(1)
        for tid, info in list(_active_timers.items()):
            elapsed_ms = int((time.monotonic() - info["started_at"]) * 1000)
            remaining_ms = max(0, info["duration"] * 1000 - elapsed_ms)
            await manager.broadcast({
                "event": "timer:tick",
                "tournament_id": tid,
                "match_id": info["match_id"],
                "elapsed_ms": elapsed_ms,
                "remaining_ms": remaining_ms,
            })
            # Auto-end when time runs out
            if remaining_ms == 0:
                _end_match(info["match_id"], tid)

# ── Double-elimination bracket configuration ─────────────────────

# Pre-generated match templates per alliance count.
# Tuple: (phase, match_number, bracket, round_num, red_alliance_idx, blue_alliance_idx)
# Index None = TBD slot (filled by routing after each match result).
_DE_TEMPLATES: dict[int, list] = {
    2: [
        # 2 alliances: A1 (red, upper advantage) vs A2 (blue) in a best-of-2 finals series
        ('final', 1, 'finals', 1, 0, 1),
    ],
    4: [
        # Upper bracket Round 1
        ('playoff', 1, 'upper', 1, 0, 3),       # A1 (red) vs A4 (blue)
        ('playoff', 2, 'upper', 1, 1, 2),       # A2 (red) vs A3 (blue)
        # Lower bracket Round 1 — losers of M1 & M2
        ('playoff', 3, 'lower', 1, None, None),  # Loser(M1) red vs Loser(M2) blue
        # Upper bracket Round 2 (upper final)
        ('playoff', 4, 'upper', 2, None, None),  # Winner(M1) red vs Winner(M2) blue
        # Lower bracket Round 2 (lower final)
        ('playoff', 5, 'lower', 2, None, None),  # Loser(M4) red vs Winner(M3) blue
        # Grand finals — F1 pre-generated; F2 created dynamically if needed
        ('final',   1, 'finals', 1, None, None), # Winner(M4) red vs Winner(M5) blue
    ],
}

# Routing tables: playoff match_number → winner/loser destinations.
# Destination: (phase, match_number, 'red'|'blue') or None (team eliminated).
_DE_ROUTING: dict[int, dict] = {
    2: {},  # No pre-bracket; routing happens entirely through finals logic
    4: {
        1: {'winner': ('playoff', 4, 'red'),  'loser': ('playoff', 3, 'red')},
        2: {'winner': ('playoff', 4, 'blue'), 'loser': ('playoff', 3, 'blue')},
        3: {'winner': ('playoff', 5, 'blue'), 'loser': None},   # 4th place → out
        4: {'winner': ('final',   1, 'red'),  'loser': ('playoff', 5, 'red')},
        5: {'winner': ('final',   1, 'blue'), 'loser': None},   # 3rd place → out
    },
}

# In-memory finals series state per tournament.
# Reset each time generate_playoffs is called.
# { tid: {'upper_wins': int, 'lower_wins': int, 'next_num': int} }
_finals_series: dict[int, dict] = {}


def _recover_finals_state(tid: int, exclude_match_id: int | None = None) -> None:
    """
    Re-derive finals series state from completed final matches already in DB.

    exclude_match_id: pass the current match's ID so it is not double-counted
    (the caller will add the current match's result immediately after this call).
    """
    finals = db.get_matches(tid, "final")
    upper_wins = lower_wins = 0
    next_num = 2
    for f in finals:
        next_num = max(next_num, f["match_number"] + 1)
        if f["status"] == "completed" and f["id"] != exclude_match_id:
            sc = db.get_match_scores(f["id"])
            rs = sc["red"]["total_score"]  if sc.get("red")  else 0
            bs = sc["blue"]["total_score"] if sc.get("blue") else 0
            if rs > bs:
                upper_wins += 1
            elif bs > rs:
                lower_wins += 1
    _finals_series[tid] = {"upper_wins": upper_wins, "lower_wins": lower_wins, "next_num": next_num}


def _handle_finals_result(m: dict, tid: int, red_won: bool) -> list[dict]:
    """
    Called after a 'final' phase match completes.
    - Red alliance = upper bracket team (0 losses entering finals).
    - Blue alliance = lower bracket team (1 loss entering finals).
    Returns list of new match rows created (e.g. F2), or [] if series is over.
    """
    if tid not in _finals_series:
        _recover_finals_state(tid, exclude_match_id=m["id"])

    series = _finals_series[tid]
    if red_won:
        series["upper_wins"] += 1
    else:
        series["lower_wins"] += 1

    upper_w = series["upper_wins"]
    lower_w = series["lower_wins"]

    # Series ends when upper wins ≥1 OR lower wins ≥2
    if upper_w >= 1 or lower_w >= 2:
        return []  # Champion decided — no more matches

    # Lower won F1 → both now have 1 loss → create F2
    tournament = db.get_tournament(tid)
    duration = tournament["match_duration_seconds"]
    next_num = series["next_num"]
    series["next_num"] += 1

    new_mid = db.insert_match(
        tid, "final", next_num,
        m["red1_team_id"], m["red2_team_id"],
        m["blue1_team_id"], m["blue2_team_id"],
        duration, bracket="finals", round_num=next_num,
    )
    return [db.get_match(new_mid)]


def _advance_playoff_bracket(match_id: int, tid: int) -> list[dict]:
    """
    After a 'playoff' or 'final' match completes, route teams to their next match.
    Returns list of new/updated match rows for broadcast.
    Tied matches must be replayed — caller ensures scores are not tied.
    """
    m = db.get_match(match_id)
    if not m or m["phase"] not in ("playoff", "playoff_qf", "playoff_sf", "final"):
        return []

    scores = db.get_match_scores(match_id)
    rs = scores["red"]["total_score"]  if scores.get("red")  else 0
    bs = scores["blue"]["total_score"] if scores.get("blue") else 0

    if rs == bs:
        return []  # Tied — caller blocked commit; nothing to advance

    red_won = rs > bs
    if red_won:
        w1, w2 = m["red1_team_id"],  m["red2_team_id"]
        l1, l2 = m["blue1_team_id"], m["blue2_team_id"]
    else:
        w1, w2 = m["blue1_team_id"], m["blue2_team_id"]
        l1, l2 = m["red1_team_id"],  m["red2_team_id"]

    # Finals handled separately (series logic)
    if m["phase"] == "final":
        return _handle_finals_result(m, tid, red_won)

    # Determine bracket size from alliances
    alliances = db.get_alliances(tid)
    n = len(alliances)
    bracket_size = 4 if n >= 4 else 2
    routing = _DE_ROUTING.get(bracket_size, {})

    if m["match_number"] not in routing:
        return []

    routes = routing[m["match_number"]]
    all_matches = db.get_matches(tid)
    match_lookup = {(mm["phase"], mm["match_number"]): mm for mm in all_matches}
    updated: list[dict] = []

    def fill_slot(dest, t1, t2):
        if not dest:
            return
        phase, num, slot = dest
        target = match_lookup.get((phase, num))
        if not target:
            return
        if slot == "red":
            db.update_match_teams(target["id"], t1, t2,
                                  target["blue1_team_id"] or 0, target["blue2_team_id"] or 0)
        else:
            db.update_match_teams(target["id"],
                                  target["red1_team_id"] or 0, target["red2_team_id"] or 0, t1, t2)
        updated.append(db.get_match(target["id"]))

    fill_slot(routes.get("winner"), w1, w2)
    fill_slot(routes.get("loser"),  l1, l2)
    return updated


def _end_match(match_id: int, tid: int):
    """Commit match end, recalculate rankings, advance playoff bracket if needed."""
    _active_timers.pop(tid, None)
    ended = datetime.now(timezone.utc).isoformat()
    db.update_match_status(match_id, "completed", {"ended_at": ended})
    db.recalculate_rankings(tid)
    asyncio.create_task(manager.broadcast({
        "event": "match:state",
        "tournament_id": tid,
        "match_id": match_id,
        "status": "completed",
    }))
    asyncio.create_task(manager.broadcast({
        "event": "rankings:update",
        "tournament_id": tid,
        "rankings": db.get_rankings(tid),
    }))
    # Advance bracket if this was a playoff / final match
    updated = _advance_playoff_bracket(match_id, tid)
    if updated:
        asyncio.create_task(manager.broadcast({
            "event": "bracket:update",
            "tournament_id": tid,
            "bracket": _enrich_bracket(tid),
        }))

# ── HTML views ───────────────────────────────────────────────────

@app.get("/")
def root(): return FileResponse(STATIC / "admin.html")

@app.get("/field")
def field(): return FileResponse(STATIC / "field.html")

@app.get("/score")
def score(): return FileResponse(STATIC / "score.html")

@app.get("/rankings")
def rankings_page(): return FileResponse(STATIC / "rankings.html")

# ── WebSocket ────────────────────────────────────────────────────

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    try:
        while True:
            data = await ws.receive_json()
            # ── Relay events: scorekeeper → all clients ──────────────
            # match:preview  — scorekeeper loaded a match; field shows teams immediately
            # match:show_results — scorekeeper triggers result overlay on field display
            if data.get("event") in ("match:preview", "match:show_results", "alliance:announced"):
                await manager.broadcast(data)
                continue

            # Clients can push score events directly via WS for lower latency
            if data.get("event") == "score:event":
                tid = data["tournament_id"]
                mid = data["match_id"]
                evt = data["event_type"]
                elapsed = data.get("match_time_ms", 0)
                try:
                    tournament = db.get_tournament(tid)
                    config = {k: tournament[k] for k in
                              ("goal_points","foul_penalty","major_foul_penalty")}
                    with db.db() as conn:
                        scores = db.apply_event(mid, evt, elapsed, conn, config)
                    await manager.broadcast({
                        "event": "score:update",
                        "tournament_id": tid,
                        "match_id": mid,
                        "event_type": evt,
                        "scores": scores,
                    })
                except Exception as e:
                    await manager.send(ws, {"event": "error", "message": str(e)})
    except WebSocketDisconnect:
        manager.disconnect(ws)

# ── Pydantic models ──────────────────────────────────────────────

class TournamentCreate(BaseModel):
    name: str
    date: str = ""
    min_matches_per_team: int = 5
    points_win: int = 2
    points_tie: int = 1
    points_loss: int = 0
    goal_points: int = 2
    foul_penalty: int = 1
    major_foul_penalty: int = 3
    match_duration_seconds: int = 180
    num_alliances: int = 4

class TournamentUpdate(BaseModel):
    name: str | None = None
    status: str | None = None
    min_matches_per_team: int | None = None
    match_duration_seconds: int | None = None
    goal_points: int | None = None
    foul_penalty: int | None = None
    major_foul_penalty: int | None = None
    num_alliances: int | None = None

class TeamCreate(BaseModel):
    number: int
    name: str
    organization: str = ""

class TeamUpdate(BaseModel):
    number: int | None = None
    name: str | None = None
    organization: str | None = None
    status: str | None = None

class ScheduleGenerate(BaseModel):
    seed: int | None = None

class ScoreEvent(BaseModel):
    event_type: str
    match_time_ms: int = 0

class AllianceCreate(BaseModel):
    seed: int
    captain_team_id: int
    partner_team_id: int
    name: str = ""

# ── Tournaments ──────────────────────────────────────────────────

@app.get("/api/tournaments")
def list_tournaments():
    return db.list_tournaments()

@app.post("/api/tournaments", status_code=201)
def create_tournament(body: TournamentCreate):
    data = body.model_dump()
    if not data.get("date"):
        data["date"] = datetime.now().strftime("%Y-%m-%d")
    tid = db.create_tournament(data)
    return db.get_tournament(tid)

@app.get("/api/tournaments/{tid}")
def get_tournament(tid: int):
    t = db.get_tournament(tid)
    if not t:
        raise HTTPException(404, "Tournament not found")
    return t

@app.patch("/api/tournaments/{tid}")
def update_tournament(tid: int, body: TournamentUpdate):
    db.update_tournament(tid, {k: v for k, v in body.model_dump().items() if v is not None})
    return db.get_tournament(tid)

# ── Teams ────────────────────────────────────────────────────────

@app.get("/api/tournaments/{tid}/teams")
def list_teams(tid: int):
    return db.get_teams(tid)

@app.post("/api/tournaments/{tid}/teams", status_code=201)
def create_team(tid: int, body: TeamCreate):
    team_id = db.create_team(tid, body.number, body.name, body.organization)
    # Bootstrap a rankings row so it appears from the start
    with db.db() as conn:
        conn.execute("""
            INSERT OR IGNORE INTO rankings (team_id, tournament_id) VALUES (?,?)
        """, (team_id, tid))
    return db.get_team(team_id)

@app.patch("/api/tournaments/{tid}/teams/{team_id}")
def update_team(tid: int, team_id: int, body: TeamUpdate):
    db.update_team(team_id, {k: v for k, v in body.model_dump().items() if v is not None})
    return db.get_team(team_id)

@app.delete("/api/tournaments/{tid}/teams/{team_id}", status_code=204)
def delete_team(tid: int, team_id: int):
    db.delete_team(team_id)

# ── Schedule ─────────────────────────────────────────────────────

@app.get("/api/tournaments/{tid}/schedule")
def get_schedule(tid: int):
    # Schedule view only shows qualification matches
    matches = db.get_matches(tid, phase="qualification")
    teams   = {t["id"]: t for t in db.get_teams(tid)}

    def enrich(m):
        for key in ("red1_team_id","red2_team_id","blue1_team_id","blue2_team_id"):
            team = teams.get(m[key])
            m[key.replace("_id", "_info")] = {"number": team["number"], "name": team["name"]} if team else None
        return m

    return [enrich(m) for m in matches]

@app.post("/api/tournaments/{tid}/schedule/generate")
async def generate_qual_schedule(tid: int, body: ScheduleGenerate):
    tournament = db.get_tournament(tid)
    if not tournament:
        raise HTTPException(404, "Tournament not found")

    teams = db.get_teams(tid)
    if len(teams) < 4:
        raise HTTPException(400, "Need at least 4 active teams")

    team_ids = [t["id"] for t in teams]
    match_tuples, substitutes, used_seed = generate_schedule(
        team_ids,
        min_matches=tournament["min_matches_per_team"],
        seed=body.seed,
    )

    stats = schedule_stats(match_tuples, team_ids)

    with db.db() as conn:
        # Remove only un-started matches
        conn.execute(
            "DELETE FROM matches WHERE tournament_id=? AND status='scheduled'", (tid,))
        conn.execute(
            "DELETE FROM schedule_meta WHERE tournament_id=?", (tid,))

        for i, ((r1, r2, b1, b2), subs) in enumerate(zip(match_tuples, substitutes), start=1):
            db.insert_match(tid, "qualification", i, r1, r2, b1, b2,
                            tournament["match_duration_seconds"],
                            substitute_ids=list(subs), conn=conn)

        conn.execute(
            """INSERT INTO schedule_meta (tournament_id, seed, total_matches, min_per_team)
               VALUES (?,?,?,?)""",
            (tid, used_seed, len(match_tuples), tournament["min_matches_per_team"]))

    await manager.broadcast({"event": "schedule:generated", "tournament_id": tid})
    return {"total_matches": stats["total_matches"], "seed": used_seed, "stats": stats}

@app.delete("/api/tournaments/{tid}/schedule", status_code=204)
def delete_schedule(tid: int):
    db.delete_schedule(tid)

# ── Matches ──────────────────────────────────────────────────────

@app.get("/api/tournaments/{tid}/matches")
def list_matches(tid: int, phase: str | None = None):
    return db.get_matches(tid, phase)

@app.get("/api/tournaments/{tid}/matches/active")
def get_active(tid: int):
    return db.get_active_match(tid)

@app.get("/api/tournaments/{tid}/matches/next")
def get_next(tid: int):
    return db.get_next_scheduled_match(tid)

@app.get("/api/tournaments/{tid}/matches/{mid}")
def get_match(tid: int, mid: int):
    m = db.get_match(mid)
    if not m or m["tournament_id"] != tid:
        raise HTTPException(404)
    scores = db.get_match_scores(mid)
    return {**m, "scores": scores}

@app.post("/api/tournaments/{tid}/matches/{mid}/start")
async def start_match(tid: int, mid: int):
    m = db.get_match(mid)
    if not m or m["status"] != "scheduled":
        raise HTTPException(400, "Match is not in 'scheduled' state")
    if db.get_active_match(tid):
        raise HTTPException(400, "Another match is already in progress")

    started = datetime.now(timezone.utc).isoformat()
    db.update_match_status(mid, "in_progress", {"started_at": started})

    with db.db() as conn:
        db.ensure_match_scores(mid, conn)

    _active_timers[tid] = {
        "match_id": mid,
        "started_at": time.monotonic(),
        "duration": m["duration_seconds"],
    }

    await manager.broadcast({
        "event": "match:state",
        "tournament_id": tid,
        "match_id": mid,
        "status": "in_progress",
        "match": db.get_match(mid),
    })
    return {"status": "in_progress", "match_id": mid}

@app.post("/api/tournaments/{tid}/matches/{mid}/abort")
async def abort_match(tid: int, mid: int):
    m = db.get_match(mid)
    if not m or m["status"] != "in_progress":
        raise HTTPException(400, "Match is not in progress")
    _active_timers.pop(tid, None)
    ended = datetime.now(timezone.utc).isoformat()
    db.update_match_status(mid, "aborted", {"ended_at": ended})
    await manager.broadcast({"event": "match:state", "tournament_id": tid,
                              "match_id": mid, "status": "aborted"})
    return {"status": "aborted"}


@app.post("/api/tournaments/{tid}/matches/{mid}/resume")
async def resume_match(tid: int, mid: int):
    """
    Resume an interrupted match after a server restart.
    Reconstructs the timer from `started_at`, discounting the downtime
    so the remaining time continues from where the match stopped.
    If more time has already elapsed than the match duration, the match
    ends immediately (commit with whatever score was recorded).
    """
    m = db.get_match(mid)
    if not m or m["status"] != "interrupted":
        raise HTTPException(400, "Match is not in 'interrupted' state")

    # Calculate how much time had elapsed before the crash
    from datetime import datetime, timezone
    started = datetime.fromisoformat(m["started_at"].replace("Z", "+00:00"))
    elapsed_before_crash = (datetime.now(timezone.utc) - started).total_seconds()

    # If the match duration already passed, just commit it as-is
    if elapsed_before_crash >= m["duration_seconds"]:
        db.update_match_status(mid, "completed", {"ended_at": datetime.now(timezone.utc).isoformat()})
        with db.db() as conn:
            conn.execute("UPDATE match_scores SET confirmed=1 WHERE match_id=?", (mid,))
        rankings = db.recalculate_rankings(tid)
        await manager.broadcast({"event": "match:state", "tournament_id": tid,
                                  "match_id": mid, "status": "completed",
                                  "note": "auto-completed: duration exceeded during downtime"})
        await manager.broadcast({"event": "rankings:update", "tournament_id": tid,
                                  "rankings": rankings})
        return {"status": "completed", "note": "duration exceeded during downtime"}

    # Resume: pretend the match started `elapsed_before_crash` seconds ago
    db.update_match_status(mid, "in_progress")
    _active_timers[tid] = {
        "match_id": mid,
        "started_at": time.monotonic() - elapsed_before_crash,
        "duration": m["duration_seconds"],
    }
    remaining = m["duration_seconds"] - elapsed_before_crash
    await manager.broadcast({
        "event": "match:state",
        "tournament_id": tid,
        "match_id": mid,
        "status": "in_progress",
        "note": f"resumed — {remaining:.0f}s remaining",
        "match": db.get_match(mid),
    })
    return {"status": "resumed", "elapsed_seconds": elapsed_before_crash,
            "remaining_seconds": remaining}


@app.post("/api/tournaments/{tid}/matches/{mid}/reset")
async def reset_match(tid: int, mid: int):
    """
    Reset an interrupted (or aborted) match back to 'scheduled' so it can
    be replayed from scratch. Clears all score events and score rows for
    this match. Use when the match needs a full replay (as in FIRST events).
    """
    m = db.get_match(mid)
    if not m or m["status"] not in ("interrupted", "aborted"):
        raise HTTPException(400, "Only interrupted or aborted matches can be reset")

    with db.db() as conn:
        conn.execute("DELETE FROM score_events WHERE match_id=?", (mid,))
        conn.execute("DELETE FROM match_scores WHERE match_id=?", (mid,))
        conn.execute(
            "UPDATE matches SET status='scheduled', started_at=NULL, ended_at=NULL WHERE id=?",
            (mid,))

    _active_timers.pop(tid, None)
    await manager.broadcast({"event": "match:state", "tournament_id": tid,
                              "match_id": mid, "status": "scheduled",
                              "note": "match reset — ready for replay"})
    return {"status": "scheduled", "note": "match reset for replay"}

@app.post("/api/tournaments/{tid}/matches/{mid}/commit")
async def commit_match(tid: int, mid: int):
    m = db.get_match(mid)
    if not m:
        raise HTTPException(404)
    if m["status"] not in ("in_progress", "completed"):
        raise HTTPException(400, "Match cannot be committed in its current state")

    # Playoff / finals ties must be replayed — block commit
    if m["phase"] in ("playoff", "playoff_qf", "playoff_sf", "final"):
        scores = db.get_match_scores(mid)
        if scores["red"] and scores["blue"]:
            rs = scores["red"]["total_score"]
            bs = scores["blue"]["total_score"]
            if rs == bs:
                raise HTTPException(409,
                    "Empate en partido de playoffs — debe repetirse. "
                    "Usa el botón 'Repetir' para reiniciar este partido.")

    _active_timers.pop(tid, None)
    ended = datetime.now(timezone.utc).isoformat()
    db.update_match_status(mid, "completed", {"ended_at": ended})

    with db.db() as conn:
        conn.execute("UPDATE match_scores SET confirmed=1 WHERE match_id=?", (mid,))

    rankings = db.recalculate_rankings(tid)
    await manager.broadcast({"event": "match:state", "tournament_id": tid,
                              "match_id": mid, "status": "completed"})
    await manager.broadcast({"event": "rankings:update", "tournament_id": tid,
                              "rankings": rankings})
    # Advance playoff bracket if needed
    updated = _advance_playoff_bracket(mid, tid)
    if updated:
        await manager.broadcast({"event": "bracket:update", "tournament_id": tid,
                                  "bracket": _enrich_bracket(tid)})
    return {"status": "completed", "scores": db.get_match_scores(mid)}

# ── Score events ─────────────────────────────────────────────────

@app.post("/api/tournaments/{tid}/matches/{mid}/event")
async def post_score_event(tid: int, mid: int, body: ScoreEvent):
    m = db.get_match(mid)
    if not m or m["status"] not in ("in_progress", "correction"):
        raise HTTPException(400, "Match is not in progress or correction mode")

    tournament = db.get_tournament(tid)
    config = {k: tournament[k] for k in ("goal_points","foul_penalty","major_foul_penalty")}

    elapsed_ms = body.match_time_ms
    if tid in _active_timers:
        elapsed_ms = int((time.monotonic() - _active_timers[tid]["started_at"]) * 1000)

    with db.db() as conn:
        scores = db.apply_event(mid, body.event_type, elapsed_ms, conn, config)

    await manager.broadcast({
        "event": "score:update",
        "tournament_id": tid,
        "match_id": mid,
        "event_type": body.event_type,
        "scores": scores,
    })

    # In correction mode, recalculate rankings live so scores stay consistent
    if m["status"] == "correction":
        rankings = db.recalculate_rankings(tid)
        await manager.broadcast({"event": "rankings:update", "tournament_id": tid,
                                  "rankings": rankings})
    return scores

@app.post("/api/tournaments/{tid}/matches/{mid}/undo")
async def undo_event(tid: int, mid: int):
    m = db.get_match(mid)
    if not m or m["status"] not in ("in_progress", "correction"):
        raise HTTPException(400, "Match is not in progress or correction mode")

    tournament = db.get_tournament(tid)
    config = {k: tournament[k] for k in ("goal_points","foul_penalty","major_foul_penalty")}
    elapsed_ms = 0
    if tid in _active_timers:
        elapsed_ms = int((time.monotonic() - _active_timers[tid]["started_at"]) * 1000)

    with db.db() as conn:
        ok = db.undo_last_event(mid, elapsed_ms, conn, config)

    if not ok:
        raise HTTPException(400, "Nothing to undo")

    scores = db.get_match_scores(mid)
    await manager.broadcast({
        "event": "score:update",
        "tournament_id": tid,
        "match_id": mid,
        "scores": scores,
    })
    return scores

@app.post("/api/tournaments/{tid}/matches/{mid}/reopen")
async def reopen_match(tid: int, mid: int):
    """Reopen a completed match for score correction."""
    m = db.get_match(mid)
    if not m or m["status"] != "completed":
        raise HTTPException(400, "Only completed matches can be reopened for correction")
    db.update_match_status(mid, "correction")
    await manager.broadcast({"event": "match:state", "tournament_id": tid,
                              "match_id": mid, "status": "correction"})
    return {"status": "correction"}

@app.post("/api/tournaments/{tid}/matches/{mid}/seal")
async def seal_match(tid: int, mid: int):
    """Seal a match in correction mode back to completed and recalculate rankings."""
    m = db.get_match(mid)
    if not m or m["status"] != "correction":
        raise HTTPException(400, "Match is not in correction mode")

    # For playoff/final ties, block sealing too (ref must use Replay instead)
    if m["phase"] in ("playoff", "playoff_qf", "playoff_sf", "final"):
        scores = db.get_match_scores(mid)
        if scores["red"] and scores["blue"]:
            if scores["red"]["total_score"] == scores["blue"]["total_score"]:
                raise HTTPException(409,
                    "Empate en partido de playoffs — debe repetirse. "
                    "Usa el botón 'Repetir' para reiniciar este partido.")

    db.update_match_status(mid, "completed")
    with db.db() as conn:
        conn.execute("UPDATE match_scores SET confirmed=1 WHERE match_id=?", (mid,))
    rankings = db.recalculate_rankings(tid)
    await manager.broadcast({"event": "match:state", "tournament_id": tid,
                              "match_id": mid, "status": "completed"})
    await manager.broadcast({"event": "rankings:update", "tournament_id": tid,
                              "rankings": rankings})

    # Advance bracket for playoff/final matches (correction may have changed the winner)
    if m["phase"] in ("playoff", "playoff_qf", "playoff_sf", "final"):
        updated = _advance_playoff_bracket(mid, tid)
        if updated:
            await manager.broadcast({"event": "bracket:update", "tournament_id": tid,
                                      "bracket": _enrich_bracket(tid)})

    return {"status": "completed", "scores": db.get_match_scores(mid)}

@app.get("/api/tournaments/{tid}/matches/{mid}/events")
def get_events(tid: int, mid: int):
    return db.get_score_events(mid)

# ── Rankings ─────────────────────────────────────────────────────

@app.get("/api/tournaments/{tid}/rankings")
def get_rankings(tid: int):
    return db.get_rankings(tid)

@app.post("/api/tournaments/{tid}/rankings/recalc")
def recalc_rankings(tid: int):
    return db.recalculate_rankings(tid)

# ── Playoffs ─────────────────────────────────────────────────────

@app.get("/api/tournaments/{tid}/alliances")
def get_alliances(tid: int):
    return db.get_alliances(tid)

@app.post("/api/tournaments/{tid}/alliances", status_code=201)
def create_alliance(tid: int, body: AllianceCreate):
    tournament = db.get_tournament(tid)
    if not tournament:
        raise HTTPException(404, "Tournament not found")
    existing = db.get_alliances(tid)
    limit = tournament.get("num_alliances", 4)
    # Allow updating an existing seed (upsert); only block genuinely new entries
    existing_seeds = {a["seed"] for a in existing}
    if body.seed not in existing_seeds and len(existing) >= limit:
        raise HTTPException(400,
            f"El torneo ya tiene el máximo de {limit} alianzas permitidas. "
            "Ajusta 'num_alliances' en la configuración del torneo si necesitas más.")
    db.upsert_alliance(tid, body.seed, body.captain_team_id, body.partner_team_id, body.name)
    return db.get_alliances(tid)

@app.post("/api/tournaments/{tid}/alliances/{aid}/announce")
async def announce_alliance(tid: int, aid: int):
    """Broadcast a single alliance to all connected displays."""
    alliances = db.get_alliances(tid)
    alliance = next((a for a in alliances if a["id"] == aid), None)
    if not alliance:
        raise HTTPException(404, "Alliance not found")
    await manager.broadcast({
        "event": "alliance:announced",
        "tournament_id": tid,
        "alliance": alliance,
        "all_alliances": alliances,
    })
    return {"ok": True}

@app.post("/api/tournaments/{tid}/playoffs/generate")
async def generate_playoffs(tid: int):
    """Generate double-elimination playoff bracket from the formed alliances."""
    alliances = db.get_alliances(tid)
    n = len(alliances)
    if n < 2:
        raise HTTPException(400, "Se necesitan al menos 2 alianzas para los playoffs")

    # Map alliance count to nearest supported bracket size
    bracket_size = 4 if n >= 4 else 2
    templates = _DE_TEMPLATES[bracket_size]
    tournament = db.get_tournament(tid)
    duration = tournament["match_duration_seconds"]
    a = alliances  # sorted by seed

    with db.db() as conn:
        # Remove any existing playoff matches for this tournament
        conn.execute(
            "DELETE FROM matches WHERE tournament_id=? AND phase IN ('playoff','playoff_qf','playoff_sf','final')",
            (tid,))

        for phase, match_num, bracket, round_num, r_idx, b_idx in templates:
            r1 = a[r_idx]["captain_team_id"] if r_idx is not None else 0
            r2 = a[r_idx]["partner_team_id"]  if r_idx is not None else 0
            b1 = a[b_idx]["captain_team_id"] if b_idx is not None else 0
            b2 = a[b_idx]["partner_team_id"]  if b_idx is not None else 0
            db.insert_match(tid, phase, match_num, r1, r2, b1, b2, duration,
                            bracket=bracket, round_num=round_num, conn=conn)

    # Reset / initialize finals series state
    _finals_series[tid] = {"upper_wins": 0, "lower_wins": 0, "next_num": 2}

    db.update_tournament(tid, {"status": "playoffs"})
    await manager.broadcast({"event": "tournament:phase", "tournament_id": tid,
                              "status": "playoffs"})
    return db.get_matches(tid)

def _enrich_bracket(tid: int) -> dict:
    """Return bracket grouped by section (upper / lower / finals) with team names and scores."""
    teams = {t["id"]: t for t in db.get_teams(tid)}
    alliances = db.get_alliances(tid)

    def team_info(tid_val):
        t = teams.get(tid_val)
        return {"number": t["number"], "name": t["name"]} if t else None

    def enrich_match(m):
        out = dict(m)
        for key in ("red1_team_id", "red2_team_id", "blue1_team_id", "blue2_team_id"):
            out[key.replace("_id", "_info")] = team_info(m[key]) if m[key] else None
        out["scores"] = db.get_match_scores(m["id"])
        return out

    result: dict = {"upper": [], "lower": [], "finals": [], "alliances": alliances}
    for phase in ("playoff", "playoff_qf", "playoff_sf", "final"):
        for m in db.get_matches(tid, phase):
            enriched = enrich_match(m)
            section = m.get("bracket", "upper")
            if section in result:
                result[section].append(enriched)
            elif phase == "final":
                result["finals"].append(enriched)
            else:
                result["upper"].append(enriched)
    return result


@app.post("/api/tournaments/{tid}/matches/{mid}/replay")
async def replay_playoff_match(tid: int, mid: int):
    """
    Reset a tied (or otherwise disputed) playoff match for a full replay.
    Clears all scores and returns the match to 'scheduled' state.
    """
    m = db.get_match(mid)
    if not m or m["phase"] not in ("playoff", "playoff_qf", "playoff_sf", "final"):
        raise HTTPException(400, "Solo los partidos de playoffs pueden repetirse")
    if m["status"] not in ("completed", "in_progress", "interrupted", "aborted"):
        raise HTTPException(400, f"El partido no puede repetirse desde el estado '{m['status']}'")

    with db.db() as conn:
        conn.execute("DELETE FROM score_events WHERE match_id=?", (mid,))
        conn.execute("DELETE FROM match_scores WHERE match_id=?", (mid,))
        conn.execute(
            "UPDATE matches SET status='scheduled', started_at=NULL, ended_at=NULL WHERE id=?",
            (mid,))

    _active_timers.pop(tid, None)
    await manager.broadcast({
        "event": "match:state",
        "tournament_id": tid,
        "match_id": mid,
        "status": "scheduled",
        "note": "partido empatado — repetición programada",
    })
    return {"status": "scheduled", "note": "match reset for replay"}

@app.get("/api/tournaments/{tid}/playoffs/bracket")
def get_bracket(tid: int):
    return _enrich_bracket(tid)

@app.post("/api/tournaments/{tid}/playoffs/show")
async def show_bracket_on_field(tid: int):
    """Broadcast the full bracket to all field displays."""
    bracket = _enrich_bracket(tid)
    await manager.broadcast({
        "event": "bracket:show",
        "tournament_id": tid,
        "bracket": bracket,
    })
    return {"ok": True}
