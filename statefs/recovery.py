"""Decides what to undo and what to re-run. Works on the coordinator's database only."""
from . import graph
from .model import StateFSError

ALIVE = "('live','missing')"


def edges(db):
    return [tuple(r) for r in db.execute("SELECT child, parent FROM dep")]


def alive(db):
    return {r[0] for r in db.execute(f"SELECT id FROM version WHERE status IN {ALIVE}")}


def bad_reads(db):
    """Alive versions that were computed from bytes other than the recorded ones."""
    return {r[0] for r in db.execute(
        f"""SELECT d.child FROM dep d JOIN version p ON p.id = d.parent JOIN version c ON c.id = d.child
            WHERE d.observed_hash != p.hash AND c.status IN {ALIVE}""")}


def mark(db, roots_bad, lost, revoked, missing):
    """SCOPE and MARK, in the caller's transaction. Returns the versions newly undone."""
    db.executemany("UPDATE version SET status='missing' WHERE id=?", [(v,) for v in missing])
    dead = graph.tainted(edges(db), roots_bad, lost, revoked) & alive(db)
    for v in dead:
        step, effect = db.execute(
            "SELECT s.id, s.effect FROM version v JOIN step s ON s.id=v.step WHERE v.id=?", (v,)).fetchone()
        held = effect == "external" or v in revoked
        db.execute("UPDATE version SET status=? WHERE id=?", ("needs_review" if held else "dead", v))
        db.execute("UPDATE step SET status=? WHERE id=? AND status NOT IN ('running','needs_review')",
                   ("needs_review" if held else "replay", step))
    for v in missing:
        db.execute("""UPDATE step SET status='replay' WHERE status='done'
                      AND id=(SELECT step FROM version WHERE id=? AND status='missing')""", (v,))
    return dead


ROLLBACKS = ("selective", "restart", "recompute", "log-replay", "checkpoint")


def widen(db, how, roots_bad, lost, revoked, missing, manifests, supplied=()):
    """Baselines B1-B4: what a coarser system undoes on top of the affected set.

    Returns (versions to undo, versions to rebuild in place). External inputs, including values a person
    supplied, are always kept, as every baseline can ingest them again. Each baseline is given StateFS's own diagnosis, which favours it."""
    if how == "selective":
        return set(), set()
    rows = db.execute(f"""SELECT v.id, v.step, v.kind, v.policy FROM version v JOIN step s ON s.id = v.step
                          WHERE v.status IN {ALIVE} AND s.effect != 'input'""")
    rows = [r for r in rows if r["id"] not in supplied]
    dead = graph.tainted(edges(db), roots_bad, lost, revoked) & alive(db)
    if how == "restart":  # B1
        return {r["id"] for r in rows}, set()
    if how == "recompute":  # B2: keep the conversation, rebuild the rest
        kv = {r["id"] for r in rows if r["policy"] == "recompute"}
        return {r["id"] for r in rows if r["kind"] != "turn"} - kv, kv
    if how == "log-replay":  # B3: saved outputs before the first affected step, re-run from there
        steps = {r["id"]: r["step"] for r in db.execute("SELECT id, step FROM version")}
        cut = min((steps[v] for v in dead | missing), default=None)
        return {r["id"] for r in rows if cut is not None and r["step"] >= cut}, set()
    keep = next((m for m in manifests() if not m & dead), set())  # B4: the newest checkpoint without bad state
    return {r["id"] for r in rows} - keep, set()


def unresolved(db, step):
    """Objects this step once produced that currently have no readable version."""
    return {r[0] for r in db.execute(
        "SELECT object FROM version WHERE step=? GROUP BY object HAVING SUM(status='live')=0", (step,))}


def plan(db):
    """Refresh the status of every open step; return the ids to re-run, in order.

    A step is blocked while an input it used comes from a step that needs review."""
    held, order = set(), []
    for sid, status in db.execute(
            "SELECT id, status FROM step WHERE status IN ('replay','blocked','needs_review') ORDER BY id").fetchall():
        todo = unresolved(db, sid)
        if not todo:
            if db.execute("SELECT 1 FROM version WHERE step=?", (sid,)).fetchone():
                db.execute("UPDATE step SET status='done' WHERE id=?", (sid,))
            continue  # an external step that never committed stays in review
        if status != "needs_review":
            inputs = {tuple(r) for r in db.execute(
                """SELECT DISTINCT p.object, p.step FROM version c JOIN dep d ON d.child=c.id
                   JOIN version p ON p.id=d.parent WHERE c.step=?""", (sid,))}
            status = "blocked" if inputs & held else "replay"
            db.execute("UPDATE step SET status=? WHERE id=?", (status, sid))
        if status == "replay":
            order.append(sid)
        else:
            held |= {(o, sid) for o in todo}
    return order


def check_closed(db):
    bad = graph.violations_closed(alive(db), edges(db))
    if bad:
        raise StateFSError(f"I1 violated: {bad[:5]}")
