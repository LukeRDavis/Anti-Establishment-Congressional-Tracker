"""
Committee rosters: who sits on each tracked committee, who chairs it, who is ranking member.

Source: the congress-legislators project's committee-membership-current.yaml and
committees-current.yaml (compiled from the House Clerk and Senate rosters and kept
current). Which committees are tracked is the plank definition in config.
"""
from .config import PLANK_COMMITTEES, ACTIVE_PLANKS
from .net import get_text, stream, load_cache, save_cache, now_iso, age_hours

RAW = "https://raw.githubusercontent.com/unitedstates/congress-legislators/main/{}"


def _yaml(text):
    try:
        import yaml
        return yaml.safe_load(text)
    except Exception as e:
        stream("committees", error=f"YAML parse failed: {e}")
        return None


def _current_only(out, sitting):
    """Keep only members who sit in Congress now. When a new Congress convenes, the published rosters
    keep the old Congress's assignments until committees organize (usually weeks later): a committee
    most of whose listed members no longer sit is marked as not yet organized rather than shown as is."""
    if not sitting:
        return out
    res = []
    for c in out:
        kept = [m for m in c["members"] if m.get("bg") in sitting]
        stale = len(c["members"]) - len(kept)
        c = {**c, "members": kept, "size": len(kept), "majority": sum(m["side"] == "majority" for m in kept),
             "departed_listed": stale}
        if c["members"] and stale / max(1, stale + len(kept)) > 0.2:
            c["note"] = ("Assignments for the new Congress are not yet published; members who no longer "
                         "sit are left out until the committee organizes.")
        chair = [m for m in kept if (m.get("title") or "").lower() in ("chair", "chairman", "chairwoman")]
        if not chair:
            c["note"] = c.get("note") or "No chair listed yet for the new Congress."
        res.append(c)
    return res


def fetch(sitting=None):
    cache = load_cache("committees")
    if age_hours(cache.get("at")) < 6 and cache.get("committees"):
        stream("committees", ok=True, count=len(cache["committees"]), note="cached")
        return _current_only(cache["committees"], sitting)
    roster = _yaml(get_text(RAW.format("committee-membership-current.yaml"), stream_name="committees") or "")
    meta = _yaml(get_text(RAW.format("committees-current.yaml"), stream_name="committees") or "") or []
    names = {c.get("thomas_id"): c.get("name") for c in meta if isinstance(c, dict)}
    out = []
    for plank in ACTIVE_PLANKS:
        for chamber, ids in PLANK_COMMITTEES.get(plank, {}).items():
            for cid in ids:
                rows = (roster or {}).get(cid) or []
                if not rows:
                    continue
                members = [{"bg": r.get("bioguide"), "name": r.get("name"), "side": r.get("party"),
                            "rank": r.get("rank"), "title": r.get("title") or ""} for r in rows]
                out.append({"id": cid, "chamber": chamber, "plank": plank,
                            "name": (names.get(cid) or cid).replace("Committee on ", "").replace("House ", "").replace("Senate ", "").removeprefix("the ").strip(),
                            "size": len(members), "majority": sum(m["side"] == "majority" for m in members),
                            "members": members})
    if out:
        save_cache("committees", {"at": now_iso(), "committees": out})
    else:
        out = cache.get("committees", [])
    out = _current_only(out, sitting)
    waiting = sum(1 for c in out if c.get("note"))
    stream("committees", ok=bool(out), count=len(out),
           note=f"{len(out)} committees for planks {', '.join(ACTIVE_PLANKS)}"
                + (f" · {waiting} not yet organized for this Congress" if waiting else ""))
    return out
