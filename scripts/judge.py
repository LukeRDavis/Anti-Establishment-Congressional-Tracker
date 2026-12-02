#!/usr/bin/env python3
"""
Hourly anti-establishment judge.

The full pipeline (every 4 h) rebuilds everything and judges a handful of people
inside its time limit. This job only judges: it reads the people, votes, money and
petitions the pipeline already gathered (candidates.json + data/cache), spends the
free AI tiers on as many reviews as they allow in about 40 minutes, and writes every
cached verdict back into data.json so the site shows them without waiting for the
next full run.
"""
import json, os, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("AECT_AI_DEADLINE_MIN", "40")
os.environ.setdefault("AECT_TIER_BUDGET", "400")
os.environ.setdefault("AECT_BILLS_BUDGET", "60")
os.environ.setdefault("AECT_HEADLINE_BUDGET", "60")

from aect import establishment, discharge, ai, reform
from aect.net import load_cache, now_iso, STREAMS

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load(name, default):
    try:
        with open(os.path.join(ROOT, name)) as f:
            return json.load(f)
    except Exception:
        return default


def _write(name, obj):
    path = os.path.join(ROOT, name)
    with open(path + ".tmp", "w") as f:
        json.dump(obj, f, separators=(",", ":"), default=str)
    os.replace(path + ".tmp", path)


def verdict_fields(p):
    counted = bool(p.get("antiArms")) and p.get("antiTier") in (None, "hard")
    return counted, {
        "antiTier": p.get("antiTier"), "tier_source": p.get("tier_source"), "tier_reason": p.get("tier_reason"),
        "tier_evidence": p.get("tier_evidence", []), "tier_risk": p.get("tier_risk"),
        "tier_screen": p.get("tier_screen"), "writeup": p.get("tier_writeup", ""),
        "bottom_line": p.get("tier_bottom_line", ""), "principle": p.get("tier_principle"),
        "judged_model": p.get("tier_model"), "judged_at": p.get("tier_judged_at"),
        "confidence": p.get("tier_confidence"),
        "bridge": p.get("bridge"), "leadership": p.get("tier_leadership"), "tier_stale": p.get("tier_stale"), "permanent_mark": p.get("permanent_mark"),
    }


def patch(data, people):
    """Write the people's current verdicts into data.json's members, field and races."""
    n = 0
    for m in data.get("members", []):
        p = people.get(f"BG:{m.get('bioguide_id')}") if m.get("bioguide_id") else None
        if not p:
            continue
        counted, f = verdict_fields(p)
        m.update(f)
        m["antiArms"] = bool(p.get("antiArms"))
        n += 1
    for c in data.get("field", []):
        p = people.get(c.get("id"))
        if not p:
            continue
        counted, f = verdict_fields(p)
        c.update({k: f[k] for k in ("writeup", "bottom_line", "judged_model", "judged_at", "tier_source", "confidence")})
        c["tier_reason"], c["anti"] = f["tier_reason"], counted
    for r in data.get("races", []):
        p = people.get(r.get("id"))
        if p:
            r["antiTier"] = p.get("antiTier")
    meta = data.setdefault("meta", {})
    meta["anti_intervention_count"] = sum(1 for m in data.get("members", [])
                                          if m.get("antiArms") and m.get("antiTier") in (None, "hard"))
    meta["judge"] = {"updated_at": now_iso(), "ai_calls": ai.CALLS,
                     "note": (STREAMS.get("establishment_tiers") or {}).get("notes", [""])[-1:]}
    return n


def main():
    from aect.gitsync import latest_json
    data = _load("data.json", {})
    # start from the newest committed records: a full refresh may have landed since checkout
    start = latest_json("candidates.json", _load("candidates.json", {})) or {}
    people = start.get("people", {})
    if not data or not people:
        print("No data yet; the full pipeline has to run first.")
        return 0
    ie = (load_cache("fec_ie") or {}).get("ie", {})
    fec_cands = (load_cache("fec_candidates") or {}).get("candidates", {})
    fec_totals = (load_cache("fec_totals") or {}).get("totals", {})

    ref = reform.fetch()                               # weekly; runs before reviews use up the free quota
    petitions = discharge.fetch()                      # cached for 24 h
    house = [p for p in people.values() if p.get("incumbent") and p.get("chamber") == "house"]
    parties = {}
    for p in house:
        parties[p.get("caucus") or p.get("party")] = parties.get(p.get("caucus") or p.get("party"), 0) + 1
    majority = max(parties, key=parties.get) if parties else None
    for p in house:
        p["_discharge"] = petitions.get(p.get("bioguide_id"), [])
        p["_party_holds_house"] = (p.get("caucus") or p.get("party")) == majority

    establishment.mark_party_line(people, data.get("relevant_votes", []),
                                  (data.get("meta") or {}).get("chamber_party", {}))
    print(f"Judging (free tiers first; budget {establishment.BUDGET}, ~{os.environ['AECT_AI_DEADLINE_MIN']} min)")
    try:
        from aect import past_judge
        establishment.DEFER_REREVIEWS = past_judge.due_count() > 0
    except Exception:
        pass
    establishment.run(people, ie, fec_cands, fec_totals)
    # today's members come first; past Congresses get what's left of this run's free capacity
    # (past records never change: each review is kept for good)
    try:
        from aect import past_judge
        past_judge.run()
    except Exception as e:
        print(f"  history reviews skipped: {e}")
    # patch the newest committed data.json, not the copy this job started from (it may be an
    # hour old and would erase the election-night job's odds and results)
    # a full refresh that committed while this job ran rebuilt every record from fresher data:
    # keep only the AI verdicts (in data/cache, merged before commit) and let it stand
    now = latest_json("candidates.json", {}) or {}
    if now.get("generated_at") and now.get("generated_at") != start.get("generated_at"):
        print("A full refresh landed during judging; keeping its records and committing only the verdict cache.")
        return 0
    data = latest_json("data.json", data)
    n = patch(data, people)
    data["reform"] = ref
    _write("data.json", data)
    _write("candidates.json", {**start, "people": people})
    print(f"Patched {n} members · AI calls {ai.CALLS} · {(STREAMS.get('establishment_tiers') or {}).get('notes')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
