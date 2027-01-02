#!/usr/bin/env python3
"""
Anti-Establishment Congressional Tracker — data pipeline v10.

Nothing about any person, race, vote or bill is written into this code.
Every run rebuilds the data from live sources, in this order:

  1. Current members of Congress      House Clerk + Senate rosters, checked
                                      against the most recent roll calls
  2. Every federal candidate          FEC filings for the current cycle
  3. General information              Wikipedia · Ballotpedia · Grokipedia,
                                      state primary calendar
  4. Anti-interventionist evidence
       a. Roll-call votes              discovered from clerk/senate XML;
                                      AI (with web search) decides which
                                      votes matter and which side is anti
       b. Candidates' own statements   AI web research, cited sources only
       c. Trackers                     TrackAIPAC · RLC (corroboration and
                                      research priority, never sole proof)
       d. Money                        FEC totals + outside spending
  5. Prediction markets               Polymarket · Kalshi · PredictIt

Outputs: data.json (website), candidates.json (one record per person),
markets.json, pipeline_report.json (which data streams arrived this run).
"""
import json, os, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from aect import reform, committees, discharge, night, establishment, ai, roster, fec, trackers, votes, enrich, positions, markets, build, results
from aect.config import KEYS, CYCLE, CURRENT_CONGRESS, TODAY, GEMINI_PAUSED, XAI_ENABLED
from aect.net import STREAMS, stream, now_iso, clean_url

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _write(name, obj, compact=False):
    path = os.path.join(ROOT, name)
    with open(path + ".tmp", "w") as f:
        if compact:
            json.dump(obj, f, separators=(",", ":"), default=str)
        else:
            json.dump(obj, f, indent=1, default=str)
    os.replace(path + ".tmp", path)


def _load(name, default):
    try:
        with open(os.path.join(ROOT, name)) as f:
            return json.load(f)
    except Exception:
        return default


def history_events(old_members, new_members):
    hist = _load("history.json", {"events": []})
    if hist.get("schema") != 2:
        # events logged before 'counted anti-establishment' replaced soft/hard tiers used a
        # different definition; keep them on file, out of the becomes/stops log
        hist["archived_events"] = hist.get("archived_events", []) + hist.get("events", [])
        hist["events"], hist["schema"] = [], 2
    events = hist.get("events", [])
    old = {m["name"]: m for m in old_members}
    today = TODAY.isoformat()
    added = 0
    for m in new_members:
        o = old.get(m["name"])
        counted = lambda x: bool(x.get("antiArms")) and x.get("antiTier") in (None, "hard")
        if o is None or counted(o) == counted(m):
            continue
        events.append({"date": today, "detected_at": now_iso(), "member": m["name"],
                       "party": m["party"], "state": m["state"], "chamber": m["chamber"],
                       "change": "pro_to_anti" if counted(m) else "anti_to_pro",
                       "trigger": (m.get("bottom_line") or m.get("tier_reason") or "status changed")[:200],
                       "source": m.get("antiArmsBasis") or "pipeline"})
        added += 1
    hist["events"] = events[-3000:]
    hist["updated_at"] = now_iso()
    return hist, added


def main():
    t0 = time.time()
    print(f"AECT pipeline v10 — {TODAY} · {CURRENT_CONGRESS}th Congress · {CYCLE} cycle\n")
    print("[Keys]")
    for k, v in KEYS.items():
        if k == "GEMINI_KEY" and GEMINI_PAUSED:
            print(f"  {k:20} PAUSED (AECT_GEMINI_PAUSED) — no Gemini calls this run")
            stream(f"key:{k}", ok=None, note="paused by AECT_GEMINI_PAUSED")
            continue
        if k == "XAI_API_KEY" and not XAI_ENABLED:
            print(f"  {k:20} OFF (paid-only provider; set AECT_XAI_ENABLED=true to use)")
            stream(f"key:{k}", ok=None, note="off: no free tier")
            continue
        print(f"  {k:20} {'present' if v else 'MISSING'}")
        stream(f"key:{k}", ok=bool(v))

    print("\n[1] Current members of Congress")
    members, vacancies, delegates = roster.fetch_current_members()
    if len(members) < 400:
        print(f"ABORT: only {len(members)} members found — keeping the previous data.json")
        _write("pipeline_report.json", {"run_at": now_iso(), "aborted": True, "streams": STREAMS})
        return 1

    print("\n[2] FEC candidates and finance")
    fec_cands = fec.fetch_candidates()
    fec_totals = fec.fetch_totals()

    print("\n[4c] Trackers")
    tr = trackers.fetch_all()

    people = build.build_people(members, fec_cands, tr)
    print(f"\n  People universe: {len(people)} "
          f"({sum(p['incumbent'] for p in people.values())} members, "
          f"{sum(not p['incumbent'] for p in people.values())} candidates)")

    print("\n[4a] Roll-call votes")
    relevant = votes.sync_votes()
    votes.score_members([p for p in people.values() if p.get("incumbent")], relevant)

    print("\n[3] General information")
    calendar = enrich.primary_calendar()
    tracked = [k for k, p in people.items() if any(s.startswith(("trackaipac", "rlc")) for s in p["sources"])]
    voters = [k for k, p in people.items() if any(v["anti"] for v in p.get("vote_record", []))]
    by_money = sorted((k for k, p in people.items() if not p["incumbent"]),
                      key=lambda k: -max([(fec_totals.get(c) or {}).get("raised") or 0
                                          for c in people[k].get("fec_ids", [])] or [0]))
    priority = list(dict.fromkeys(tracked + voters + [k for k, p in people.items() if p["incumbent"]] + by_money))
    enrichment = enrich.enrich_people(people, priority)
    build.apply_status(people, enrichment, calendar, fec_cands)        # sets on_ballot
    election = results.fetch(people)
    build.apply_status(people, enrichment, calendar, fec_cands, election)

    print("\n[4b] Candidate positions (AI research)")
    live = [k for k in priority if not people[k]["incumbent"] and people[k].get("ps") != "DEFEATED"]
    sites = fec.fetch_websites([cid for k in live[:600]
                                for fid in people[k].get("fec_ids", [])
                                for cid in fec_cands.get(fid, {}).get("committee_ids", [])[:1]])
    for k in live:
        if not people[k].get("website"):
            for fid in people[k].get("fec_ids", []):
                for cid in fec_cands.get(fid, {}).get("committee_ids", [])[:1]:
                    if sites.get(cid):
                        people[k]["website"] = clean_url(sites[cid])
    no_vote_members = [k for k in tracked if people[k]["incumbent"] and not people[k].get("vote_record")]
    pos = positions.research(people, list(dict.fromkeys(
        [k for k in live if k in tracked] + no_vote_members + live)))

    build.classify(people, pos)

    print("\n[4d] Outside spending")
    anti_fec = [cid for p in people.values() if p["antiArms"] for cid in p.get("fec_ids", [])]
    ie = fec.fetch_outside_spending(anti_fec)

    print("\n[4e'] House discharge petitions (signers, from the Clerk)")
    petitions = discharge.fetch()
    house = [p for p in people.values() if p.get("incumbent") and p.get("chamber") == "house"]
    parties = {}
    for p in house:
        parties[p.get("caucus") or p.get("party")] = parties.get(p.get("caucus") or p.get("party"), 0) + 1
    majority = max(parties, key=parties.get) if parties else None
    for p in house:
        p["_discharge"] = petitions.get(p.get("bioguide_id"), [])
        p["_party_holds_house"] = (p.get("caucus") or p.get("party")) == majority

    seats = {}
    for p in people.values():
        if p.get("incumbent"):
            c = seats.setdefault(p["chamber"], {})
            pty = p.get("caucus") or p.get("party")
            c[pty] = c.get(pty, 0) + 1
    establishment.mark_party_line(people, relevant, seats)
    print("\n[4e] Reliable vs soft anti-establishment (AI over scraped dossiers)")
    establishment.run(people, ie, fec_cands, fec_totals)
    # anyone the dossier newly marked anti needs outside-spending records too
    extra = [cid for p in people.values() if p.get("antiArms") for cid in p.get("fec_ids", []) if cid not in ie]
    if extra:
        ie = fec.fetch_outside_spending(anti_fec + extra)

    print("\n[5] Prediction markets")
    # odds for everyone on this cycle's ballot who is tracked: all incumbents up this cycle + anti candidates
    mk = markets.match_people({k: p for k, p in people.items() if p.get("on_ballot")
                               and (p["antiArms"] or p.get("incumbent"))})

    # results: Wikipedia (already applied) cross-checked against settled who-wins markets
    markets.load_kalshi_settled()
    night.cross_check(people, markets.settlements(people),
                      night.poll_closes(str(build.general_election_day(CYCLE))))
    history = votes.congress_history(relevant)
    from aect.gitsync import latest_json
    old = latest_json("data.json", {})                  # newest copy: keeps frozen odds and fresh verdicts
    data = build.frontend_data(people, mk, fec_totals, ie, history, relevant, {}, {
        "fetched_at": now_iso(), "vacancies": vacancies,
        "ai_calls": ai.CALLS, "runtime_s": None,
        "incumbent_retention": votes.incumbent_retention()})
    night.apply(data, mk, people, old_data=old)         # averaged odds, poll-close freeze, results
    print("\n[6] Committee rosters")
    data["committees"] = committees.fetch({m.get("bioguide_id") for m in data.get("members", []) if m.get("bioguide_id")})
    print("\n[7] Electoral reform (alternative voting systems)")
    data["reform"] = reform.fetch()
    hist, n_events = history_events(old.get("members", []), data["members"])
    n_events += night.history(hist, data)

    # final stream report
    report = {"run_at": now_iso(), "runtime_s": round(time.time() - t0),
              "congress": CURRENT_CONGRESS, "cycle": CYCLE, "ai_calls": ai.CALLS,
              "streams": STREAMS,
              "summary": {"members": len(data["members"]),
                          "anti_members": data["meta"]["anti_intervention_count"],
                          "anti_by_party": data["meta"]["anti_by_party"],
                          "anti_candidates": len(data["candidates"]),
                          "relevant_votes": len(relevant), "odds": len(data["poly"]),
                          "history_events_added": n_events}}
    data["meta"]["streams"] = {k: {"ok": v["ok"], "count": v["count"], "errors": v["errors"][:2]}
                               for k, v in STREAMS.items() if not k.startswith("key:")}
    data["meta"]["runtime_s"] = report["runtime_s"]

    _write("data.json", data, compact=True)
    _write("candidates.json", {"generated_at": now_iso(), "cycle": CYCLE, "people": people}, compact=True)
    _write("markets.json", {"generated_at": now_iso(), "markets": mk}, compact=True)
    _write("challengers.json", {"generated_at": now_iso(), "challengers": data["candidates"]})
    _write("history.json", hist, compact=True)
    _write("pipeline_report.json", report)

    print("\n" + "═" * 72)
    print(f"{'STREAM':28} {'STATUS':8} {'COUNT':>7}  NOTES / ERRORS")
    print("─" * 72)
    for name, s in sorted(STREAMS.items()):
        if name.startswith("key:"):
            continue
        status = "OK" if s["ok"] else ("FAIL" if s["ok"] is False else "—")
        detail = (s["errors"][:1] or s["notes"][-1:] or [""])[0]
        print(f"{name:28} {status:8} {s['count']:>7}  {detail[:110]}")
    print("═" * 72)
    print(json.dumps(report["summary"], indent=1))
    return 0


def run():
    import traceback
    try:
        return main()
    except Exception:
        tb = traceback.format_exc()
        print(tb)
        _write("pipeline_report.json", {"run_at": now_iso(), "crashed": True, "traceback": tb,
                                        "ai_calls": ai.CALLS, "streams": STREAMS})
        return 1


if __name__ == "__main__":
    sys.exit(run())
