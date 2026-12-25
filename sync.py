import os
import sys
import time
from datetime import datetime, timedelta, timezone

import requests

API = "https://api.recf.org/api/v2"
REQUEST_GAP = 1.1
MAX_MINUTES = float(os.getenv("MAX_MINUTES", "100"))
LEAGUE_WAIT = timedelta(hours=2.5)
OTHER_WAIT = timedelta(hours=4.5)

SUPABASE_URL = os.environ["SUPABASE_URL"].rstrip("/")
SUPABASE_KEY = os.environ["SUPABASE_KEY"]

recf = requests.Session()
recf.headers["Accept"] = "application/json"
if os.getenv("RECF_API_KEY"):
    recf.headers["Authorization"] = f"Bearer {os.environ['RECF_API_KEY']}"

db = requests.Session()
db.headers["apikey"] = SUPABASE_KEY
if SUPABASE_KEY.startswith("eyJ"):
    db.headers["Authorization"] = f"Bearer {SUPABASE_KEY}"

_last_request = 0.0



def get(path, params):
    global _last_request
    for attempt in range(5):
        time.sleep(max(0, _last_request + REQUEST_GAP - time.monotonic()))
        _last_request = time.monotonic()
        try:
            r = recf.get(f"{API}{path}", params=params, timeout=60)
        except requests.RequestException as e:
            print(f"  network error on {path}: {e}")
            time.sleep(5 * (attempt + 1))
            continue
        if r.status_code == 429 or r.status_code >= 500:
            wait = r.headers.get("Retry-After", "")
            time.sleep(int(wait) if wait.isdigit() else 5 * (attempt + 1))
            continue
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()
    raise RuntimeError(f"gave up on {path}")


def get_all(path):
    items, page = [], 1
    while True:
        body = get(path, {"page": page, "per_page": 250})
        if body is None:
            return items
        items.extend(body["data"])
        if page >= body["meta"]["last_page"]:
            return items
        page += 1



def db_call(method, table, **kwargs):
    r = db.request(method, f"{SUPABASE_URL}/rest/v1/{table}", timeout=60, **kwargs)
    if not r.ok:
        raise RuntimeError(f"Supabase {method} {table}: {r.status_code} {r.text}")
    return r


def upsert(table, rows, keys):
    unique = list({tuple(row[k] for k in keys): row for row in rows}.values())
    for i in range(0, len(unique), 500):
        db_call("POST", table, json=unique[i:i + 500],
                params={"on_conflict": ",".join(keys)},
                headers={"Prefer": "resolution=merge-duplicates,return=minimal"})


def sync_times():
    seen, offset = {}, 0
    while True:
        rows = db_call("GET", "events", params={
            "select": "id,synced_at,teams_synced_at", "order": "id",
            "limit": 1000, "offset": offset}).json()
        if not rows:
            return seen
        seen.update({row["id"]: row for row in rows})
        offset += len(rows)



def clean(value):
    return value.strip() if isinstance(value, str) else value


def event_row(e):
    loc = e.get("location") or {}
    program = e.get("program") or {}
    season = e.get("season") or {}
    return {
        "id": e["id"], "sku": e.get("sku"), "name": clean(e.get("name")),
        "start_at": e.get("start"), "end_at": e.get("end"),
        "event_type": e.get("event_type"),
        "program_code": program.get("code"), "program_name": program.get("name"),
        "season_id": season.get("id"), "season_name": season.get("name"),
        "venue": clean(loc.get("venue")), "address": clean(loc.get("address_1")),
        "city": clean(loc.get("city")), "region": clean(loc.get("region")),
        "postcode": loc.get("postcode"), "country": loc.get("country"),
    }


def points(match, alliance):
    score = alliance.get("score")
    if match.get("scored") is False or not isinstance(score, (int, float)):
        return None
    return score


def team_row(team, event):
    return {"id": team["id"], "number": clean(team.get("code")),
            "name": clean(team.get("name")),
            "program_code": (event.get("program") or {}).get("code")}


def division_rows(event_id, divisions):
    return [{"id": d["id"], "event_id": event_id, "name": d.get("name"),
             "sort_order": d.get("order")} for d in divisions]



def parse(value):
    return datetime.fromisoformat(value[:19]) if value else None


def priority(event, last_sync, now):
    start = parse(event.get("start"))
    end = parse(event.get("end")) or start
    day = timedelta(days=1)
    if start and start > now + day:
        return None
    last = parse(last_sync)
    age = now - last if last else None
    active = bool(start and end and start - day <= now <= end + 3 * day)
    if active:
        long_running = end - start > 7 * day
        if age and long_running and age < LEAGUE_WAIT:
            return None
        return (0, last or datetime.min)
    if last is None:
        return (1, datetime.min)
    if age >= OTHER_WAIT:
        return (2, last)
    return None



def sync_skills(event):
    eid = event["id"]
    results = get_all(f"/events/{eid}/skills")
    if not results:
        return
    upsert("teams", [team_row(s["team"], event) for s in results], ["id"])
    rows = [{
        "event_id": eid, "team_id": s["team"]["id"], "type": s["type"],
        "division_id": (s.get("division") or {}).get("id") or 0,
        "rank": s.get("rank"), "score": s.get("score"),
        "attempts": s.get("attempts"),
    } for s in results]
    db_call("DELETE", "skills", params={"event_id": f"eq.{eid}"})
    upsert("skills", rows, ["event_id", "team_id", "type", "division_id"])


def sync_matches(event, division_id):
    eid = event["id"]
    matches = get_all(f"/events/{eid}/divisions/{division_id}/matches")
    if not matches:
        return
    teams, rows, links = [], [], []
    for m in matches:
        scores = {}
        for alliance in m.get("alliances") or []:
            scores[alliance["color"]] = points(m, alliance)
            for slot in alliance.get("teams") or []:
                team = slot.get("team")
                if not team:
                    continue
                teams.append(team_row(team, event))
                links.append({
                    "match_id": m["id"], "team_id": team["id"],
                    "color": alliance["color"], "score": points(m, alliance),
                    "sitting": slot.get("sitting"),
                })
        rows.append({
            "id": m["id"], "event_id": eid, "division_id": division_id,
            "name": m.get("name"), "round": m.get("round"),
            "instance": m.get("instance"), "matchnum": m.get("matchnum"),
            "scheduled": m.get("scheduled"), "field": m.get("field"),
            "scored": m.get("scored"),
            "red_score": scores.get("red"), "blue_score": scores.get("blue"),
        })
    upsert("teams", teams, ["id"])
    upsert("matches", rows, ["id"])
    ids = [str(row["id"]) for row in rows]
    db_call("DELETE", "matches", params={
        "division_id": f"eq.{division_id}", "id": f"not.in.({','.join(ids)})"})
    for i in range(0, len(ids), 200):
        db_call("DELETE", "match_teams",
                params={"match_id": f"in.({','.join(ids[i:i + 200])})"})
    upsert("match_teams", links, ["match_id", "team_id"])


def roster_priority(event, last_sync, now):
    start = parse(event.get("start"))
    end = parse(event.get("end")) or start
    last = parse(last_sync)
    day = timedelta(days=1)
    distance = abs(start - now) if start else timedelta.max
    if last is None:
        return (0, distance)
    wait = OTHER_WAIT
    if start and start - day <= now <= end + 3 * day:
        wait = LEAGUE_WAIT if end - start > 7 * day else timedelta(0)
    return (1, distance) if now - last >= wait else None


def sync_roster(event):
    eid = event["id"]
    entries = get_all(f"/events/{eid}/teams")
    if entries:
        teams = []
        for t in entries:
            loc = t.get("location") or {}
            teams.append({
                "id": t["id"], "number": clean(t.get("number")),
                "name": clean(t.get("team_name")),
                "program_code": (t.get("program") or {}).get("abbr"),
                "organization": clean(t.get("organization")), "grade": t.get("grade"),
                "city": clean(loc.get("city")), "region": clean(loc.get("region")),
                "postcode": loc.get("postcode"), "country": loc.get("country"),
            })
        upsert("teams", teams, ["id"])
        db_call("DELETE", "event_teams", params={"event_id": f"eq.{eid}"})
        upsert("event_teams", [{"event_id": eid, "team_id": t["id"]} for t in entries],
               ["event_id", "team_id"])
    db_call("PATCH", "events", params={"id": f"eq.{eid}"},
            json={"teams_synced_at": datetime.now(timezone.utc).isoformat()})


def run_queue(label, queue, action, started):
    queue.sort(key=lambda item: item[:2])
    print(f"{len(queue)} events need {label}")
    failed = done = 0
    for _, eid, event in queue:
        if time.monotonic() - started > MAX_MINUTES * 60:
            print(f"Time budget hit; {len(queue) - done - failed} left for next run")
            break
        try:
            action(event)
            done += 1
            print(f"ok {eid} {event.get('name')}")
        except Exception as e:
            failed += 1
            print(f"FAILED {eid}: {e}")
    print(f"Done with {label}: {done} synced, {failed} failed")
    return failed


def sync_event(event):
    eid = event["id"]
    divisions = get_all(f"/events/{eid}/divisions")
    upsert("divisions", division_rows(eid, divisions), ["id"])
    sync_skills(event)
    for d in divisions:
        sync_matches(event, d["id"])
    db_call("PATCH", "events", params={"id": f"eq.{eid}"},
            json={"synced_at": datetime.now(timezone.utc).isoformat()})


def main():
    started = time.monotonic()
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    events = get_all("/events")
    print(f"{len(events)} events listed")
    if not events:
        sys.exit("RECF returned no events")
    upsert("events", [event_row(e) for e in events], ["id"])
    upsert("divisions", [row for e in events
                         for row in division_rows(e["id"], e.get("divisions") or [])],
           ["id"])

    last = sync_times()
    results, rosters = [], []
    for e in events:
        row = last.get(e["id"]) or {}
        p = priority(e, row.get("synced_at"), now)
        if p is not None:
            results.append((p, e["id"], e))
        p = roster_priority(e, row.get("teams_synced_at"), now)
        if p is not None:
            rosters.append((p, e["id"], e))

    failed = run_queue("results", results, sync_event, started)
    failed += run_queue("team lists", rosters, sync_roster, started)
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
