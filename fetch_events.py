import json
import requests
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

BASE_URL = "https://events.nehal.bond/api/v1"
EVENTS_URL = f"{BASE_URL}/events"
OUTPUT_FILE = "sports_data.json"

MAX_WORKERS = 8
TIMEOUT = 25

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; SportsDataFetcher/1.0)",
    "Accept": "application/json",
}

BD_OFFSET = timedelta(hours=6)  # বাংলাদেশ সময় UTC+6


# ───────────────────────── helpers ─────────────────────────

def fetch_json(url):
    try:
        r = requests.get(url, headers=HEADERS, timeout=TIMEOUT)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        print(f"[WARN] Failed {url}: {e}")
        return None


def is_valid_stream_url(url):
    """আসল stream URL কি না (HTML/ভুয়া বাদ দিই)"""
    if not url or not isinstance(url, str):
        return False
    u = url.strip()
    if not u.startswith(("http://", "https://")):
        return False
    low = u.lower()
    if low.startswith(("<!doctype", "<html", "<head", "<script")):
        return False
    return True


# ───────────────────────── events ─────────────────────────

def fetch_all_events():
    all_events = []
    offset = 0
    limit = 100

    while True:
        url = f"{EVENTS_URL}?limit={limit}&offset={offset}"
        data = fetch_json(url)
        if not data or not data.get("success"):
            print("[ERROR] Events API failed")
            break

        batch = data.get("data", [])
        all_events.extend(batch)

        pagination = data.get("meta", {}).get("pagination", {})
        total = pagination.get("total", 0)
        returned = pagination.get("returned", len(batch))

        print(f"[INFO] Fetched {returned} events (offset={offset}, total={total})")

        if offset + returned >= total or returned == 0:
            break
        offset += limit

    return all_events


# ───────────────────────── streams ─────────────────────────

def resolve_embed(resolver_url, resolver_key, resolver_method="GET"):
    """embed টাইপ স্ট্রিমের আসল playback URL বের করে"""
    if not resolver_url:
        return None
    try:
        method = (resolver_method or "GET").upper()
        r = requests.request(method, resolver_url, headers=HEADERS, timeout=TIMEOUT)
        r.raise_for_status()

        text = r.text.strip()

        # HTML পেজ হলে বাদ (আসল stream URL নয়)
        if text.lower().startswith(("<!doctype", "<html", "<head", "<script")):
            return None

        # JSON হলে key দিয়ে বের করি
        try:
            j = r.json()
            if resolver_key and resolver_key in j:
                val = j[resolver_key]
                if isinstance(val, str) and is_valid_stream_url(val):
                    return val
                return None
        except Exception:
            pass

        # টেক্সট রেসপন্স — URL হলে নিই
        if is_valid_stream_url(text):
            return text
        return None
    except Exception as e:
        print(f"[WARN] embed resolve failed {resolver_url}: {e}")
        return None


def fetch_streams(endpoint):
    data = fetch_json(endpoint)
    if not data:
        return []

    raw = data.get("data") or []
    streams = []

    for s in raw:
        name = s.get("name") or "Unknown"
        stream_type = s.get("type", "direct")
        url = s.get("url")
        drm = s.get("drm") or {}
        headers = s.get("headers") or {}

        # embed টাইপ → resolver দিয়ে আসল URL বের করি
        if stream_type == "embed" and not url:
            resolved = resolve_embed(
                s.get("resolverUrl"),
                s.get("resolverKey"),
                s.get("resolverMethod"),
            )
            if not is_valid_stream_url(resolved):
                continue
            item = {
                "channel_name": name,
                "stream_url": resolved,
            }
            if headers:
                item["headers"] = headers
            streams.append(item)
            continue

        # direct টাইপ → URL যাচাই করে নিই
        if not is_valid_stream_url(url):
            continue

        item = {
            "channel_name": name,
            "stream_url": url,
        }

        if drm.get("raw"):
            item["drm_key"] = drm["raw"]

        if headers:
            item["headers"] = headers

        streams.append(item)

    return streams


# ───────────────────────── formatting ─────────────────────────

def to_bd_time(iso_str):
    """ISO UTC → 'DD/MM/YYYY', 'hh:mm:ss AM/PM' (BD time)"""
    if not iso_str:
        return "", ""
    try:
        dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        dt_bd = dt + BD_OFFSET
        return dt_bd.strftime("%d/%m/%Y"), dt_bd.strftime("%I:%M:%S %p")
    except Exception:
        return "", ""


def map_status(ev):
    s = (ev.get("status") or "").lower()
    if ev.get("isLive") or s == "live":
        return "LIVE"
    if s == "upcoming":
        return "UPCOMING"
    if s == "ended":
        return "ENDED"
    return "UPCOMING"


def build_match(ev, streams):
    date_str, time_str = to_bd_time(ev.get("startTime"))
    return {
        "status": map_status(ev),
        "Category": ev.get("category", "Sports"),
        "event_name": ev.get("match") or ev.get("eventName", ""),
        "eventInfo": {
            "teamA": ev.get("teamA", ""),
            "teamB": ev.get("teamB", ""),
            "teamAFlag": ev.get("teamAFlag", ""),
            "teamBFlag": ev.get("teamBFlag", ""),
            "eventName": ev.get("eventName", ""),
            "event_logo": ev.get("eventLogo", ""),
            "startTime": f"{date_str} {time_str}".strip(),
        },
        "streams": streams,
        "isHot": bool(ev.get("isHot", False)),
        "id": ev.get("id", ""),
    }


# ───────────────────────── main ─────────────────────────

def main():
    print("[START] Fetching events...")
    events = fetch_all_events()
    print(f"[INFO] Total events: {len(events)}")

    tasks = [
        (ev, ev.get("streamsEndpoint"))
        for ev in events
        if ev.get("streamsEndpoint") and ev.get("hasStreams")
    ]
    print(f"[INFO] Fetching streams for {len(tasks)} events...")

    stream_map = {}
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {
            pool.submit(fetch_streams, ep): ev.get("id")
            for ev, ep in tasks
        }
        done = 0
        for fut in as_completed(futures):
            ev_id = futures[fut]
            try:
                stream_map[ev_id] = fut.result()
            except Exception as e:
                print(f"[WARN] stream failed {ev_id}: {e}")
                stream_map[ev_id] = []
            done += 1
            if done % 20 == 0:
                print(f"[INFO] streams progress {done}/{len(tasks)}")

    matches = []
    for ev in events:
        streams = stream_map.get(ev.get("id"), [])
        matches.append(build_match(ev, streams))

    # ─── LIVE আগে, তারপর UPCOMING, তারপর ENDED ───
    status_order = {"LIVE": 0, "UPCOMING": 1, "ENDED": 2}
    matches.sort(key=lambda m: (
        status_order.get(m["status"], 3),
        m["eventInfo"].get("startTime", "")
    ))

    live = sum(1 for m in matches if m["status"] == "LIVE")
    upcoming = sum(1 for m in matches if m["status"] == "UPCOMING")
    ended = sum(1 for m in matches if m["status"] == "ENDED")

    now_bd = datetime.now(timezone.utc) + BD_OFFSET
    output = {
        "name": "Live and Upcoming Sports Data",
        "owner": "LiveZoneTV",
        "telegram_channel": "https://t.me/LiveZoneTV",
        "last_update_time": now_bd.strftime("%I:%M:%S %p %d-%m-%Y"),
        "total_matches": len(matches),
        "live_match": live,
        "upcoming_match": upcoming,
        "ended_match": ended,
        "matches": matches,
    }

    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=2)

    print(f"[DONE] {OUTPUT_FILE} | total={len(matches)} live={live} upcoming={upcoming} ended={ended}")


if __name__ == "__main__":
    main()
