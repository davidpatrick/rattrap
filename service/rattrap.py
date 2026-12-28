#!/usr/bin/env python3
"""rattrap: the camera back end for the RATTRAP web UI.

For every camera in cams.json it
  * follows the camera by MAC address across DHCP changes and keeps go2rtc
    (live API + go2rtc.yaml) pointed at it
  * records the main stream to 5-minute MP4 segments  /rec/<id>-YYYYmmdd-HHMMSS.mp4 (UTC)
  * watches the low-res sub stream for motion and logs events to /rec/events.json
    with a thumbnail in /rec/thumbs/
  * notices when the still scene has changed (a trap sprung, bait gone) and has the
    vision model compare before and after
  * keeps a movement track for every event, an archive of rodent visits, and the
    statistics behind the web UI's INTEL tab (/rec/intel.json)
  * sends a morning report, with trap-placement advice when there were visits
and it prunes anything older than RETAIN_DAYS and answers GET :8098/_status.

Optionally (a "vision" block in cams.json) each motion event is shown to a Claude
vision model, which says whether a rodent is in view; those events are flagged
as sightings and alerted as such.

Host networking (needs the host ARP table and go2rtc on 127.0.0.1). Stdlib + ffmpeg;
the vision check also needs the `anthropic` package.
"""
import array
import asyncio
import base64
import shutil
import calendar
import json
import math
import os
import re
import sys
import threading
import signal
import subprocess
import time
import urllib.parse
import urllib.request

APP = os.environ.get("APP_DIR", "/app")
CFG = os.path.join(APP, "cams.json")
STATE = os.path.join(APP, "state.json")
REC = os.environ.get("REC_DIR", "/rec")
THUMBS = os.path.join(REC, "thumbs")
EVENTS = os.path.join(REC, "events.json")
SIGHTINGS = os.path.join(REC, "sightings.json")   # rodent visits and trap changes, kept past RETAIN_DAYS
INTEL = os.path.join(REC, "intel.json")           # what the INTEL tab shows
ADVICE = os.path.join(REC, "advice.json")
TRAPS = os.path.join(APP, "traps.json")           # where each trap is in each camera's view
YAML = os.environ.get("GO2RTC_YAML", "/config/go2rtc.yaml")
GO2RTC = os.environ.get("GO2RTC_API", "http://127.0.0.1:1984")
RTSP_LOCAL = os.environ.get("GO2RTC_RTSP", "rtsp://127.0.0.1:8554")
SUBNET = os.environ.get("CAM_SUBNET", "192.168.1")
PORT = int(os.environ.get("STATUS_PORT", "8098"))
CHECK = 15            # seconds between reachability checks
SWEEP_EVERY = 120     # at most one subnet sweep per this many seconds
RETAIN_DAYS = 7
SEGMENT = 300         # recording segment length, seconds
POSTER_EVERY = 30     # seconds between refreshes of each camera's latest still

# motion detection (per-camera overrides: "motion": {...} in cams.json)
MW, MH, MFPS = 320, 180, 3
MOTION = {
    "px": 18,         # a pixel counts as changed if its brightness moved this much (0-255)
    "min": 45,        # ...and this many changed pixels make a "hit" (of 57,600)
    "max": 0.40,      # more than this fraction changed = lighting/IR switch, ignored
    "hits": 2,        # consecutive hits needed to open an event
    # A low-bitrate stream redraws fine detail at every keyframe (every 2 s on a Tapo). On a wire
    # cage that alone was 40-70 "changed" pixels, frame after frame, with nothing moving. So a
    # changed pixel must also differ from the running average of the picture, which a pulse that
    # repeats every 2 s is already part of and an animal is not.
    "bg": 0.2,        # how fast that average follows the camera, per frame (0 = off)
    "bg_px": 22,      # how far from the average a changed pixel must be
    "quiet": 8,       # seconds without a hit that close an event
    "maxlen": 120,    # split events longer than this many seconds
    # regions ignored, as [x0, y0, x1, y1] fractions of the frame. Default hides
    # the camera's burned-in clock (top left), which changes every second.
    "mask": [[0, 0, 0.5, 0.09]],
}


def log(msg):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), msg, flush=True)


class Cam:
    def __init__(self, c, st):
        self.id = c["id"]
        self.label = c.get("label", self.id.upper())
        self.mac = c["mac"].lower()
        self.src = c["src"]                 # rtsp://user:pass@{ip}:554/stream1
        self.sub = c.get("sub")             # low-res stream for motion; optional
        self.mcfg = {**MOTION, **c.get("motion", {})}
        self.ip = st.get("ip") or c.get("ip")
        self.online = False
        self.since = st.get("since") or time.time()
        self.was_online = st.get("online")
        self.rtt = None
        self.motion = False                 # an event is open right now
        self.announced = False
        self.alerts = c.get("alerts", True)   # per-camera on/off
        self.last_alert = 0.0
        self.last_review = 0.0
        self.last_rat_alert = 0.0
        self.last_trap = 0.0
        self.trap_idle = 0          # trap checks in a row that found nothing changed
        self.switch_at = 0.0        # when most of the picture last changed at once (day/night switch, door, person)
        self.ref_jpg = None                 # the still scene, as the trap watch last saw it
        self.heard_at = 0.0                 # when a snap was last heard
        self.still_n, self.still_since = 0, 0.0   # still-scene checks in a row that found an animal
        self.caught_at = 0.0                # when a catch was last reported here
        self.service_t0 = 0.0               # a person is at the traps since then (0 = no)
        self.service_seen = 0.0             # ...and was last seen then


cams = []
# "alerts" block of cams.json: {"pushover": {"token", "user"}, "cooldown": 300,
#  "min_active": 1.0, "on": "rodent" | "all", "hours": [22, 7] or null, "utc_offset": -8, "url": "https://..."}
ALERTS = {}
# "vision" block of cams.json: {"api_key": "...", "model": "claude-sonnet-5-5", "effort": "low",
#  "every": 30, "max_per_day": 200, "max_usd_per_day": 1.0, "rat_cooldown": 60, "rat_priority": 1,
#  "trap_watch": true, "trap_every": 300, "trap_min_px": 60, "price": [in, out] per million tokens}
VISION = {}
vision_client = None
# Test runs (RATTRAP_TEST=1, or any --test-* / --map-traps command) keep their own tally,
# so trying things out never eats into the daily limit.
TESTING = bool(os.environ.get("RATTRAP_TEST")) or any(a.startswith("--test") or a == "--map-traps" for a in sys.argv)
USAGE = os.path.join(APP, "vision-usage-tests.json" if TESTING else "vision-usage.json")
ADMIN = {}
STORAGE = {}        # retain_days, max_gb, alert_free_gb
MISSION_CFG = {}    # max_mb
SETTINGS_FILE = os.path.join(APP, "settings.json")   # what the admin panel changed, laid over cams.json

# Everything the admin panel can change. Keys, passwords, camera addresses and model names stay
# in cams.json on purpose: a web page should not be able to read or replace them.
# (id, group, label, type, options, help)   types: bool | num | choice | hours
SETTINGS = [
    ("alerts.on", "Alerts", "Alert me about", "choice", {"choices": [["rodent", "Rodents only"], ["all", "All motion"]], "default": "rodent"},
     "Trap alerts (caught, sprung) are always sent."),
    ("vision.rat_cooldown", "Alerts", "Gap between rat alerts", "num", {"min": 1, "max": 120, "scale": 60, "unit": "min", "default": 600},
     "One rat wandering about should not buzz you every minute."),
    ("alerts.cooldown", "Alerts", "Gap between other motion alerts", "num", {"min": 1, "max": 120, "scale": 60, "unit": "min", "default": 300}, ""),
    ("alerts.hours", "Alerts", "Only alert between", "hours", {"default": None},
     "Off means any time. Catches are held to these hours too; the morning report is not."),
    ("alerts.report_hour", "Alerts", "Morning report at", "num", {"min": 0, "max": 23, "unit": "h", "nullable": True, "default": 7},
     "Hour of the day, camera time. Off sends no report."),
    ("alerts.pushover.token", "Notifications", "Pushover app token", "secret", {}, "Pushover: $5 once per phone platform. The most reliable of the three."),
    ("alerts.pushover.user", "Notifications", "Pushover user key", "secret", {}, ""),
    ("alerts.ntfy.topic", "Notifications", "ntfy topic", "secret", {},
     "ntfy: free, no account. Anyone who knows the topic can read your alerts, so make it long and random."),
    ("alerts.ntfy.url", "Notifications", "ntfy server", "text", {"default": "https://ntfy.sh", "url": True}, "Change only if you run your own."),
    ("alerts.ntfy.token", "Notifications", "ntfy access token", "secret", {}, "Only for a server that needs one."),
    ("alerts.telegram.token", "Notifications", "Telegram bot token", "secret", {}, "Telegram: free. Make a bot with @BotFather, then message it once."),
    ("alerts.telegram.chat", "Notifications", "Telegram chat id", "text", {"default": ""}, "The chat the bot should post to."),
    ("alerts.url", "Notifications", "Site address for replay links", "text", {"default": "", "url": True}, "Alerts link back to the moment in Playback."),
    ("vision.api_key", "AI", "Anthropic API key", "secret", {}, "Without one there are no rodent checks, trap watch or reports."),
    ("vision.model", "AI", "Model for routine checks", "choice",
     {"choices": [["claude-haiku-5-5", "Haiku 5.5 (cheapest; missed rodents in our tests)"], ["claude-sonnet-5-5", "Sonnet 5.5 (recommended)"],
                  ["claude-opus-5-5", "Opus 5.5 (about twice the cost)"]], "default": "claude-sonnet-5-5"},
     "Runs on every motion event, so this choice sets most of the bill."),
    ("vision.track_model", "AI", "Model for trap tracking and debriefs", "choice",
     {"choices": [["claude-sonnet-5-5", "Sonnet 5.5 (missed the catch in our test)"], ["claude-opus-5-5", "Opus 5.5 (recommended)"]],
      "default": "claude-opus-5-5"}, "Runs a few times a night at most."),
    ("vision.max_usd_per_day", "AI", "Daily AI limit", "num", {"min": 0.5, "max": 25, "step": 0.5, "unit": "$", "default": 1.0},
     "When reached, motion alerts go out without the rodent check until midnight."),
    ("vision.month_budget", "AI", "Monthly AI budget", "num", {"min": 1, "max": 2000, "unit": "$", "nullable": True, "default": None},
     "For the meter only: nothing stops when it is passed. The daily limit is what stops spending."),
    ("vision.boost_today", "AI", "Raise the limit for today only", "num", {"min": 0, "max": 50, "step": 0.5, "unit": "$", "nullable": True, "default": None},
     "Back to the daily limit at midnight."),
    ("vision.trap_watch", "AI", "Trap watch", "bool", {"default": True}, "Checks the traps whenever the still scene changes."),
    ("vision.trap_tracking", "AI", "Trap tracking", "bool", {"default": True}, "Follows each trap through the footage after a snap or a service visit (the costly look)."),
    ("vision.snap", "AI", "Listen for snaps", "bool", {"default": True}, ""),
    ("storage.retain_days", "Storage", "Keep recordings for", "num", {"min": 1, "max": 365, "unit": "days", "default": 7},
     "Older footage is deleted. Mission reports and play-by-plays are kept regardless."),
    ("storage.max_gb", "Storage", "Recordings may use at most", "num", {"min": 1, "max": 4000, "unit": "GB", "nullable": True, "default": None},
     "Oldest footage goes first when over. Off means only the day limit applies."),
    ("storage.alert_free_gb", "Storage", "Warn me when the disk has less than", "num", {"min": 1, "max": 500, "unit": "GB free", "nullable": True, "default": 20},
     "One alert a day while it stays low."),
    ("mission.max_mb", "Storage", "Mission report size limit", "num", {"min": 20, "max": 5000, "unit": "MB", "default": 150},
     "Catches and close calls are saved first, then as many highlight clips as fit."),
    ("vision.snap_level", "Fine tuning", "Snap loudness needed", "num", {"min": 500, "max": 20000, "step": 100, "default": 2200}, "Higher hears less."),
    ("vision.snap_sharp", "Fine tuning", "Snap sharpness needed", "num", {"min": 0, "max": 1, "step": 0.01, "default": 0.08},
     "Doors score under 0.05, traps 0.17 and up."),
    ("vision.every", "Fine tuning", "Seconds between looks at ongoing motion", "num", {"min": 10, "max": 600, "unit": "s", "default": 30}, ""),
]
CAM_SETTINGS = [
    ("alerts", "Alerts", "{} alerts", "bool", {"default": True}, ""),
    ("motion_min", "Fine tuning", "{} motion size needed", "num", {"min": 5, "max": 2000, "unit": "px", "default": None},
     "Changed pixels (of 57,600) before it counts as motion. Higher ignores more."),
]


def setting_roots():
    return {"alerts": ALERTS, "vision": VISION, "storage": STORAGE, "mission": MISSION_CFG}


def setting_get(sid):
    root, key = sid.split(".", 1)
    if root == "cam":
        cid, key = key.split(".", 1)
        c = next((c for c in cams if c.id == cid), None)
        return None if c is None else (c.alerts if key == "alerts" else c.mcfg.get("min"))
    if sid == "vision.boost_today":
        b = VISION.get("boost") or {}
        usage_roll()
        return b.get("usd") if b.get("day") == usage["day"] else None
    d = setting_roots()[root]
    *path, last = key.split(".")
    for k in path:
        d = d.get(k) or {}
    return d.get(last, next((o.get("default") for i, _, _, _, o, _ in SETTINGS if i == sid), None))


def setting_put(sid, v):
    root, key = sid.split(".", 1)
    if root == "cam":
        cid, key = key.split(".", 1)
        c = next((c for c in cams if c.id == cid), None)
        if c is not None and key == "alerts":
            c.alerts = bool(v)
        elif c is not None and v is not None:
            c.mcfg["min"] = v
    elif sid == "vision.boost_today":
        usage_roll()
        VISION["boost"] = {"day": usage["day"], "usd": v} if v else None
    else:
        d = setting_roots()[root]
        *path, last = key.split(".")
        for k in path:
            if not isinstance(d.get(k), dict):
                d[k] = {}
            d = d[k]
        d[last] = v
        if sid == "vision.api_key":
            connect_ai()


def connect_ai():
    global vision_client
    vision_client = None
    if VISION.get("api_key") and VISION.get("enabled", True):
        try:
            import anthropic
            vision_client = anthropic.Anthropic(api_key=VISION["api_key"], timeout=40.0)
        except ImportError:
            log("vision: the anthropic package is not installed; rodent check disabled")


def setting_list():
    out = []
    rows = [(i, g, l, t, o, h) for i, g, l, t, o, h in SETTINGS]
    for c in cams:
        rows += [(f"cam.{c.id}.{k}", g, l.format(c.label), t, o, h) for k, g, l, t, o, h in CAM_SETTINGS]
    order = ["Alerts", "Notifications", "AI", "Storage", "Fine tuning"]
    rows.sort(key=lambda r: order.index(r[1]))      # stable: camera rows join the end of their group
    for sid, group, label, typ, opt, hlp in rows:
        v = setting_get(sid)
        if typ == "secret":          # never sent to the browser: only whether one is set
            out.append(dict(id=sid, group=group, label=label, type=typ, help=hlp, value=bool(v)))
            continue
        out.append(dict(opt, id=sid, group=group, label=label, type=typ, help=hlp,
                        value=opt.get("default") if v is None and not opt.get("nullable") and typ != "hours" else v))
    return out


def setting_check(row, v):
    """The value as it should be stored, or raises ValueError."""
    typ = row["type"]
    if typ in ("secret", "text"):
        if v is None or v == "":
            return ""
        if not isinstance(v, str) or len(v) > 300 or re.search(r"[\x00-\x1f]", v):
            raise ValueError("not valid text")
        v = v.strip()
        if row.get("url") and not re.match(r"https?://[\w.-]+(:\d+)?(/\S*)?$", v):
            raise ValueError("needs to be a web address starting with http")
        return v
    if typ == "bool":
        return bool(v)
    if typ == "choice":
        if v not in [c[0] for c in row["choices"]]:
            raise ValueError("not one of the choices")
        return v
    if typ == "hours":
        if v is None:
            return None
        if not (isinstance(v, list) and len(v) == 2 and all(isinstance(x, int) and 0 <= x <= 23 for x in v)):
            raise ValueError("needs two hours, 0-23")
        return v
    if v is None:
        if row.get("nullable"):
            return None
        raise ValueError("needs a number")
    if not isinstance(v, (int, float)) or isinstance(v, bool):
        raise ValueError("needs a number")
    v = v * row.get("scale", 1)
    lo, hi = row["min"] * row.get("scale", 1), row["max"] * row.get("scale", 1)
    if not lo <= v <= hi:
        raise ValueError(f"must be between {row['min']} and {row['max']}")
    return int(v) if float(v).is_integer() else round(v, 3)


def settings_save(changes):
    """Validate and apply {id: value}; remember them in settings.json. Returns error text or None."""
    rows = {r["id"]: r for r in setting_list()}
    clean = {}
    for sid, v in changes.items():
        if sid not in rows:
            return f"unknown setting {sid}"
        try:
            clean[sid] = setting_check(rows[sid], v)
        except ValueError as e:
            return f"{rows[sid]['label']}: {e}"
    saved = load_json(SETTINGS_FILE, {})
    for sid, v in clean.items():
        setting_put(sid, v)
        saved[sid] = VISION.get("boost") if sid == "vision.boost_today" else v
    save_json(SETTINGS_FILE, saved)
    secret = {r["id"] for r in rows.values() if r["type"] == "secret"}
    try:
        os.chmod(SETTINGS_FILE, 0o600)
    except OSError:
        pass
    log("settings changed: " + ", ".join(f"{k}=" + ("(hidden)" if k in secret else str(v)) for k, v in clean.items()))
    return None


def settings_apply():
    for sid, v in load_json(SETTINGS_FILE, {}).items():
        try:
            if sid == "vision.boost_today":
                VISION["boost"] = v
            else:
                setting_put(sid, v)
        except (KeyError, ValueError, AttributeError):
            pass
# what the vision checks have used: today (local day), since the last morning report, and a short history
usage = {"day": None, "checks": 0, "in": 0, "out": 0, "usd": 0.0, "warned": False,
         "report_day": None, "since": {"checks": 0, "usd": 0.0}, "history": {}}
PRICES = {"claude-haiku-5-5": (0.10, 0.50), "claude-sonnet-5-5": (2.0, 10.0),
          "claude-opus-5-5": (4.0, 20.0)}   # USD per million tokens (input, output)


def local(now=None):
    return time.gmtime((now or time.time()) + ALERTS.get("utc_offset", 0) * 3600)


def save_usage():
    try:
        tmp = USAGE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(usage, f)
        os.replace(tmp, USAGE)
    except OSError as e:
        log(f"usage save failed: {e}")


def usage_roll():
    day = time.strftime("%Y-%m-%d", local())
    if usage["day"] != day:
        if usage["day"]:
            usage["history"][usage["day"]] = {"checks": usage["checks"], "usd": round(usage["usd"], 4)}
            for k in sorted(usage["history"])[:-62]:
                del usage["history"][k]
        usage.update(day=day, checks=0, usd=0.0, warned=False)
        usage["in"] = usage["out"] = 0
procs = set()       # running ffmpeg children, so shutdown can let them finish their files
events = []          # [{id, cam, t0, t1, peak}] ; t1 None while ongoing
last_sweep = -1e9


# ---------------------------------------------------------------- persistence
def load():
    global cams, events, ALERTS, VISION, ADMIN, vision_client
    cfg = json.load(open(CFG))
    ALERTS = cfg.get("alerts") or {}
    ADMIN = cfg.get("admin") or {}
    STORAGE.clear()
    STORAGE.update(cfg.get("storage") or {})
    MISSION_CFG.clear()
    MISSION_CFG.update(cfg.get("mission") or {})
    VISION = cfg.get("vision") or {}
    connect_ai()
    try:
        usage.update(json.load(open(USAGE)))
    except (OSError, ValueError):
        pass
    try:
        st = json.load(open(STATE))
    except (OSError, ValueError):
        st = {}
    cams = [Cam(c, st.get(c["id"], {})) for c in cfg["cameras"]]
    PAUSE.update(load_json(PAUSEFILE, {}))
    settings_apply()
    try:
        events = [e for e in json.load(open(EVENTS)) if e.get("t1")]
    except (OSError, ValueError):
        events = []


def save_state():
    try:
        with open(STATE, "w") as f:
            json.dump({c.id: {"ip": c.ip, "online": c.online, "since": c.since} for c in cams}, f)
    except OSError as e:
        log(f"state save failed: {e}")


def save_events():
    try:
        tmp = EVENTS + ".tmp"
        with open(tmp, "w") as f:
            json.dump(events, f, separators=(",", ":"))
        os.replace(tmp, EVENTS)
    except OSError as e:
        log(f"events save failed: {e}")


# ------------------------------------------------------------ finding cameras
def arp_table():
    table = {}
    with open("/proc/net/arp") as f:
        next(f)
        for line in f:
            p = line.split()
            if len(p) >= 4 and p[2] != "0x0":
                table[p[3].lower()] = p[0]
    return table


async def tcp_ms(ip, port=554, timeout=1.5):
    """Connect time in ms, or 0 if unreachable."""
    try:
        t = time.monotonic()
        _, w = await asyncio.wait_for(asyncio.open_connection(ip, port), timeout)
        w.close()
        return (time.monotonic() - t) * 1000 or 0.01
    except (OSError, asyncio.TimeoutError):
        return 0


async def locate(cam):
    """(ip, rtt_ms) for the camera's MAC, or (None, None)."""
    global last_sweep
    if cam.ip:
        ms = await tcp_ms(cam.ip)
        if ms and arp_table().get(cam.mac) == cam.ip:
            return cam.ip, ms
    if time.monotonic() - last_sweep >= SWEEP_EVERY:
        last_sweep = time.monotonic()
        # a connect attempt to every address makes the kernel ARP for it
        await asyncio.gather(*(tcp_ms(f"{SUBNET}.{i}", 554, 1.0) for i in range(1, 255)))
    ip = arp_table().get(cam.mac)
    if ip:
        ms = await tcp_ms(ip)
        if ms:
            return ip, ms
    return None, None


# -------------------------------------------------------------------- go2rtc
def streams():
    """name -> source URL for every camera whose address is known."""
    out = {}
    for c in cams:
        if c.ip:
            out[c.id] = c.src.format(ip=c.ip)
            if c.sub:
                out[c.id + "_sub"] = c.sub.format(ip=c.ip)
    return out


def nocred(u):
    return re.sub(r"//[^@/]*@", "//", u or "")


def sync_go2rtc():
    want = streams()
    text = "streams:\n" + "".join(f"  {n}:\n    - {u}\n" for n, u in want.items())
    try:
        if open(YAML).read() != text:
            raise OSError
    except OSError:
        try:
            with open(YAML, "w") as f:
                f.write(text)
            log("go2rtc.yaml rewritten")
        except OSError as e:
            log(f"go2rtc.yaml write failed: {e}")
    try:
        with urllib.request.urlopen(f"{GO2RTC}/api/streams", timeout=4) as r:
            have = json.load(r)
    except Exception as e:
        log(f"go2rtc API unreachable: {e}")
        return
    for name, url in want.items():
        prods = (have.get(name) or {}).get("producers") or []
        # go2rtc masks credentials in its API, so compare without them
        if not prods or nocred(prods[0].get("url")) != nocred(url):
            q = urllib.parse.urlencode({"name": name, "src": url})
            try:
                urllib.request.urlopen(
                    urllib.request.Request(f"{GO2RTC}/api/streams?{q}", method="PUT"), timeout=4
                ).close()
                log(f"go2rtc stream '{name}' -> {nocred(url)}")
            except Exception as e:
                log(f"go2rtc retarget of '{name}' failed: {e}")


async def watch(cam):
    while True:
        try:
            ip, ms = await locate(cam)
            if ip:
                moved = ip != cam.ip
                if moved:
                    log(f"{cam.id}: camera moved {cam.ip} -> {ip}")
                elif not cam.online:
                    log(f"{cam.id}: online at {ip}")
                if not cam.online and cam.was_online is not True:
                    cam.since = time.time()
                changed = moved or not cam.online
                cam.ip, cam.online, cam.rtt, cam.was_online = ip, True, ms, None
                sync_go2rtc()
                if changed:
                    save_state()
            else:
                if cam.online or not cam.announced:
                    log(f"{cam.id}: offline (MAC {cam.mac} not on LAN; last {cam.ip})")
                if cam.online or cam.was_online is True:
                    cam.since = time.time()
                was = cam.online
                cam.online, cam.rtt, cam.was_online = False, None, None
                if was or not cam.announced:
                    save_state()
            cam.announced = True
        except Exception as e:
            log(f"{cam.id}: watch error {e!r}")
        await asyncio.sleep(CHECK)


# ----------------------------------------------------------------- recording
async def record(cam):
    args = ["ffmpeg", "-nostdin", "-loglevel", "error", "-rtsp_transport", "tcp",
            "-use_wallclock_as_timestamps", "1", "-i", f"{RTSP_LOCAL}/{cam.id}",
            "-map", "0:v:0", "-map", "0:a:0?", "-c:v", "copy", "-c:a", "aac", "-b:a", "32k",
            "-af", "aresample=async=1",
            "-f", "segment", "-segment_time", str(SEGMENT), "-segment_atclocktime", "1",
            "-reset_timestamps", "1", "-strftime", "1", "-movflags", "+faststart",
            f"{REC}/{cam.id}-%Y%m%d-%H%M%S.mp4"]
    while True:
        if not cam.online or halted():
            await asyncio.sleep(5)
            continue
        t = time.monotonic()
        p = await asyncio.create_subprocess_exec(
            *args, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        procs.add(p)
        guard = asyncio.ensure_future(unstick(cam, p))
        err = (await p.stderr.read())[-300:].decode("utf8", "replace").strip()
        await p.wait()
        guard.cancel()
        procs.discard(p)
        if time.monotonic() - t > 60 or cam.online:
            log(f"{cam.id}: recorder exited ({p.returncode}) {err.splitlines()[-1] if err else ''}")
        await asyncio.sleep(8)


async def unstick(cam, p):
    """A recorder can stay alive yet stop writing (seen after the camera's stream reconnected
    with broken timestamps: an hour of video piled up in memory). Restart it when the newest
    file stops growing."""
    await asyncio.sleep(90)
    stale = 0
    while p.returncode is None:
        stale = 0 if recording(cam) or not cam.online else stale + 1
        if stale >= 3:
            log(f"{cam.id}: recorder stalled, restarting it")
            try:
                p.terminate()      # lets ffmpeg finish the file it has
            except ProcessLookupError:
                pass
            return
        await asyncio.sleep(20)


async def memguard():
    """ffmpeg can hoard frames without limit when a camera's timestamps jump (one reader was
    found holding 2.4 GB). Stop any child that grows past 400 MB; its loop starts a fresh one."""
    while True:
        await asyncio.sleep(30)
        for p in list(procs):
            try:
                with open(f"/proc/{p.pid}/statm") as f:
                    mb = int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") >> 20
            except (OSError, ValueError, IndexError):
                continue
            if mb > 400 and p.returncode is None:
                log(f"ffmpeg {p.pid} is holding {mb} MB; restarting it")
                try:
                    p.terminate()
                except ProcessLookupError:
                    pass


def recording(cam):
    try:
        newest = max(e.stat().st_mtime for e in os.scandir(REC)
                     if e.name.startswith(cam.id + "-") and e.name.endswith(".mp4"))
        return time.time() - newest < 45
    except (OSError, ValueError):
        return False


# -------------------------------------------------------------------- motion
def fetch_thumb(cam, name, quiet=False):
    """Save a JPEG of the camera's current view as thumbs/<name>.jpg."""
    try:
        os.makedirs(THUMBS, exist_ok=True)
        src = cam.id + ("_sub" if cam.sub else "")
        with urllib.request.urlopen(f"{GO2RTC}/api/frame.jpeg?src={src}", timeout=12) as r:
            data = r.read()
        if data[:2] == b"\xff\xd8":
            tmp = os.path.join(THUMBS, name + ".tmp")
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, os.path.join(THUMBS, name + ".jpg"))
    except Exception as e:
        if not quiet:
            log(f"{cam.id}: thumbnail failed: {e}")


def alert_hours_ok(now):
    h = ALERTS.get("hours")
    if not h:
        return True
    hour = time.gmtime(now + ALERTS.get("utc_offset", 0) * 3600).tm_hour
    a, b = h
    return a <= hour < b if a <= b else hour >= a or hour < b


# Paused: recording and the motion log carry on; no AI checks and no alerts (the morning
# report still goes out, and says so). Resuming recalibrates the traps from the footage.
PAUSEFILE = os.path.join(APP, "pause.json")
PAUSE = {}          # {"since": t, "until": t or 0 for "until resumed"}


def paused():
    return bool(PAUSE.get("since"))


def halted():
    """Paused, and recording, motion and listening are stopped too."""
    return paused() and bool(PAUSE.get("halt"))


def set_pause(minutes, halt=False):
    now = time.time()
    PAUSE.update(since=PAUSE.get("since") or round(now, 1), until=round(now + minutes * 60, 1) if minutes else 0,
                 halt=bool(halt))
    save_json(PAUSEFILE, PAUSE)
    if halt:
        log("halted: recording, motion, listening, checks and alerts are all stopped")
        for p in list(procs):       # SIGTERM lets each recorder close its file properly
            try:
                p.terminate()
            except ProcessLookupError:
                pass
    else:
        log("paused " + (f"for {int(minutes)} min" if minutes else "until resumed")
            + ": no checks or alerts; still recording")


def resume():
    if not paused():
        return
    since, now = PAUSE["since"], time.time()
    PAUSE.clear()
    save_json(PAUSEFILE, PAUSE)
    log(f"resumed after {int((now - since) / 60)} min; the traps are recalibrated once the view is quiet")
    cur = load_json(MISSION, {})
    if cur.get("n") and not cur.get("start"):       # first resume after a mission: the next one starts here
        save_json(MISSION, dict(cur, start=round(now, 1)))
    for c in cams:      # treat the pause as one long service visit
        if c.online:
            c.service_t0, c.service_seen = since, now


def multipart(fields, files=()):
    """(body, content type) for a form post; files are (field, filename, bytes)."""
    bnd = "rattrap" + os.urandom(8).hex()
    body = b"".join(f'--{bnd}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode()
                    for k, v in fields.items())
    for field, name, data in files:
        body += (f'--{bnd}\r\nContent-Disposition: form-data; name="{field}"; filename="{name}"\r\n'
                 f'Content-Type: image/jpeg\r\n\r\n').encode() + data + b"\r\n"
    return body + f"--{bnd}--\r\n".encode(), f"multipart/form-data; boundary={bnd}"


def via_pushover(c, title, message, link, img, priority, t0):
    fields = {"token": c["token"], "user": c["user"], "title": title, "message": message,
              "timestamp": str(int(t0)), "priority": str(priority)}
    if link:
        fields["url"], fields["url_title"] = link, "Replay in RATTRAP"
    body, ctype = multipart(fields, [("attachment", "motion.jpg", img)] if img else [])
    req = urllib.request.Request("https://api.pushover.net/1/messages.json", data=body, headers={"Content-Type": ctype})
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.load(r).get("status") == 1


def via_ntfy(c, title, message, link, img, priority, t0):
    """ntfy.sh or a self-hosted ntfy server: free, no account needed, the topic name is the secret."""
    enc = lambda v: "=?UTF-8?B?" + base64.b64encode(v.encode()).decode() + "?="     # headers are ASCII only
    head = {"Title": enc(title), "Priority": str({-2: 1, -1: 2, 0: 3, 1: 4, 2: 5}.get(priority, 3)), "Tags": "rat"}
    if link:
        head["Click"] = link
    if c.get("token"):
        head["Authorization"] = "Bearer " + c["token"]
    if img:
        head["Message"], head["Filename"] = enc(message), "rattrap.jpg"
    url = (c.get("url") or "https://ntfy.sh").rstrip("/") + "/" + urllib.parse.quote(c["topic"], safe="")
    req = urllib.request.Request(url, data=img or message.encode(), headers=head, method="POST")
    with urllib.request.urlopen(req, timeout=15) as r:
        return r.status == 200


def via_telegram(c, title, message, link, img, priority, t0):
    text = f"{title}\n{message}" + (f"\n{link}" if link else "")
    base = (c.get("api") or "https://api.telegram.org").rstrip("/") + "/bot" + c["token"]
    fields = {"chat_id": c["chat"], "disable_notification": "true" if priority < 0 else "false"}
    if img:
        body, ctype = multipart(dict(fields, caption=text[:1000]), [("photo", "rattrap.jpg", img)])
        req = urllib.request.Request(base + "/sendPhoto", data=body, headers={"Content-Type": ctype})
    else:
        body, ctype = multipart(dict(fields, text=text[:4000]))
        req = urllib.request.Request(base + "/sendMessage", data=body, headers={"Content-Type": ctype})
    with urllib.request.urlopen(req, timeout=20) as r:
        return bool(json.load(r).get("ok"))


# name -> (sender, the fields it cannot work without)
CHANNELS = {"pushover": (via_pushover, ("token", "user")), "ntfy": (via_ntfy, ("topic",)),
            "telegram": (via_telegram, ("token", "chat"))}


def channels_ready():
    return [n for n, (_, need) in CHANNELS.items()
            if all((ALERTS.get(n) or {}).get(k) for k in need) and (ALERTS.get(n) or {}).get("enabled", True)]


def send_alert(cam, ev, test=False, title=None, message=None, priority=None, force=False, results=None):
    """Push one alert through every notification service that is set up, with the event's still
    attached if it exists. True if at least one took it."""
    if paused() and not (test or force):
        return False
    ready = channels_ready()
    if not ready:
        return False
    t0 = ev["t0"]
    base = (ALERTS.get("url") or "").rstrip("/")
    title = title or "RATTRAP" + (" test" if test else "")
    message = message or ("Test alert from " if test else "Motion on ") + cam.label
    priority = ALERTS.get("priority", 0) if priority is None else priority
    link = f"{base}/#cam={cam.id}&t={int(t0 * 1000)}" if base else ""
    img = None
    for name in (ev["id"], "latest-" + cam.id):
        try:
            img = open(os.path.join(THUMBS, name + ".jpg"), "rb").read()
            break
        except OSError:
            continue
    sent = []
    for n in ready:
        try:
            ok = CHANNELS[n][0](ALERTS[n], title, message, link, img, priority, t0)
        except Exception as e:
            detail = e.read().decode("utf8", "replace")[:200] if hasattr(e, "read") else str(e)[:200]
            log(f"{cam.id}: {n} alert failed: {detail}")
            ok = False
        if results is not None:
            results[n] = ok
        if ok:
            sent.append(n)
    log(f"{cam.id}: alert sent ({', '.join(sent)})" if sent else f"{cam.id}: alert not delivered")
    return bool(sent)


# --------------------------------------------------------------------- intel
FW, FH = 1280, 720      # the frame size the vision model sees; trap boxes are fractions of it
TRAP_CM = {"snap": 14, "cage": 35, "tube": 30, "bait_station": 20, "glue": 25}
arch_lock = threading.Lock()


def load_json(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def save_json(path, obj):
    try:
        tmp = path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(obj, f, separators=(",", ":"))
        os.replace(tmp, path)
    except OSError as e:
        log(f"save {os.path.basename(path)} failed: {e}")


def traps():
    return load_json(TRAPS, {"traps": []}).get("traps", [])


def traps_for(cam_id):
    return [t for t in traps() if cam_id in t.get("views", {})]


def trap_text(cam_id):
    """The traps in one camera's view, described for the vision model (pixel boxes on its frames)."""
    out = []
    for t in traps_for(cam_id):
        x0, y0, x1, y1 = t["views"][cam_id]
        out.append(f"{t['id']}: {t.get('name', 'trap')}"
                   + (f" ({t['status']})" if t.get("status") else "")
                   + (f" [bait: {t['bait']}]" if t.get("bait") else "")
                   + f" at x {int(x0 * FW)}-{int(x1 * FW)}, y {int(y0 * FH)}-{int(y1 * FH)}")
    return ("Traps in this view (pixel boxes on these %dx%d frames): " % (FW, FH) + "; ".join(out) + ". ") if out else ""


CELL = 20    # the frame is split into 20-pixel cells to find where movement is densest


def moved(cur, prev, px, bg=None, bg_px=0):
    """Indexes of the pixels that changed since the last frame and, given the running average
    of the picture, are also unlike that average."""
    idx = [i for i, (a, b) in enumerate(zip(cur, prev)) if a - b > px or b - a > px]
    if bg is not None:
        idx = [i for i in idx if abs(cur[i] - bg[i]) > bg_px]
    return idx


def blend(avg, cur, a):
    """Running average of the frames: avg moved a fraction a of the way to cur."""
    return list(cur) if avg is None else [b + a * (c - b) for b, c in zip(avg, cur)]


def centroid(cur, prev, px, idx=None):
    """Where in the frame the movement is, as 0-1 fractions: the centre of the densest patch
    of changed pixels. (The centre of every changed pixel wanders with sensor noise; on real
    visits it put the rat in the middle of the floor while it ran along the seat top.)"""
    gw, gh = MW // CELL, MH // CELL
    cells = [0] * (gw * gh)
    pts = []
    for i in (moved(cur, prev, px) if idx is None else idx):
        x, y = i % MW, i // MW
        cells[min(gh - 1, y // CELL) * gw + x // CELL] += 1
        pts.append((x, y))
    if not pts:
        return None
    best = max(range(len(cells)), key=cells.__getitem__)
    if cells[best] < 6:
        return None
    bx, by = (best % gw) * CELL + CELL / 2, (best // gw) * CELL + CELL / 2
    near = [(x, y) for x, y in pts if abs(x - bx) <= CELL * 1.5 and abs(y - by) <= CELL * 1.5]
    return (round(sum(x for x, _ in near) / len(near) / MW, 3),
            round(sum(y for _, y in near) / len(near) / MH, 3))


def archive(ev):
    """Keep a rodent visit or trap change in the long-term list, and refresh the INTEL numbers."""
    with arch_lock:
        arch = load_json(SIGHTINGS, [])
        arch = [e for e in arch if e["id"] != ev["id"]] + [dict(ev)]
        save_json(SIGHTINGS, arch[-5000:])
    build_intel()


def box_dist(pt, box):
    """Distance from a track point to a trap box, in units where the frame is 16 x 9."""
    x, y = pt[0] * 16, pt[1] * 9
    dx = max(box[0] * 16 - x, 0, x - box[2] * 16)
    dy = max(box[1] * 9 - y, 0, y - box[3] * 9)
    return (dx * dx + dy * dy) ** 0.5


def clusters(points, cell=0.18):
    """Group nearby points: [{x, y, n}] biggest first."""
    g = {}
    for x, y in points:
        g.setdefault((int(x / cell), int(y / cell)), []).append((x, y))
    out = [{"x": round(sum(p[0] for p in v) / len(v), 3), "y": round(sum(p[1] for p in v) / len(v), 3), "n": len(v)}
           for v in g.values()]
    return sorted(out, key=lambda c: -c["n"])


def intel_stats(arch, since):
    evs = [e for e in arch if e["t0"] >= since]
    visits = [e for e in evs if e.get("rat") and e.get("kind") != "trap"]
    changes = [e for e in evs if e.get("kind") == "trap"]
    hours = [0] * 24
    for e in visits:
        hours[local(e["t0"]).tm_hour] += 1
    st = {"visits": len(visits), "caught": sum(1 for e in changes if e.get("caught")),
          "hours": hours, "peak_hour": hours.index(max(hours)) if visits else None,
          "max_at_once": max([e.get("ai", {}).get("n") or 1 for e in visits], default=0),
          "traps": [], "entries": {}}
    for t in traps():
        passes = touched = 0
        closest = None
        long_side = None
        for e in visits:
            box = t["views"].get(e["cam"])
            if not box:
                continue
            long_side = max((box[2] - box[0]) * 16, (box[3] - box[1]) * 9)
            ai = e.get("ai", {})
            hit = ai.get("trap") == t["id"] and ai.get("act") in ("sniffing", "feeding", "entering_trap", "in_trap")
            d = min((box_dist(p[1:], box) for p in e.get("track", [])), default=None)
            if d is not None and (closest is None or d / long_side < closest):
                closest = d / long_side
            if hit or (d is not None and d <= min(long_side / 2, 1.5)):   # within half a trap length, at most a tenth of the view
                passes += 1
            touched += 1 if hit else 0
        caught = sum(1 for e in changes if e.get("caught") and e.get("ai", {}).get("trap") == t["id"])
        bait = sum(1 for e in changes if e.get("ai", {}).get("subject") == "bait_changed" and e["ai"].get("trap") == t["id"])
        sprung = sum(1 for e in changes if e.get("ai", {}).get("subject") == "trap_sprung_empty"
                     and e["ai"].get("conf") != "low" and e["ai"].get("trap") == t["id"])
        cm = t.get("cm") or TRAP_CM.get(t.get("type"))
        if caught:
            res, tone = f"{caught} CAUGHT", "ok"
        elif bait:
            res, tone = f"bait taken x{bait}", "warn"
        elif sprung:
            res, tone = f"sprung empty x{sprung}", "warn"
        elif touched:
            res, tone = "visited, no catch", "warn"
        elif passes:
            res, tone = "passed by", "bad"
        elif visits and closest is not None:
            res, tone = "off the route", "bad"
        elif visits:
            res, tone = "never visited", "bad"
        else:
            res, tone = "no data yet", "mut"
        st["traps"].append({"id": t["id"], "name": t.get("name", "trap"), "cams": sorted(t["views"]),
                            "status": t.get("status"), "since": t.get("since"), "bait": t.get("bait"),
                            "baited_at": t.get("baited_at"), "product": (t.get("product") or {}).get("name"),
                            "passes": passes, "touched": touched,
                            "closest_cm": None if closest is None or not cm else int(round(closest * cm / 5.0) * 5),
                            "result": res, "tone": tone})
    st["traps"].sort(key=lambda r: (-r["passes"], r["id"]))
    for c in cams:
        tr = [e["track"] for e in visits if e["cam"] == c.id and len(e.get("track", [])) >= 3]
        st["entries"][c.id] = {"in": clusters([t[0][1:] for t in tr])[:2], "out": clusters([t[-1][1:] for t in tr])[:2]}
    return st


def kills(arch, now):
    """The catches, each with the hunt that led to it, and what has been seen since the last."""
    seen = sorted((e["t0"], e["cam"], e.get("active") or 0) for e in arch
                  if e.get("rat") and e.get("kind") != "trap")
    sights = [t for t, _, _ in seen]
    names = {t["id"]: t.get("name", "trap") for t in traps()}
    out, prev = [], 0.0
    baits = {t["id"]: t.get("bait") for t in traps()}
    for e in sorted((e for e in arch if e.get("caught")), key=lambda e: e["t0"]):
        before = [t for t in sights if prev < t <= e["t0"]]
        trap = (e.get("ai") or {}).get("trap")
        out.append({"id": e["id"], "cam": e["cam"], "t": e["t0"], "trap": trap, "trap_name": names.get(trap),
                    "desc": (e.get("ai") or {}).get("desc", ""), "sightings_before": len(before),
                    "bait": (e.get("ai") or {}).get("bait") or baits.get(trap),
                    "first_seen": before[0] if before else None})
        prev = e["t0"]
    # sightings after the last catch: is there another one?
    # (a body in view keeps tripping brief "sightings" on its own camera: those have under
    # three seconds of movement, where every live visit measured so far had more)
    cs = [e for e in arch if e.get("caught")]
    since = [e["t0"] for e in sorted((e for e in arch if e.get("rat") and e.get("kind") != "trap"), key=lambda e: e["t0"])
             if e["t0"] > prev + 60 and not is_body(e, cs)] if out else []
    return {"catches": out, "since": {"sightings": len(since), "last": since[-1] if since else None}}


def build_intel():
    now = time.time()
    arch = load_json(SIGHTINGS, [])
    out = {"generated": now, "utc_offset": ALERTS.get("utc_offset", 0),
           "traps": traps(), "advice": load_json(ADVICE, None), "kills": kills(arch, now),
           "stats": {"1": intel_stats(arch, now - 86400), "7": intel_stats(arch, now - 7 * 86400),
                     "all": intel_stats(arch, 0)},
           "visits": [{"id": e["id"], "cam": e["cam"], "t0": e["t0"], "t1": e.get("t1"),
                       "kind": e.get("kind", "motion"), "caught": bool(e.get("caught")),
                       "ai": e.get("ai"), "track": e.get("track", [])}
                      for e in arch if e.get("rat") or e.get("kind") == "trap"][-600:]}
    save_json(INTEL, out)
    return out


# ------------------------------------------------------------- vision check
VERDICT_SCHEMA = {
    "type": "object",
    "properties": {
        "subject": {"type": "string", "enum": ["rodent", "person", "pet", "other_animal",
                                               "light_or_shadow", "nothing", "unclear"]},
        "rodent": {"type": "boolean"},
        "confidence": {"type": "string", "enum": ["low", "medium", "high"]},
        "best_frame": {"type": "integer", "enum": [1, 2, 3]},
        "count": {"type": "integer", "enum": [0, 1, 2, 3, 4, 5]},
        "animal": {"type": "string", "enum": ["rat", "mouse", "unknown", "none"]},
        "behavior": {"type": "string", "enum": ["passing", "sniffing", "feeding", "entering_trap",
                                                "in_trap", "avoiding", "none"]},
        "near_trap": {"type": "string"},
        "description": {"type": "string"},
    },
    "required": ["subject", "rodent", "confidence", "best_frame", "count", "animal", "behavior",
                 "near_trap", "description"],
    "additionalProperties": False,
}
VISION_PROMPT = (
    "These are consecutive frames, taken over about three seconds starting the moment motion "
    "was detected, from a fixed security camera that watches rodent traps. An animal may be "
    "in only one of them, small, partly hidden or blurred by movement. Decide whether a live rat or mouse "
    "is actually visible in any frame. Traps, bait, bait cards, debris, stains and shadows "
    "are not rodents; an empty trap is `nothing`. Set `rodent` true only if you can point to "
    "the animal itself. `subject` is whatever most likely caused the motion. `best_frame` is "
    "the number of the frame that shows the subject most clearly (1 if none does). If a rodent is "
    "visible: `count` is how many, `animal` rat or mouse by size, `behavior` what it is doing "
    "relative to the traps, `near_trap` the letter of the trap it is closest to or `none`. "
    "Otherwise use 0, `none`, `none`, `none`. `description`: "
    "under 15 words, what is in view and where the animal is, if any.")


def vision_budget_ok():
    """True while today's checks are under both daily limits (count and estimated dollars).
    The first time a limit is hit, says so once; checks resume at local midnight."""
    if paused():
        return False
    usage_roll()
    cap = VISION.get("max_usd_per_day", 1.0)
    boost = VISION.get("boost") or {}       # {"day": "YYYY-MM-DD", "usd": N}: a higher limit for one day only
    if boost.get("day") == usage["day"]:
        cap = max(cap, boost.get("usd", 0))
    ok = usage["checks"] < VISION.get("max_per_day", 200) * max(1, cap / VISION.get("max_usd_per_day", 1.0)) and usage["usd"] < cap
    if not ok and not usage["warned"]:
        usage["warned"] = True
        save_usage()
        log(f"vision: daily limit reached ({usage['checks']} checks, ${usage['usd']:.2f})")
        if cams:
            asyncio.get_running_loop().run_in_executor(
                None, lambda: send_alert(
                    cams[0], {"id": "latest-" + cams[0].id, "t0": time.time()},
                    title="RATTRAP: AI check limit reached",
                    message=(f"{usage['checks']} checks, about ${usage['usd']:.2f} today. Until midnight "
                             "motion alerts are sent without the rodent check.")))
    return ok


def jpeg_filter(data, vf, fmt=("-q:v", "4", "-f", "mjpeg")):
    return subprocess.run(["ffmpeg", "-nostdin", "-loglevel", "error", "-f", "mjpeg", "-i", "pipe:0",
                           "-vf", vf, "-frames:v", "1", *fmt, "pipe:1"],
                          input=data, capture_output=True, timeout=20).stdout


def grab_both(cam, width=1280):
    """One frame of the main stream: (scaled down so a check costs fewer tokens, full size)."""
    with urllib.request.urlopen(f"{GO2RTC}/api/frame.jpeg?src={cam.id}", timeout=12) as r:
        data = r.read()
    if data[:2] != b"\xff\xd8":
        raise ValueError("no frame")
    out = jpeg_filter(data, f"scale={width}:-2")
    return (out if out[:2] == b"\xff\xd8" else data), data


def grab_frame(cam, width=1280):
    return grab_both(cam, width)[0]


def closeup(before, after, full, mask=()):
    """The part of the scene that changed most, enlarged 2x from the full-size frame, or None.
    A catch at the edge of the view is a few dozen pixels in the scaled frame."""
    try:
        gray = [bytearray(jpeg_filter(j, f"scale={MW}:{MH}:flags=area,format=gray", ("-f", "rawvideo")))
                for j in (before, after)]
        if len(gray[0]) != MW * MH or len(gray[1]) != MW * MH:
            return None
        for g in gray:
            for x0, y0, x1, y1 in mask:
                for row in range(int(y0 * MH), min(MH, int(y1 * MH + 0.999))):
                    a, b = row * MW + int(x0 * MW), row * MW + min(MW, int(x1 * MW + 0.999))
                    g[a:b] = bytes(b - a)
        pos = centroid(gray[1], gray[0], MOTION["px"])
        if not pos:
            return None
        x, y = min(0.5, max(0.0, pos[0] - 0.25)), min(0.5, max(0.0, pos[1] - 0.25))
        out = jpeg_filter(full, f"crop=iw/2:ih/2:iw*{x:.3f}:ih*{y:.3f},scale={FW}:-2")
        return out if out[:2] == b"\xff\xd8" else None
    except Exception:
        return None


def ask(frames, prompt, schema, model=None, effort=None):
    """One vision call: frames + question -> dict matching schema. Counts what it used."""
    content = [{"type": "image", "source": {"type": "base64", "media_type": "image/jpeg",
                                            "data": base64.standard_b64encode(f).decode()}}
               for f in frames]
    content.append({"type": "text", "text": prompt})
    model = model or VISION.get("model", "claude-sonnet-5-5")
    r = vision_client.messages.create(
        model=model, max_tokens=4000,
        output_config={"effort": effort or VISION.get("effort", "low"),
                       "format": {"type": "json_schema", "schema": schema}},
        messages=[{"role": "user", "content": content}])
    pin, pout = PRICES.get(model) or VISION.get("price") or PRICES["claude-sonnet-5-5"]
    cost = (r.usage.input_tokens * pin + r.usage.output_tokens * pout) / 1e6
    usage_roll()
    usage["checks"] += 1
    usage["in"] += r.usage.input_tokens
    usage["out"] += r.usage.output_tokens
    usage["usd"] = round(usage["usd"] + cost, 5)
    usage["since"]["checks"] += 1
    usage["since"]["usd"] = round(usage["since"]["usd"] + cost, 5)
    save_usage()
    if r.stop_reason != "end_turn":
        raise RuntimeError(f"stopped: {r.stop_reason}")
    return json.loads(next(b.text for b in r.content if b.type == "text"))


CORRECTIONS = os.path.join(APP, "corrections.json")   # verdicts the owner has put right


def lessons(cam_id):
    """What the owner has corrected in this view, in words for the vision model."""
    got = [c for c in load_json(CORRECTIONS, []) if c["cam"] == cam_id and c.get("note")][-6:]
    if not got:
        return ""
    return ("The owner of these cameras has put right earlier mistakes in this view; do not repeat them. "
            + " ".join(f'({i + 1}) Reported as "{c["was"][:110]}" but really: {c["note"][:110]}.'
                       for i, c in enumerate(got)) + " ")


def reviewable():
    """Recent verdicts an admin might want to put right: what was flagged in the last week,
    then what the checks passed over in the last day."""
    now = time.time()
    out = []
    for e in reversed(events):
        ai = e.get("ai")
        if not ai or e.get("kind") == "sound" or e["t0"] < now - 7 * 86400:
            continue
        flag = bool(e.get("rat") or e.get("caught") or e.get("kind") == "trap" or ai.get("corrected"))
        if not flag and e["t0"] < now - 86400:
            continue
        if sum(1 for x in out if x["flag"] == flag) >= 30:
            continue
        out.append({"id": e["id"], "cam": e["cam"], "t": e["t0"], "kind": e.get("kind", "motion"), "flag": flag,
                    "subject": ai.get("subject"), "conf": ai.get("conf"), "desc": ai.get("desc", ""),
                    "rat": bool(e.get("rat")), "caught": bool(e.get("caught")), "corrected": bool(ai.get("corrected"))})
    return out


def correct(e, to, note):
    """Put one verdict right, everywhere it counts, and keep the lesson for the model."""
    ai = e.get("ai") or {}
    was = f"{ai.get('subject', 'nothing')}: {ai.get('desc', '')}"[:200]
    cam = next((c for c in cams if c.id == e["cam"]), None)
    if to == "nothing":
        e.pop("rat", None)
        e.pop("caught", None)
        e["ai"] = {"subject": "no_change" if e.get("kind") == "trap" else "nothing", "rodent": False, "conf": "high",
                   "desc": ("Corrected: " + (note or "not a rodent"))[:160], "corrected": True,
                   **({"trap": ai["trap"]} if ai.get("trap") else {})}
        with arch_lock:
            arch = [x for x in load_json(SIGHTINGS, []) if x["id"] != e["id"]]
            save_json(SIGHTINGS, arch)
        if cam:      # a catch that was not one must not leave the camera thinking a body is in view
            cam.caught_at = max([x["t0"] for x in arch if x.get("caught") and x["cam"] == cam.id
                                 and "cleared" not in x] or [0.0])
    else:
        e["rat"] = True
        e["ai"] = {"subject": "rodent", "rodent": True, "conf": "high", "n": 1, "animal": "rodent", "act": "passing",
                   "trap": None, "desc": ("Corrected: " + (note or "a rodent the check missed"))[:160], "corrected": True}
        archive(e)
    log_ = load_json(CORRECTIONS, [])
    log_.append({"t": round(time.time(), 1), "cam": e["cam"], "event": e["id"], "was": was, "to": to, "note": note})
    save_json(CORRECTIONS, log_[-200:])
    log(f"{e['cam']}: corrected by admin: \"{was[:70]}\" -> {to}" + (f" ({note[:60]})" if note else ""))
    build_intel()


def classify(frames, cam=None):
    """Ask the vision model whether a rodent is in view."""
    known = ""
    if cam and time.time() - cam.caught_at < 86400:
        # without this, anything that trips motion re-announces the body as a new sighting
        known = (f"A rodent was caught in this view {max(1, int((time.time() - cam.caught_at) / 60))} "
                 "minutes ago and its body may still be lying there, motionless, possibly at the "
                 "edge of the frame. Do not count it: an animal in the same place in every frame "
                 "is that body. Set `rodent` true only for a different, live animal; if the body "
                 "is the only animal, `subject` is `nothing` (or whatever else moved). ")
    if cam and time.time() - cam.switch_at < 60:
        known += ("The camera switched between night vision (grey) and day vision (colour) within the last "
                  "minute, so these frames may differ in colour and brightness. Something that only now shows "
                  "its colour was there all along. ")
    # measured: a brown lump of bait on a cage trap's tray was reported as "a small brown mouse"
    known += ("Bait is not an animal: a lump, pellet, nut or smear lying on or inside a trap, in the same "
              "place in every frame, is bait however brown or furry it looks. Report a rodent only where you "
              "can make out an animal's shape (body with a head, ears or tail) or it is in a different place "
              "or pose from one frame to the next. ")
    return ask(frames, (trap_text(cam.id) + lessons(cam.id) if cam else "") + known + VISION_PROMPT, VERDICT_SCHEMA)


# ---------------------------------------------------------------- trap watch
TRAP_SCHEMA = {
    "type": "object",
    "properties": {
        "change": {"type": "string", "enum": ["caught_rodent", "trap_sprung_empty", "bait_changed",
                                              "trap_moved", "object_moved", "animal_present",
                                              "lighting_only", "no_change"]},
        "confidence": {"type": "string", "enum": ["low", "medium", "high"]},
        "trap": {"type": "string"},
        "description": {"type": "string"},
    },
    "required": ["change", "confidence", "trap", "description"],
    "additionalProperties": False,
}
TRAP_PROMPT = (
    "Two frames from the same fixed security camera watching rodent traps: the first is the "
    "scene BEFORE, the second is the scene NOW. Each was taken when nothing in view had moved "
    "for at least ten seconds. A third image, if there is one, is an enlarged view of the part of "
    "the second frame that changed most. Compare the traps closely. `caught_rodent`: a rat or "
    "mouse is held in or under a trap, shut inside a cage trap, or lying still with its head or "
    "body at a trap. That includes a trap the animal has dragged out of place, and an animal "
    "partly outside the frame. A trap listed as sprung has already fired and cannot catch "
    "anything until it is reset, so something lying by it is not a catch unless a trap is "
    "visibly closed on it. `trap_sprung_empty`: a snap trap has fired (its bar or jaw is "
    "closed, or the trap has jumped, flipped or been thrown out of place, often knocking its "
    "neighbours) or a cage door has closed, with no animal held or lying at it. `bait_changed`: "
    "bait is gone or moved. `trap_moved`: a trap has shifted or tipped without firing. "
    "`animal_present`: a rat or mouse is in view but clearly away from every trap and looks "
    "alive and free. `object_moved`: something else changed. `lighting_only`: only brightness, "
    "exposure, noise or the on-screen clock differ. `no_change`: the scenes match. Report a "
    "catch only if you can see the animal. `trap`: the letter of the trap involved, or `none` "
    "(the listed positions may be out of date if traps were moved). `description`: under 20 "
    "words, which trap and what changed.")
TRAP_HEARD = ("A loud snap was heard in this space a few seconds before the second frame, so a "
              "trap has probably just fired: look for it. ")
TRAP_TITLES = {"caught_rodent": "\u2620 CAUGHT on {}", "trap_sprung_empty": "Trap sprung on {}"}


def trap_context(cam, now, heard):
    """What earlier checks and the microphone already know, in words for the vision model."""
    ctx = lessons(cam.id)
    if heard:
        ctx += TRAP_HEARD
    elif now - cam.heard_at < 1800:
        ctx += f"A loud snap was heard in this space {max(1, int((now - cam.heard_at) / 60))} minutes ago. "
    if cam.still_n:
        ctx += (f"The last {cam.still_n} checks of this still scene, over "
                f"{max(1, int((now - cam.still_since) / 60))} minutes, each found an animal in view. "
                "A free, live rodent does not hold still in the open that long: if it is in about "
                "the same place now, it is caught, injured or dead, which is `caught_rodent`. ")
    if now - cam.caught_at < 43200:
        ctx += (f"A catch was already reported here {max(1, int((now - cam.caught_at) / 60))} minutes "
                "ago, and that animal may still be in view; it is not news. Answer `no_change` "
                "unless something else has happened. ")
    return ctx


def trap_judge(cam, before, after, full, heard, now):
    """One comparison, with a close-up and what is already known."""
    frames = [before, after]
    zoom = closeup(before, after, full, cam.mcfg.get("mask", ()))
    if zoom:
        frames.append(zoom)
    return ask(frames, trap_text(cam.id) + trap_context(cam, now, heard) + TRAP_PROMPT, TRAP_SCHEMA)


# --------------------------------------------------------------- trap tracker
# Each trap is followed through the recorded footage, frame by frame, whenever something
# happens to it: which one fired, where each ended up, and what state it is in.
TRACK_SCHEMA = {
    "type": "object",
    "properties": {
        "traps": {"type": "array", "items": {
            "type": "object",
            "properties": {
                "id": {"type": "string"}, "in_view": {"type": "boolean"},
                "x0": {"type": "integer"}, "y0": {"type": "integer"},
                "x1": {"type": "integer"}, "y1": {"type": "integer"},
                "status": {"type": "string", "enum": ["armed", "sprung", "caught", "unsure"]},
                "moved": {"type": "boolean"}, "fired": {"type": "boolean"}, "note": {"type": "string"}},
            "required": ["id", "in_view", "x0", "y0", "x1", "y1", "status", "moved", "fired", "note"],
            "additionalProperties": False}},
        "new_traps": {"type": "array", "items": {
            "type": "object",
            "properties": {
                "name": {"type": "string"},
                "type": {"type": "string", "enum": ["snap", "cage", "tube", "bait_station", "glue", "other"]},
                "x0": {"type": "integer"}, "y0": {"type": "integer"},
                "x1": {"type": "integer"}, "y1": {"type": "integer"},
                "status": {"type": "string", "enum": ["armed", "sprung", "caught", "unsure"]}},
            "required": ["name", "type", "x0", "y0", "x1", "y1", "status"], "additionalProperties": False}},
        "summary": {"type": "string"}},
    "required": ["traps", "new_traps", "summary"], "additionalProperties": False}
SNAP_OFFSETS = (-3, -1, 0, 0.5, 1, 2, 3.5, 6, 10, 16, 24, 36, 50)
track_jobs = []     # {"cam", "t0", "t1", "mode": "snap" | "service", "times": [...]}


def footage(cam_id):
    """This camera's recorded segments as (start, last write, path), oldest first."""
    out = []
    try:
        for e in os.scandir(REC):
            m = re.match(re.escape(cam_id) + r"-(\d{8}-\d{6})\.mp4$", e.name)
            if m:
                out.append((calendar.timegm(time.strptime(m.group(1), "%Y%m%d-%H%M%S")),
                            e.stat().st_mtime, e.path))
    except OSError:
        pass
    return sorted(out)


def footage_ready(cam_id, t):
    """True once the segment holding moment t is closed (an open MP4 cannot be read)."""
    segs = footage(cam_id)
    later = [s for s in segs if s[0] > t]
    return bool(later) or (bool(segs) and time.time() - segs[-1][1] > 60)


def frame_at(cam_id, t, segs=None):
    """The full-size recorded frame nearest moment t, as JPEG, or None."""
    segs = [s for s in (segs or footage(cam_id)) if s[0] <= t]
    if not segs:
        return None
    start, end, path = segs[-1]
    out = subprocess.run(["ffmpeg", "-nostdin", "-loglevel", "fatal", "-ss", f"{max(0, min(t, end - 0.5) - start):.2f}",
                          "-i", path, "-frames:v", "1", "-q:v", "3", "-f", "mjpeg", "-"],
                         capture_output=True, timeout=60).stdout
    return out if out[:2] == b"\xff\xd8" else None


def scene_changed(first, last, mask=()):
    """True if some patch of the view differs between two full frames (free: no AI involved)."""
    try:
        gray = [bytearray(jpeg_filter(j, f"scale={MW}:{MH}:flags=area,format=gray", ("-f", "rawvideo")))
                for j in (first, last)]
        for g in gray:
            for x0, y0, x1, y1 in mask:
                for row in range(int(y0 * MH), min(MH, int(y1 * MH + 0.999))):
                    a, b = row * MW + int(x0 * MW), row * MW + min(MW, int(x1 * MW + 0.999))
                    g[a:b] = bytes(b - a)
        return centroid(gray[1], gray[0], MOTION["px"]) is not None
    except Exception:
        return True


def track_window(first, last, mask=()):
    """The half-size window of the view where most changed between two full frames: (x, y) fractions."""
    try:
        gray = [bytearray(jpeg_filter(j, f"scale={MW}:{MH}:flags=area,format=gray", ("-f", "rawvideo")))
                for j in (first, last)]
        for g in gray:
            for x0, y0, x1, y1 in mask:
                for row in range(int(y0 * MH), min(MH, int(y1 * MH + 0.999))):
                    a, b = row * MW + int(x0 * MW), row * MW + min(MW, int(x1 * MW + 0.999))
                    g[a:b] = bytes(b - a)
        pos = centroid(gray[1], gray[0], MOTION["px"]) or (0.5, 0.5)
    except Exception:
        pos = (0.5, 0.5)
    return min(0.5, max(0.0, pos[0] - 0.25)), min(0.5, max(0.0, pos[1] - 0.25))


def track_ask(cam, fulls, times, mode, t_ref):
    """Follow the traps through full-size frames. Returns the model's answer."""
    known = traps_for(cam.id)
    small = [jpeg_filter(f, f"scale={FW}:-2") for f in (fulls[0], fulls[-1])]
    x, y = track_window(fulls[0], fulls[-1], cam.mcfg.get("mask", ()))
    crops = [jpeg_filter(f, f"crop=iw/2:ih/2:iw*{x:.3f}:ih*{y:.3f}") for f in fulls]
    lst = "; ".join(
        f"{t['id']}: {t.get('name', 'trap')} ({t.get('type', 'trap')}, was {t.get('status', 'armed')}) at "
        f"x {int(b[0] * FW)}-{int(b[2] * FW)}, y {int(b[1] * FH)}-{int(b[3] * FH)}"
        for t in known for b in [t["views"][cam.id]]) or "none recorded yet"
    when = ", ".join(f"{t - t_ref:+g}s" for t in times)
    if mode == "snap":
        what = (f"relative to the moment a loud snap was heard. Work out which trap actually `fired` (its jaw, "
                "bar or door went from open to shut: compare its shape before and after in the enlarged images; "
                "the trap the animal was touching at the moment of the snap is the likeliest) as distinct from "
                "traps that were merely knocked. A trap that neither moved nor fired keeps the status it had. ")
    else:
        what = ("relative to the first. A person has been servicing the traps: they may have reset, re-baited, "
                "moved, added or removed any of them, and removed a caught animal. Judge every trap's `status` "
                "afresh from the last images; `fired` is false unless you see one go off. ")
    prompt = (
        f"A fixed camera watches rodent traps. Image 1 is the whole view BEFORE and image 2 the whole view AFTER "
        f"(both {FW}x{FH}). The next {len(crops)} images are the same enlarged part of the view (x {int(x * FW)}-"
        f"{int((x + .5) * FW)}, y {int(y * FH)}-{int((y + .5) * FH)} of the whole view, at double size), in time "
        f"order, at {when} {what}"
        f"The traps, with their pixel boxes in image 1: {lst}. "
        "Follow every trap from image to image. A trap that fires can jump, flip or be thrown and knock its "
        "neighbours; an animal caught in one can drag it; a person can pick traps up. Decide which trap is which "
        "by following each one through the images, never by where it ends up or which listed position is nearest. "
        "For each listed trap give: its tight box in image 2 (absolute pixels on the whole view; zeros if it has "
        "left the picture, with `in_view` false), whether it `moved`, whether it `fired`, and its `status` in the "
        "last image: `armed` (set and ready), `sprung` (fired or shut, holding nothing), `caught` (an animal is "
        "held in it or lying at it, even partly out of frame), `unsure` if you cannot tell. `note`: under 12 "
        "words on what happened to it. `new_traps`: any trap in image 2 that is not on the list. `summary`: one "
        "sentence on what happened overall.")
    return ask(small + crops, prompt, TRACK_SCHEMA,
               model=VISION.get("track_model", "claude-opus-5-5"), effort=VISION.get("track_effort", "low"))


def track_apply(cam, res, mode, now):
    """Fold the tracker's answer into traps.json. Returns (fired ids, lines for the log)."""
    data = load_json(TRAPS, {"traps": []})
    by = {t["id"]: t for t in data.get("traps", [])}
    fired, lines = [], []
    frac = lambda r: [round(max(0, min(1, v)), 3) for v in (r["x0"] / FW, r["y0"] / FH, r["x1"] / FW, r["y1"] / FH)]
    for r in res["traps"]:
        t = by.get(r["id"])
        if not t or cam.id not in t.get("views", {}) and not t.get("gone", {}).get(cam.id):
            continue
        old = t.get("status", "armed")
        ok_box = r["in_view"] and r["x1"] - r["x0"] > 8 and r["y1"] - r["y0"] > 8
        if mode == "snap":
            new = ("caught" if r["status"] == "caught" else "sprung") if r["fired"] else \
                  ("caught" if r["status"] == "caught" and old != "caught" else old)
            changed_place = r["moved"] or r["fired"]
        else:
            new, changed_place = r["status"], True
        if r["fired"]:
            fired.append(r["id"])
        if changed_place:
            if ok_box:
                t.setdefault("views", {})[cam.id] = frac(r)
                t.get("gone", {}).pop(cam.id, None)
            elif not r["in_view"] and cam.id in t.get("views", {}):
                t.setdefault("gone", {})[cam.id] = t["views"].pop(cam.id)   # keep where it was last seen
        if not t.get("views"):
            new = "missing"
        if new != old or "status" not in t:
            t["status"], t["since"] = new, round(now, 1)
            lines.append(f"{t['id']} {old} -> {new}")
        t["note"] = r["note"][:80]
    if res["new_traps"] and mode != "snap":
        used = set(by)
        for r in res["new_traps"]:
            if r["x1"] - r["x0"] <= 8 or r["y1"] - r["y0"] <= 8:
                continue
            letter = next(chr(c) for c in range(65, 91) if chr(c) not in used)
            used.add(letter)
            data["traps"].append({"id": letter, "name": r["name"][:40], "type": r["type"],
                                  "views": {cam.id: frac(r)}, "status": r["status"], "since": round(now, 1)})
            lines.append(f"{letter} new ({r['status']})")
    save_json(TRAPS, data)
    return fired, lines


def retrack(cam, job, loop):
    """Worker thread: follow the traps through the recorded footage of one disturbance."""
    try:
        segs = footage(cam.id)
        got = [(t, frame_at(cam.id, t, segs)) for t in job["times"]]
        got = [(t, f) for t, f in got if f]
        if len(got) < 2:
            log(f"{cam.id}: trap tracking skipped, no footage of the moment")
            return
        if job["mode"] == "snap" and not scene_changed(got[0][1], got[-1][1], cam.mcfg.get("mask", ())):
            log(f"{cam.id}: snap heard but nothing in view moved; tracking skipped")
            return
        res = track_ask(cam, [f for _, f in got], [t for t, _ in got], job["mode"], job["t_ref"])
    except Exception as e:
        log(f"{cam.id}: trap tracking failed: {str(e)[:200]}")
        return
    now = time.time()
    fired, lines = track_apply(cam, res, job["mode"], job["t1"])
    log(f"{cam.id}: traps tracked ({job['mode']}): {res['summary'][:140]}" + (f" [{'; '.join(lines)}]" if lines else ""))
    here = traps_for(cam.id)
    holding = [t for t in here if t.get("status") == "caught"]
    if job["mode"] == "snap" and fired:
        # name the trap on the event the trap watch logged at the time
        for e in events:
            if e["cam"] == cam.id and e.get("kind") == "trap" and abs(e["t0"] - job["t_ref"]) < 120 and e.get("ai"):
                e["ai"]["trap"] = fired[0]
        loop.call_soon_threadsafe(save_events)
        caught_now = [t for t in holding if t["id"] in fired]
        if caught_now and now - cam.caught_at > 3600:
            # the footage shows a catch the trap watch did not call
            t = caught_now[0]
            cam.caught_at = job["t_ref"]
            ev = {"id": f"{cam.id}-{int(job['t_ref'] * 1000)}", "cam": cam.id, "t0": round(job["t_ref"], 1),
                  "t1": round(job["t_ref"] + 1, 1), "peak": 0, "kind": "trap", "heard": True, "rat": True,
                  "caught": True, "ai": {"subject": "caught_rodent", "rodent": True, "conf": "high",
                                         "trap": t["id"], "desc": res["summary"][:160]}}
            try:
                tmp = os.path.join(THUMBS, ev["id"] + ".tmp")
                with open(tmp, "wb") as f:
                    f.write(jpeg_filter(got[-1][1], f"scale={FW}:-2"))
                os.replace(tmp, os.path.join(THUMBS, ev["id"] + ".jpg"))
            except OSError:
                pass
            events.append(ev)
            loop.call_soon_threadsafe(save_events)
            archive(ev)
            if cam.alerts and alert_hours_ok(now):
                send_alert(cam, ev, title=TRAP_TITLES["caught_rodent"].format(cam.label),
                           message=f"{t.get('name', 'Trap')} ({t['id']}): {res['summary'][:140]}",
                           priority=VISION.get("rat_priority", 1))
    if job["mode"] == "service":
        if not holding:
            if cam.caught_at:
                body_gone(cam.id, now)
            cam.caught_at = 0.0        # the body is gone: sightings count again
        refresh_ref(cam)
    build_intel()


# A play-by-play of every catch and close call: 12 frames, 15 s before to 40 s after.
STRIPS = os.path.join(REC, "strips")
STRIP_OFFSETS = tuple(range(-15, 45, 5))
strip_tries = {}


def strip_wanted(e):
    return e.get("kind") == "trap" and (e.get("caught") or (e.get("ai") or {}).get("subject") == "trap_sprung_empty")


def filmstrip(ev):
    """Worker thread: write strips/<id>.jpg for one event. True if written."""
    segs = footage(ev["cam"])
    frames = [frame_at(ev["cam"], ev["t0"] + o, segs) for o in STRIP_OFFSETS]
    if sum(1 for f in frames if f) < len(frames):
        return False
    small = b"".join(jpeg_filter(f, "scale=480:270") for f in frames)
    out = subprocess.run(["ffmpeg", "-nostdin", "-loglevel", "fatal", "-f", "image2pipe", "-c:v", "mjpeg", "-i", "-",
                          "-vf", f"tile={len(frames)}x1", "-frames:v", "1", "-q:v", "4", "-f", "mjpeg", "-"],
                         input=small, capture_output=True, timeout=60).stdout
    if out[:2] != b"\xff\xd8":
        return False
    os.makedirs(STRIPS, exist_ok=True)
    tmp = os.path.join(STRIPS, ev["id"] + ".tmp")
    with open(tmp, "wb") as f:
        f.write(out)
    os.replace(tmp, os.path.join(STRIPS, ev["id"] + ".jpg"))
    log(f"{ev['cam']}: play-by-play saved for {ev['id']}")
    return True


async def strips_due(loop):
    for e in list(events):
        if (strip_wanted(e) and strip_tries.get(e["id"], 0) < 3
                and not os.path.exists(os.path.join(STRIPS, e["id"] + ".jpg"))
                and footage_ready(e["cam"], e["t0"] + STRIP_OFFSETS[-1])):
            strip_tries[e["id"]] = strip_tries.get(e["id"], 0) + 1
            try:
                await loop.run_in_executor(None, filmstrip, e)
            except Exception as x:
                log(f"play-by-play failed for {e['id']}: {str(x)[:120]}")


def queue_track(cam, mode, t0, t1, t_ref=None, times=None):
    if not vision_client or not VISION.get("trap_tracking", True):
        return
    if times is None:      # spread up to 12 looks across the visit, plus its end
        k = 11
        times = [t0 + (t1 - t0) * i / k for i in range(k)] + [t1]
    track_jobs.append({"cam": cam.id, "mode": mode, "t0": t0, "t1": t1,
                       "t_ref": t_ref if t_ref is not None else t0, "times": list(times)})


async def tracker():
    """Run queued trap-tracking jobs once their footage has been written, and end service visits."""
    loop = asyncio.get_running_loop()
    flag = os.path.join(APP, "recalibrate")
    while True:
        await asyncio.sleep(15)
        now = time.time()
        if paused() and PAUSE.get("until") and now > PAUSE["until"]:
            resume()
        await strips_due(loop)
        if os.path.exists(flag):          # manual: `--recalibrate`
            try:
                os.unlink(flag)
            except OSError:
                pass
            for c in cams:
                if c.online:
                    queue_track(c, "service", now - 20, now, times=[now - 20, now - 10, now])
        for c in cams:
            # a person was at the traps and the view has been quiet for two minutes: take stock
            if c.service_t0 and now - c.service_seen > 120 and not c.motion:
                queue_track(c, "service", c.service_t0 - 5, now - 20)
                log(f"{c.id}: service visit over, recalibrating the traps")
                c.service_t0 = 0.0
        for job in list(track_jobs):
            cam = next((c for c in cams if c.id == job["cam"]), None)
            if cam is None or now - job["t1"] > 1800:
                track_jobs.remove(job)
            elif footage_ready(cam.id, job["times"][-1]) and vision_budget_ok():
                track_jobs.remove(job)
                await loop.run_in_executor(None, retrack, cam, job, loop)


def refresh_ref(cam):
    try:
        cam.ref_jpg = grab_frame(cam)
    except Exception:
        pass


def trap_review(cam, loop, changed, heard=False):
    """Worker thread: the still scene differs from the last reference, or a snap was heard;
    ask what changed."""
    before = cam.ref_jpg
    try:
        if heard:
            time.sleep(2.5)       # let whatever jumped come to rest
        after, full = grab_both(cam)
        v = trap_judge(cam, before, after, full, heard, time.time())
        if heard and v["change"] not in ("no_change", "lighting_only") and snap_log:
            snap_log[-1][1] = True
        if heard and v["change"] not in ("no_change", "lighting_only") and traps_for(cam.id):
            # something did change with the snap: follow every trap through the footage (the costly look)
            t = cam.heard_at
            queue_track(cam, "snap", t - 3, t + 50, t_ref=t, times=[t + o for o in SNAP_OFFSETS])
        if v["change"] == "caught_rodent" and not cam.still_n:
            # a rat sitting by a trap looks like a catch in one frame: is it still there?
            time.sleep(20)
            after, full = grab_both(cam)
            v2 = ask([before, after], trap_text(cam.id) + "The second frame was taken 20 seconds "
                     "after a possible catch; a caught animal is still in the same place. "
                     + TRAP_PROMPT, TRAP_SCHEMA)
            if v2["change"] != "caught_rodent":
                log(f"{cam.id}: possible catch not confirmed 20 s later ({v2['change']})")
                v = v2
            else:
                # Has it been lying there all along? Measured: a clump of debris beside a sprung trap,
                # unchanged for days, was called a catch when the midday sun moved across it.
                old = [f for f in (frame_at(cam.id, time.time() - h * 3600) for h in (24, 6, 1)) if f]
                if old:
                    old = [jpeg_filter(f, f"scale={FW}:-2") for f in old[-2:]]
                    v3 = ask(old + [after], trap_text(cam.id) + f"The first {len(old)} image(s) show this view "
                             "hours ago; the last shows it now, where an animal caught at a trap has just been "
                             "reported. Find the thing in the last image that could be that animal. `already_there`: "
                             "is the same thing, in the same place, in the earlier image(s) too? Ignore differences "
                             "of light, shadow and colour. `what`: what it is, in a few words.",
                             {"type": "object", "properties": {"already_there": {"type": "boolean"}, "what": {"type": "string"}},
                              "required": ["already_there", "what"], "additionalProperties": False})
                    if v3["already_there"]:
                        log(f"{cam.id}: possible catch dismissed: it was already there hours ago ({v3['what'][:80]})")
                        v = dict(v, change="no_change", description="Nothing new: " + v3["what"][:120])
    except Exception as e:
        log(f"{cam.id}: trap check failed: {str(e)[:200]}")
        return
    now = time.time()
    if not heard:
        cam.trap_idle = cam.trap_idle + 1 if v["change"] in ("no_change", "lighting_only") else 0
    why = "snap heard" if heard else f"{changed} px changed"
    log(f"{cam.id}: trap check ({why}): {v['change']} ({v['confidence']}) {v['description'][:90]}")
    if v["change"] == "animal_present":
        if not cam.still_n:
            cam.still_since = now
        cam.still_n += 1
        if cam.still_n < 3 or now - cam.still_since < 600:
            return                # keep the earlier reference; the rodent check covers the visit
        # the scene has been still, with the animal in it, check after check: it is not leaving
        v = dict(v, change="caught_rodent", confidence="medium",
                 description=f"Animal motionless in view for {int((now - cam.still_since) / 60)} minutes. "
                             + v["description"])
        log(f"{cam.id}: counted as a catch: {v['description'][:90]}")
    cam.still_n = 0
    cam.ref_jpg = after
    if v["change"] == "caught_rodent" and v["confidence"] != "low":
        cam.caught_at = now
    if v["change"] in ("no_change", "lighting_only") or v["confidence"] == "low" and v["change"] == "object_moved":
        return
    caught = v["change"] == "caught_rodent" and v["confidence"] != "low"
    ev = {"id": f"{cam.id}-{int(now * 1000)}", "cam": cam.id, "t0": round(now, 1), "t1": round(now + 1, 1),
          "peak": 0, "kind": "trap", **({"heard": True} if heard else {}),
          "ai": {"subject": v["change"], "rodent": caught, "conf": v["confidence"], "desc": v["description"][:160],
                 "trap": v["trap"] if v["trap"] in {t["id"] for t in traps_for(cam.id)} else None}}
    if caught:
        ev["rat"] = ev["caught"] = True
    try:
        os.makedirs(THUMBS, exist_ok=True)
        tmp = os.path.join(THUMBS, ev["id"] + ".tmp")
        with open(tmp, "wb") as f:
            f.write(after)
        os.replace(tmp, os.path.join(THUMBS, ev["id"] + ".jpg"))
    except OSError:
        pass
    events.append(ev)
    loop.call_soon_threadsafe(save_events)
    archive(ev)
    title = TRAP_TITLES.get(v["change"]) if (caught or v["change"] == "trap_sprung_empty"
                                             and v["confidence"] != "low") else None
    if title and cam.alerts and alert_hours_ok(now):
        send_alert(cam, ev, title=title.format(cam.label), message=v["description"][:160],
                   priority=VISION.get("rat_priority", 1) if caught else None)


# ------------------------------------------------------------- morning report
def is_body(e, catches):
    """True if this "sighting" is most likely the body of an earlier catch, still lying in view.
    While a body is in a camera's view, whatever trips motion there gets described as a rodent.
    A live visit measured so far always moved for three seconds or more; and a fifth of the
    picture changing at once is a person or the light, not an animal."""
    for c in catches:
        if c["cam"] == e["cam"] and c["t0"] < e["t0"] <= c.get("cleared", c["t0"] + 86400):
            return (e.get("active") or 0) < 3 or (e.get("peak") or 0) >= 20
    return False


def body_gone(cam_id, t):
    """The caught animal has been taken away: note when, on the catch itself."""
    last = None
    for e in events:
        if e.get("caught") and e["cam"] == cam_id and "cleared" not in e:
            last = e
    for e in ([] if last else load_json(SIGHTINGS, [])):
        if e.get("caught") and e["cam"] == cam_id and "cleared" not in e:
            last = e
    if last:
        last["cleared"] = round(t, 1)
        archive(last)


def build_report(now=None, since=None):
    """(title, message, camera, event) for the morning push: what happened since the last one.
    The first line is the answer to "is there a new one?"; the picture is only ever of
    something new, and says so."""
    now = now or time.time()
    last_sent = usage.get("report_t") or 0
    since = since or (last_sent if last_sent > now - 36 * 3600 else now - 86400)
    label = {c.id: c.label for c in cams}
    today = time.strftime("%j", local(now))
    when = lambda t: time.strftime("%H:%M" if time.strftime("%j", local(t)) == today else "%a %H:%M", local(t))
    arch = load_json(SIGHTINGS, [])
    catches = sorted((e for e in arch if e.get("caught")), key=lambda e: e["t0"])
    recent = [e for e in events if e["t0"] >= since]
    caught = [e for e in recent if e.get("caught")]
    seen = [e for e in recent if e.get("rat") and not e.get("caught") and e.get("kind") != "trap"]
    rats = [e for e in seen if not is_body(e, catches)]
    bodies = len(seen) - len(rats)
    # trap changes worth a line: not "something small shifted", and not a guess
    trapev = [e for e in recent if e.get("kind") == "trap" and not e.get("caught")
              and (e.get("ai") or {}).get("subject") != "object_moved" and (e.get("ai") or {}).get("conf") != "low"]
    other = [e for e in recent if not e.get("rat") and e.get("kind") not in ("trap", "sound")]
    held = [c for c in catches if "cleared" not in c and now - c["t0"] < 7 * 86400
            and any(t.get("status") == "caught" for t in traps_for(c["cam"]))]
    lines = []
    if paused():
        lines.append("PAUSED since " + time.strftime("%a %H:%M", local(PAUSE["since"]))
                     + ": no checks or alerts are running. Resume it in the admin panel.")
    if caught:
        lines.append("\u2620 NEW CATCH: " + "; ".join(
            f"{label.get(e['cam'], e['cam'])} at {when(e['t0'])}"
            + (f" (trap {e['ai']['trap']})" if (e.get("ai") or {}).get("trap") else "") for e in caught))
    if rats:
        per = {}
        for e in rats:
            per.setdefault(e["cam"], []).append(when(e["t0"]))
        after = [e for e in rats if caught and e["t0"] > caught[-1]["t0"] + 60]
        lines.append(f"{len(rats)} live rodent sighting{'s' if len(rats) != 1 else ''} since {when(since)}: " + "; ".join(
            f"{label.get(c, c)} {', '.join(t[:5])}{' ...' if len(t) > 5 else ''}" for c, t in per.items()))
        if caught:
            lines.append(f"{len(after)} of them after the catch: there may be another." if after
                         else "None after the catch.")
    elif not caught:
        last = catches[-1] if catches else None
        lines.append(f"NO NEW RODENTS since {when(since)}."
                     + (f" Nothing live seen since the {when(last['t0'])} catch." if last and now - last["t0"] < 7 * 86400 else ""))
    for c in held:
        if c not in caught:
            lines.append(f"The {when(c['t0'])} catch is still in its trap on {label.get(c['cam'], c['cam'])}: not a new one.")
    if bodies:
        lines.append(f"({bodies} brief re-detection{'s' if bodies != 1 else ''} of a caught animal's body not counted.)")
    for e in trapev[-3:]:
        lines.append(f"{label.get(e['cam'], e['cam'])} {when(e['t0'])}: {e['ai']['desc']}")
    tr = [t for t in traps() if t.get("status")]
    if tr:
        armed = [t for t in tr if t["status"] == "armed"]
        rest = ", ".join(f"{t['id']} {t['status']}" for t in tr if t["status"] != "armed")
        lines.append(f"Traps: {len(armed)} of {len(tr)} armed" + (f" ({rest})" if rest else ""))
    lines.append(f"Other motion: {len(other)} event{'s' if len(other) != 1 else ''}")
    off = [c.label for c in cams if not c.online]
    lines.append(f"Cameras: {len(cams) - len(off)}/{len(cams)} online" + (f" (offline: {', '.join(off)})" if off else ""))
    if vision_client:
        lines.append(f"AI checks: {usage['since']['checks']}, about ${usage['since']['usd']:.2f}"
                     f" (daily limit ${VISION.get('max_usd_per_day', 1.0):.2f})")
    best = (caught or rats or [None])[-1]
    cam = next((c for c in cams if best and c.id == best["cam"]), cams[0])
    if best:
        lines.append(f"Picture: {'the catch' if best.get('caught') else 'the latest sighting'}, {cam.label} at {when(best['t0'])}.")
    else:
        lines.append(f"Picture: {cam.label} as it looks now.")
    title = "RATTRAP morning: " + (f"\u2620 {len(caught)} new catch{'es' if len(caught) != 1 else ''}" if caught
                                   else f"{len(rats)} live sighting{'s' if len(rats) != 1 else ''}" if rats else "no new rodents")
    return title, "\n".join(lines)[:1000], cam, best or {"id": "latest-" + cam.id, "t0": now}


ADVICE_SCHEMA = {
    "type": "object",
    "properties": {"suggestions": {"type": "array", "items": {
        "type": "object",
        "properties": {"action": {"type": "string"}, "reason": {"type": "string"}},
        "required": ["action", "reason"], "additionalProperties": False}}},
    "required": ["suggestions"], "additionalProperties": False,
}


def advise():
    """One call a day: read the week's rodent activity and suggest trap changes. None if nothing to say."""
    now = time.time()
    intel = build_intel()
    week = intel["stats"]["7"]
    if not vision_client or not week["visits"] or not vision_budget_quiet():
        return None
    with_traps = [c for c in cams if c.online and traps_for(c.id)] or [c for c in cams if c.online]
    frames, notes = [], []
    for c in with_traps[:3]:
        try:
            frames.append(grab_frame(c))
            notes.append(f"Image {len(frames)} is {c.label} ({c.id}). {trap_text(c.id)}")
        except Exception:
            pass
    if not frames:
        return None
    visits = [v for v in intel["visits"] if v["kind"] != "trap" and v["t0"] >= now - 7 * 86400][-60:]
    lines = []
    for v in visits:
        ai, tr = v.get("ai") or {}, v.get("track") or []
        path = (f" moved from ({int(tr[0][1] * FW)},{int(tr[0][2] * FH)}) to ({int(tr[-1][1] * FW)},{int(tr[-1][2] * FH)})"
                if len(tr) >= 3 else "")
        lines.append(f"{time.strftime('%a %H:%M', local(v['t0']))} {v['cam']}: {ai.get('n', 1)} {ai.get('animal', 'rodent')}, "
                     f"{ai.get('act', '?')}, nearest trap {ai.get('trap') or 'none'};{path}. {ai.get('desc', '')}")
    changes = [f"{time.strftime('%a %H:%M', local(v['t0']))} {v['cam']}: {(v.get('ai') or {}).get('desc', '')}"
               for v in intel["visits"] if v["kind"] == "trap" and v["t0"] >= now - 7 * 86400]
    prompt = (" ".join(notes) + "\n\nRodent visits in the last 7 nights (positions are pixels on the "
              f"{FW}x{FH} frames):\n" + "\n".join(lines) + "\n\nTrap changes:\n" + ("\n".join(changes) or "none")
              + "\n\nPer-trap totals: " + json.dumps(week["traps"]) + "\nEntry and exit points (fractions of the frame): "
              + json.dumps(week["entries"]) + "\n\nYou are advising someone trying to trap these rodents. Give at most "
              "three specific changes to trap placement, baiting or blocking entry, each grounded in the data "
              "above, most valuable first. `action`: one imperative sentence naming traps by letter and places "
              "by what is visible. `reason`: the evidence, under 20 words. If the data is too thin to justify a "
              "change, return fewer or none.")
    try:
        got = ask(frames, prompt, ADVICE_SCHEMA)["suggestions"][:3]
    except Exception as e:
        log(f"advice failed: {str(e)[:200]}")
        return None
    adv = {"t": now, "items": got}
    save_json(ADVICE, adv)
    build_intel()
    return adv


def vision_budget_quiet():
    usage_roll()
    return (usage["checks"] < VISION.get("max_per_day", 200)
            and usage["usd"] < VISION.get("max_usd_per_day", 1.0))


def morning(send=True):
    """Worker thread: fresh advice if there were visits, then the report."""
    adv = advise()
    title, msg, cam, ev = build_report()
    if adv and adv["items"]:
        tips = "Suggested: " + " ".join(f"{i + 1}) {a['action']}" for i, a in enumerate(adv["items"]))
        msg = (msg + "\n" + tips)[:1000]
    if send:
        usage["since"] = {"checks": 0, "usd": 0.0}
        usage["report_t"] = round(time.time(), 1)
        save_usage()
        send_alert(cam, ev, title=title, message=msg, priority=0, force=True)
    return title, msg


async def reporter():
    """One summary push a day at alerts.report_hour local time (default 7; null turns it off)."""
    loop = asyncio.get_running_loop()
    while True:
        await asyncio.sleep(30)
        hour = ALERTS.get("report_hour", 7)
        lt = local()
        day = time.strftime("%Y-%m-%d", lt)
        if hour is None or lt.tm_hour != hour or usage["report_day"] == day:
            continue
        usage["report_day"] = day
        save_usage()
        loop.run_in_executor(None, morning)


# verdicts that are not worth a push when alerts.on is "rodent" (the default with vision on)
QUIET_SUBJECTS = ("nothing", "person", "light_or_shadow")


def alert_due(cam, now):
    return (cam.alerts and alert_hours_ok(now)
            and now - cam.last_alert >= ALERTS.get("cooldown", 300))


def review(cam, ev, loop):
    """Runs in a worker thread: look at the event from its first moment, record the verdict,
    and send whichever alert it calls for."""
    verdict, frames = None, []
    try:
        for k in range(3):          # now, +1.5 s, +3 s
            if k:
                time.sleep(1.5)
            try:
                frames.append(grab_frame(cam))
            except Exception:
                if not frames and k == 2:
                    raise
        verdict = classify(frames, cam)
    except Exception as e:
        log(f"{cam.id}: vision check failed: {str(e)[:200]}")
    now = time.time()
    if verdict is None:
        # no verdict: fall back to a plain motion alert
        if ev.get("active", 0) >= ALERTS.get("min_active", 1.0) and alert_due(cam, now):
            cam.last_alert = now
            send_alert(cam, ev)
        return
    rat = bool(verdict["rodent"]) and verdict["confidence"] != "low"
    if not ev.get("rat"):           # a later look never downgrades a sighting
        ev["ai"] = {"subject": verdict["subject"], "rodent": bool(verdict["rodent"]),
                    "conf": verdict["confidence"], "desc": verdict["description"][:160]}
        if rat:
            ids = {t["id"] for t in traps_for(cam.id)}
            ev["ai"].update(n=verdict["count"] or 1, animal=verdict["animal"], act=verdict["behavior"],
                            trap=verdict["near_trap"] if verdict["near_trap"] in ids else None)
    if rat and not ev.get("rat"):
        ev["rat"] = True
        try:   # the frame that shows it best becomes the event's picture
            best = frames[min(len(frames), max(1, verdict.get("best_frame", 1))) - 1]
            tmp = os.path.join(THUMBS, ev["id"] + ".tmp")
            with open(tmp, "wb") as f:
                f.write(best)
            os.replace(tmp, os.path.join(THUMBS, ev["id"] + ".jpg"))
        except OSError:
            pass
    loop.call_soon_threadsafe(save_events)
    if ev.get("rat"):
        archive(ev)
    log(f"{cam.id}: vision: {verdict['subject']} ({verdict['confidence']}) {verdict['description'][:80]}")
    if verdict["subject"] == "person" and verdict["confidence"] != "low":
        if not cam.service_t0:
            cam.service_t0 = ev["t0"]
            log(f"{cam.id}: a person is at the traps; trap alerts on hold until they are done")
        cam.service_seen = now
    if rat:
        if cam.alerts and alert_hours_ok(now) and now - cam.last_rat_alert >= VISION.get("rat_cooldown", 600):
            cam.last_rat_alert = cam.last_alert = now
            send_alert(cam, ev, title=f"RAT on {cam.label}", message=verdict["description"][:160],
                       priority=VISION.get("rat_priority", 1))
    elif ((ALERTS.get("on", "rodent") == "all" or verdict["subject"] not in QUIET_SUBJECTS)
          and alert_due(cam, now)):
        cam.last_alert = now
        send_alert(cam, ev, message=f"Motion on {cam.label}: {verdict['description'][:160]}")


class Bang:
    """Finds a sharp, loud sound (a snap trap firing) in 8 kHz 16-bit mono audio.
    Measured on a real snap: 20 ms loudness about 14,000 against a background of 8, where
    rats moving about reached 700-5,000.

    Loud is not enough: a car door is as loud as a trap. What separates them is pitch. A door
    is a low thump, a trap a sharp crack. `sharp` is the energy of the sample-to-sample
    change over the energy of the sound, which rises with pitch: 35 daytime bangs measured
    0.000-0.05 for 28 of them, the two real trap firings on record 0.17 and 0.85."""
    WIN = 160                      # 20 ms

    def __init__(self, floor=3000, ratio=30, sharp=0.08):
        self.floor, self.ratio, self.sharp, self.bg, self.rest = floor, ratio, sharp, 20.0, b""
        self.thumps = 0            # loud but dull sounds ignored

    def feed(self, buf):
        """Returns the loudness of a bang in this buffer, or None."""
        a = array.array("h")
        buf = self.rest + buf
        cut = len(buf) - len(buf) % (2 * self.WIN)
        a.frombytes(buf[:cut])
        self.rest = buf[cut:]
        found = None
        for i in range(0, len(a), self.WIN):
            w = a[i:i + self.WIN]
            e = sum(x * x for x in w)
            rms = math.sqrt(e / self.WIN)
            if rms >= self.floor and rms >= self.ratio * self.bg:
                if sum((w[k] - w[k - 1]) ** 2 for k in range(1, len(w))) >= self.sharp * e:
                    found = max(found or 0, rms)
                else:
                    self.thumps += 1
                    self.dull = max(getattr(self, "dull", 0), rms)
            self.bg += (min(rms, 4 * self.bg + 20) - self.bg) * 0.02
        return found


last_bang = 0.0


snap_log = []        # [time, did any camera's trap check see a change] for each snap acted on
snap_mute = 0.0      # no snap-triggered checks until then: the surroundings are noisy


def on_bang(cam, level, loop):
    """A snap was heard: look at the traps on every camera straight away."""
    global last_bang, snap_mute
    now = time.time()
    if now - last_bang < 20:       # every camera in the space hears the same snap
        return
    last_bang = now
    if now < snap_mute:
        return
    # A camera clicks, right beside its own microphone, when it switches between night and day
    # vision. Wait a few seconds and see whether the whole picture changed around the sound.
    loop.call_later(5, heard_snap, cam, level, loop, now)


def heard_snap(cam, level, loop, now):
    global snap_mute
    sw = [c for c in cams if abs(c.switch_at - now) < 12]
    if sw:
        log(f"{cam.id}: snap ignored (level {int(level)}): {sw[0].id} switched between night and day vision, or the "
            "whole view changed, at the same moment")
        return
    snap_log[:] = [x for x in snap_log if now - x[0] < 1800]
    duds = [x for x in snap_log if not x[1] and now - x[0] > 60]
    if len(duds) >= 3 and not any(x[1] for x in snap_log):
        # daytime bangs (doors, traffic, people): three in half an hour that moved nothing
        snap_mute = now + 1800
        log(f"{cam.id}: noisy surroundings ({len(snap_log)} bangs, nothing moved); snap checks off for 30 min")
        return
    snap_log.append([now, False])
    log(f"{cam.id}: loud snap heard (level {int(level)})")
    ev = {"id": f"{cam.id}-{int(now * 1000)}", "cam": cam.id, "t0": round(now, 1), "t1": round(now + 1, 1),
          "peak": 0, "kind": "sound",
          "ai": {"subject": "loud_snap", "rodent": False, "conf": "high",
                 "desc": f"Loud snap heard (level {int(level)}); traps checked straight away."}}
    events.append(ev)
    save_events()
    loop.run_in_executor(None, fetch_thumb, cam, ev["id"])
    if not vision_client or not VISION.get("trap_watch", True) or not vision_budget_ok():
        return
    mapped = traps()
    for c in cams:
        if c.online and c.ref_jpg is not None and (not mapped or traps_for(c.id)):
            c.last_trap = c.heard_at = now
            if not c.service_t0:
                loop.run_in_executor(None, trap_review, c, loop, 0, True)


async def listen(cam):
    """Listen to the camera's microphone for a trap firing."""
    src = f"{RTSP_LOCAL}/{cam.id}_sub" if cam.sub else f"{RTSP_LOCAL}/{cam.id}"
    args = ["ffmpeg", "-nostdin", "-loglevel", "error", "-rtsp_transport", "tcp",
            "-use_wallclock_as_timestamps", "1", "-i", src,
            "-vn", "-ac", "1", "-ar", "8000", "-f", "s16le", "-"]
    loop = asyncio.get_running_loop()
    fails = 0
    while True:
        if not cam.online or halted() or not vision_client or VISION.get("snap", True) is False:
            await asyncio.sleep(10)
            continue
        p = await asyncio.create_subprocess_exec(
            *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        procs.add(p)
        det = Bang(VISION.get("snap_level", 2200), sharp=VISION.get("snap_sharp", 0.08))
        quiet_log = 0.0
        t, got = time.monotonic(), 0
        try:
            while True:
                buf = await asyncio.wait_for(p.stdout.readexactly(3200), 30)   # 0.2 s
                got += 1
                level = det.feed(buf)
                if level and got > 15:     # ignore the pop as the stream opens
                    on_bang(cam, level, loop)
                elif getattr(det, "dull", 0) and time.monotonic() - quiet_log > 60 and got > 15:
                    quiet_log = time.monotonic()
                    log(f"{cam.id}: dull bang ignored (level {int(det.dull)}); a door, not a trap")
                det.dull = 0
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, OSError):
            pass
        finally:
            procs.discard(p)
            try:
                p.kill()
            except ProcessLookupError:
                pass
            await p.wait()
        fails = 0 if time.monotonic() - t > 120 else fails + 1
        if fails == 5:
            log(f"{cam.id}: no sound from this camera; snap listening is idle for it")
        await asyncio.sleep(8 if fails < 5 else 300)


async def poster(cam):
    """Keep thumbs/latest-<id>.jpg fresh; the web UI shows it while the live feed connects."""
    loop = asyncio.get_running_loop()
    while True:
        if cam.online and not halted():
            await loop.run_in_executor(None, fetch_thumb, cam, "latest-" + cam.id, True)
        await asyncio.sleep(POSTER_EVERY)


async def motion(cam):
    m = cam.mcfg
    n = MW * MH
    px = m["px"]
    src = f"{RTSP_LOCAL}/{cam.id}_sub" if cam.sub else f"{RTSP_LOCAL}/{cam.id}"
    args = ["ffmpeg", "-nostdin", "-loglevel", "error", "-rtsp_transport", "tcp",
            "-use_wallclock_as_timestamps", "1", "-i", src,
            "-an", "-vf", f"fps={MFPS},scale={MW}:{MH}:flags=area,format=gray",
            "-f", "rawvideo", "-"]
    loop = asyncio.get_running_loop()
    blank = []  # (start, end) byte ranges zeroed in every frame
    for x0, y0, x1, y1 in m["mask"]:
        for row in range(int(y0 * MH), min(MH, int(y1 * MH + 0.999))):
            blank.append((row * MW + int(x0 * MW), row * MW + min(MW, int(x1 * MW + 0.999))))
    scene_ref, scene_at = None, 0.0   # trap watch: the scene when it was last still
    while True:
        if not cam.online or halted():
            await asyncio.sleep(5)
            continue
        p = await asyncio.create_subprocess_exec(
            *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        procs.add(p)
        prev, streak, ev, last_hit, alerted = None, 0, None, 0.0, False
        bg = slow = None      # the picture as it normally is: a quick and a slow average of the frames
        frames, glob_at = 0, 0.0
        try:
            while True:
                cur = await asyncio.wait_for(p.stdout.readexactly(n), 30)
                if blank:
                    cur = bytearray(cur)
                    for a, b in blank:
                        cur[a:b] = bytes(b - a)
                now = time.time()
                if prev is not None:
                    idx = moved(cur, prev, px, bg if m.get("bg") else None, m.get("bg_px", 22))
                    changed = len(idx)
                    if changed > m["max"] * n:
                        glob_at = now
                    if changed > 0.15 * n:
                        cam.switch_at = now
                    # for ten seconds after a night/day switch the exposure is still settling
                    hit = m["min"] <= changed <= m["max"] * n and now - cam.switch_at > 10
                    streak = streak + 1 if hit else 0
                    if hit:
                        last_hit = now
                        if cam.service_t0:
                            cam.service_seen = now
                    if ev is None and streak >= m["hits"]:
                        t0 = now - (m["hits"] - 1) / MFPS
                        ev = {"id": f"{cam.id}-{int(t0 * 1000)}", "cam": cam.id,
                              "t0": round(t0, 1), "t1": None, "peak": 0,
                              "active": round((m["hits"] - 1) / MFPS, 1), "track": []}
                        events.append(ev)
                        cam.motion = True
                        alerted = False
                        save_events()
                        loop.run_in_executor(None, fetch_thumb, cam, ev["id"])
                    if ev is not None:
                        if hit:   # seconds of actual movement, not time since it began
                            ev["active"] = round(ev["active"] + 1 / MFPS, 1)
                            pos = centroid(cur, prev, px, idx) if len(ev["track"]) < 400 else None
                            if pos:
                                ev["track"].append([round(now - ev["t0"], 1), pos[0], pos[1]])
                        if vision_client:
                            # look from the first moment, and again while it keeps moving
                            if (not ev.get("rat") and now - last_hit < 1
                                    and now - cam.last_review >= VISION.get("every", 30)
                                    and vision_budget_ok()):
                                cam.last_review = now
                                alerted = True      # the check words and sends the alert itself
                                loop.run_in_executor(None, review, cam, ev, loop)
                        if (not alerted and ev["active"] >= ALERTS.get("min_active", 1.0)
                                and alert_due(cam, now)):
                            # no vision, or it was rate-limited for this event: plain motion alert
                            alerted, cam.last_alert = True, now
                            loop.run_in_executor(None, send_alert, cam, ev)
                        if hit:
                            ev["peak"] = max(ev["peak"], round(changed / n * 100, 2))
                        if now - last_hit > m["quiet"] or now - ev["t0"] > m["maxlen"]:
                            ev["t1"] = round(min(last_hit + 1, now), 1)
                            streak = 0
                            if ev.get("rat"):     # the finished visit, with its whole track
                                loop.run_in_executor(None, archive, ev)
                            ev, cam.motion = None, False
                            save_events()
                frames += 1
                if m.get("bg"):
                    bg = blend(bg, cur, m["bg"])
                if frames % MFPS == 1:      # once a second is plenty for the slow one
                    slow = blend(slow, cur, 0.15)
                # trap watch: once a minute while nothing moves, has the still scene changed?
                # Compared as slow averages: two single frames of a still scene differ by as much
                # as the trigger, depending on where each falls between keyframes.
                if (ev is None and vision_client and VISION.get("trap_watch", True) and not cam.service_t0 and not paused()
                        and frames > 20 * MFPS       # not before the slow average has settled
                        and now - last_hit > 10 and now - glob_at > 30 and now - scene_at >= 60):
                    scene_at = now
                    still = bytes(min(255, int(v + 0.5)) for v in slow)
                    diff = n if scene_ref is None else sum(
                        1 for a, b in zip(still, scene_ref) if a - b > px or b - a > px)
                    if scene_ref is None or cam.ref_jpg is None or diff > m["max"] * n:
                        # first look, or the whole picture changed (day/night switch): new reference
                        scene_ref = still
                        loop.run_in_executor(None, refresh_ref, cam)
                    elif (diff >= VISION.get("trap_min_px", 60)
                          # after answers of "nothing changed" in a row, look less often: 5, 10, 20 minutes
                          and now - cam.last_trap >= VISION.get("trap_every", 300) * min(4, 2 ** max(0, cam.trap_idle - 1))
                          and vision_budget_ok()):
                        cam.last_trap, scene_ref = now, still
                        loop.run_in_executor(None, trap_review, cam, loop, diff)
                prev = cur
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, OSError):
            pass
        finally:
            if ev is not None:
                ev["t1"] = round(max(last_hit, ev["t0"]) + 1, 1)
                save_events()
            cam.motion = False
            procs.discard(p)
            try:
                p.kill()
            except ProcessLookupError:
                pass
            await p.wait()
        await asyncio.sleep(8)


# --------------------------------------------------------------------- prune
disk_warned = ""


def storage_state():
    try:
        files = [(e.stat().st_mtime, e.stat().st_size, e.path) for e in os.scandir(REC) if e.name.endswith(".mp4")]
    except OSError:
        files = []
    try:
        du = shutil.disk_usage(REC)
    except OSError:
        du = None
    used = 0
    for root, _, names in os.walk(MISSIONS):
        used += sum(os.path.getsize(os.path.join(root, n)) for n in names)
    return {"rec_gb": round(sum(f[1] for f in files) / 1e9, 2), "files": sorted(files),
            "missions_gb": round(used / 1e9, 2), "free_gb": round(du.free / 1e9, 1) if du else None,
            "disk_gb": round(du.total / 1e9, 1) if du else None,
            "oldest": min((f[0] for f in files), default=None)}


async def prune():
    global events, disk_warned
    while True:
        cut = time.time() - STORAGE.get("retain_days", RETAIN_DAYS) * 86400
        for d, ext in ((REC, ".mp4"), (THUMBS, ".jpg")):
            try:
                for e in os.scandir(d):
                    if e.name.endswith(ext) and e.stat().st_mtime < cut and not e.name.startswith("latest-"):
                        os.unlink(e.path)
            except OSError:
                pass
        st = storage_state()
        cap = STORAGE.get("max_gb")
        if cap:                                    # over the size limit: oldest footage goes first
            total, gone = sum(f[1] for f in st["files"]), 0
            for mt, size, path in st["files"]:
                if total <= cap * 1e9 or time.time() - mt < 900:
                    break
                try:
                    os.unlink(path)
                    total -= size
                    gone += 1
                    cut = max(cut, mt)
                except OSError:
                    pass
            if gone:
                log(f"storage: over {cap} GB, removed the {gone} oldest recordings")
        low = STORAGE.get("alert_free_gb", 20)
        day = time.strftime("%Y-%m-%d", local())
        if low and st["free_gb"] is not None and st["free_gb"] < low and disk_warned != day and cams:
            disk_warned = day
            log(f"storage: only {st['free_gb']} GB free")
            asyncio.get_running_loop().run_in_executor(None, lambda: send_alert(
                cams[0], {"id": "latest-" + cams[0].id, "t0": time.time()}, title="RATTRAP: disk space low",
                message=f"{st['free_gb']} GB free; recordings use {st['rec_gb']} GB. Lower the limits in the admin "
                        "panel or free some space.", force=True))
        keep = [e for e in events if (e["t1"] or e["t0"]) >= cut]
        if len(keep) != len(events):
            events[:] = keep
            save_events()
        await asyncio.sleep(600)


# -------------------------------------------------------------------- status
VISITS = os.path.join(APP, "visitors.json")
visitors = {}        # browser id -> [first seen, last seen]; ids are random, made by the page
visits_dirty = False


def load_visitors():
    global visitors
    try:
        visitors = {k: v for k, v in json.load(open(VISITS)).items()}
    except (OSError, ValueError):
        visitors = {}


def touch_visitor(vid):
    global visits_dirty
    now = time.time()
    v = visitors.get(vid)
    if v is None:
        if len(visitors) >= 100000:
            return
        visitors[vid] = [now, now]
    else:
        v[1] = now
    visits_dirty = True


async def save_visitors():
    global visits_dirty
    while True:
        await asyncio.sleep(60)
        if visits_dirty:
            visits_dirty = False
            try:
                tmp = VISITS + ".tmp"
                with open(tmp, "w") as f:
                    json.dump(visitors, f, separators=(",", ":"))
                os.replace(tmp, VISITS)
            except OSError as e:
                log(f"visitors save failed: {e}")


def audience():
    now = time.time()
    last = [v[1] for v in visitors.values()]
    return {"watching": sum(1 for t in last if now - t < 20),
            "day": sum(1 for t in last if now - t < 86400),
            "week": sum(1 for t in last if now - t < 7 * 86400),
            "total": len(last)}


# ------------------------------------------------------------------- missions
# A mission is one campaign, from the first sighting to "complete". Completing it halts the
# system and freezes everything worth keeping into recordings/missions/<slug>/, with its own
# report page; the live counters then start again from nothing.
MISSIONS = os.path.join(REC, "missions")
MISSION = os.path.join(APP, "mission.json")          # {"n": 1, "start": t or None}
MISSION_NOTES = os.path.join(APP, "mission-notes.json")
DEBRIEF_SCHEMA = {
    "type": "object",
    "properties": {
        "title": {"type": "string"},
        "headline": {"type": "string"},
        "story": {"type": "string"},
        "worked": {"type": "array", "items": {"type": "string"}},
        "differently": {"type": "array", "items": {"type": "string"}},
    },
    "required": ["title", "headline", "story", "worked", "differently"], "additionalProperties": False}


def cut_clip(cam_id, t, secs, out, segs=None):
    """Copy secs of recorded video starting at moment t into out (no re-encode). True if written."""
    segs = [x for x in (segs or footage(cam_id)) if x[0] <= t]
    if not segs:
        return False
    start, end, path = segs[-1]
    if t >= end - 1:
        return False
    subprocess.run(["ffmpeg", "-nostdin", "-loglevel", "fatal", "-y", "-ss", f"{t - start:.2f}", "-i", path,
                    "-t", str(secs), "-c", "copy", "-movflags", "+faststart", out], timeout=120)
    return os.path.exists(out) and os.path.getsize(out) > 20000


def mission_list():
    return load_json(os.path.join(MISSIONS, "index.json"), [])


def mission_now():
    """The mission in progress. Not active between closing one and starting the next."""
    cur = load_json(MISSION, {})
    done = mission_list()
    return {"n": cur.get("n") or len(done) + 1, "name": cur.get("name") or "", "start": cur.get("start"),
            "active": not (done and not cur.get("start"))}


def package_mission(name, outcome, preview=False):
    """Worker thread: build the mission report. Returns its index entry."""
    now = time.time()
    arch = load_json(SIGHTINGS, [])
    cur = load_json(MISSION, {})
    n = cur.get("n") or len(mission_list()) + 1
    start = cur.get("start") or min([e["t0"] for e in arch], default=now)
    name = re.sub(r"[^\w .,'&()#/-]", "", name or cur.get("name") or "").strip()[:60] or f"Mission {n:03d}"
    slug = "preview" if preview else f"{n:03d}-" + (re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")[:40] or "mission")
    d = os.path.join(MISSIONS, slug)
    old = cur.get("slug")           # a reopened mission keeps what its first report saved
    if not preview and old and old != slug and os.path.isdir(os.path.join(MISSIONS, old)) and not os.path.exists(d):
        os.rename(os.path.join(MISSIONS, old), d)
    if preview:
        shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d, exist_ok=True)
    segs = {c.id: footage(c.id) for c in cams}
    intel = build_intel()
    visits = [e for e in arch if e.get("rat") and e.get("kind") != "trap"]
    catches = intel["kills"]["catches"]
    close = [e for e in arch if e.get("kind") == "trap" and not e.get("caught")
             and (e.get("ai") or {}).get("subject") == "trap_sprung_empty" and e["ai"].get("conf") != "low"]
    tn = {t["id"]: t.get("name", "trap") for t in traps()}

    budget = MISSION_CFG.get("max_mb", 150) * 1e6
    size = lambda: sum(e.stat().st_size for e in os.scandir(d) if e.is_file())
    full = [False]

    def keep(ev_id, cam_id, t, pre, secs):
        """Strip, still and clip for one moment; returns which of them exist. Clips stop once the
        report has reached its size limit."""
        got = {}
        for kind, src in (("strip", os.path.join(STRIPS, ev_id + ".jpg")), ("thumb", os.path.join(THUMBS, ev_id + ".jpg"))):
            if os.path.exists(src):
                shutil.copyfile(src, os.path.join(d, f"{ev_id}-{kind}.jpg"))
                got[kind] = True
        if "thumb" not in got:
            f = frame_at(cam_id, t, segs.get(cam_id))
            if f:
                open(os.path.join(d, f"{ev_id}-thumb.jpg"), "wb").write(jpeg_filter(f, "scale=640:-2"))
                got["thumb"] = True
        try:
            out = os.path.join(d, ev_id + ".mp4")
            if not full[0] and not os.path.exists(out) and cut_clip(cam_id, t - pre, secs, out, segs.get(cam_id)):
                if size() > budget:
                    os.unlink(out)
                    full[0] = True
        except Exception:
            pass
        for kind, fn in (("strip", f"{ev_id}-strip.jpg"), ("thumb", f"{ev_id}-thumb.jpg"), ("clip", ev_id + ".mp4")):
            if os.path.exists(os.path.join(d, fn)):     # kept from before a reopen, footage since pruned
                got[kind] = True
        return got

    kills_out = [dict(c, **keep(c["id"], c["cam"], c["t"], 15, 60)) for c in catches]
    close_out = [dict({"id": e["id"], "cam": e["cam"], "t": e["t0"], "trap": e["ai"].get("trap"),
                       "trap_name": tn.get(e["ai"].get("trap")), "desc": e["ai"].get("desc", "")},
                      **keep(e["id"], e["cam"], e["t0"], 15, 60)) for e in close]
    high = []      # the longest visits, best first, for as long as their clips fit (ten at least, as stills)
    for k, e in enumerate(sorted(visits, key=lambda e: -(e.get("active") or 0))[:24]):
        if full[0] and k >= 10:
            break
        got = keep(e["id"], e["cam"], e["t0"], 2, min(30, int((e.get("t1") or e["t0"]) - e["t0"]) + 6))
        if got.get("clip") or (got.get("thumb") and k < 10):
            high.append(dict({"id": e["id"], "cam": e["cam"], "t": e["t0"], "active": e.get("active"),
                              "desc": (e.get("ai") or {}).get("desc", "")}, **got))
    high.sort(key=lambda h: h["t"])
    maps = []
    for c in cams:
        src = os.path.join(THUMBS, f"latest-{c.id}.jpg")
        if os.path.exists(src):
            shutil.copyfile(src, os.path.join(d, f"map-{c.id}.jpg"))
            maps.append(c.id)
    # one row per night (a night runs noon to noon, local time)
    nights = {}
    for e in visits + [e for e in arch if e.get("caught")] + close:
        k = time.strftime("%Y-%m-%d", local(e["t0"] - 12 * 3600))
        r = nights.setdefault(k, {"date": k, "hours": [0] * 24, "visits": 0, "caught": 0, "close": 0})
        if e.get("caught"):
            r["caught"] += 1
        elif e.get("kind") == "trap":
            r["close"] += 1
        else:
            r["visits"] += 1
            r["hours"][local(e["t0"]).tm_hour] += 1
    usage_roll()
    days = {time.strftime("%Y-%m-%d", local(start + k * 86400)) for k in range(int((now - start) / 86400) + 2)}
    usd = sum(v["usd"] for k, v in usage.get("history", {}).items() if k in days) + (usage["usd"] if usage["day"] in days else 0)
    first = min([e["t0"] for e in visits], default=None)
    totals = {"nights": max(1, len(nights)), "visits": len(visits), "close_calls": len(close), "caught": len(catches),
              "hunt_hours": round((catches[0]["t"] - first) / 3600, 1) if catches and first else None,
              "ai_usd": round(usd, 2), "traps": len(traps())}
    stats = intel["stats"]["all"]
    debrief = None
    if vision_client:
        try:
            hm = lambda t: time.strftime("%a %H:%M", local(t))
            facts = (
                f"Outcome: {'mission complete' if outcome == 'complete' else 'ended without a catch'}. "
                f"{totals['nights']} night(s) on watch, {totals['visits']} confirmed rodent visits, "
                f"{totals['close_calls']} trap(s) fired empty, {totals['caught']} caught. Peak hour {stats['peak_hour']}:00.\n"
                "Traps (passes nearby / hands-on visits / result / bait): "
                + "; ".join(f"{t['id']} {t['name']}: {t['passes']}/{t['touched']}/{t['result']}/{t.get('bait') or 'bait not recorded'}"
                            for t in stats["traps"]) + "\n"
                "Catches: " + ("; ".join(f"{hm(c['t'])} at {c.get('trap_name') or 'unknown trap'} after {c['sightings_before']} sightings: {c['desc']}"
                                         for c in catches) or "none") + "\n"
                "Close calls: " + ("; ".join(f"{hm(c['t'])} {c.get('trap_name') or ''}: {c['desc']}" for c in close_out) or "none") + "\n"
                "Notable visits: " + "; ".join(f"{hm(h['t'])}: {h['desc']}" for h in high[:8]))
            frames = [open(os.path.join(d, f"map-{c}.jpg"), "rb").read() for c in maps[:2]]
            debrief = ask(frames, "You are writing the debrief for a finished rodent-trapping job, for the person who ran it and for "
                          "anyone doing the next one. The images are the cameras' views of the trap area. The record:\n" + facts +
                          "\nWrite: `title`, a case-file nickname for this job in 2-5 words, in the spirit of a pulp detective "
                          "story and drawn from what actually happened or where (for example 'The Back Seat Bandit'); "
                          "`headline`, under 10 words, a little celebratory if something was caught; `story`, 2-3 plain "
                          "sentences telling what happened in order; `worked`, 2-4 short points on what worked, each grounded in "
                          "the record; `differently`, 2-4 short concrete points on what to do differently next time. Use only "
                          "what the record and images show; where bait was not recorded, say nothing about bait.",
                          DEBRIEF_SCHEMA, model=VISION.get("track_model", "claude-opus-5-5"), effort="medium")
        except Exception as e:
            log(f"mission debrief failed: {str(e)[:160]}")
    out = {"n": n, "slug": slug, "name": name, "outcome": outcome, "preview": preview, "start": start, "end": now,
           "utc_offset": ALERTS.get("utc_offset", 0), "cams": [{"id": c.id, "label": c.label} for c in cams], "maps": maps,
           "totals": totals, "kills": kills_out, "close_calls": close_out, "highlights": high,
           "nights": [nights[k] for k in sorted(nights)], "stats": stats, "traps": traps(),
           "tracks": [{"cam": e["cam"], "track": e["track"]} for e in visits if e.get("track")][-600:], "debrief": debrief}
    save_json(os.path.join(d, "mission.json"), out)
    out["size_mb"] = round(size() / 1e6, 1)
    save_json(os.path.join(d, "mission.json"), out)
    entry = {"n": n, "slug": slug, "name": name, "outcome": outcome, "start": start, "end": now,
             "caught": totals["caught"], "visits": totals["visits"], "nights": totals["nights"],
             "title": (debrief or {}).get("title", "")[:60]}
    if not preview:
        save_json(os.path.join(MISSIONS, "index.json"), mission_list() + [entry])
        shutil.copyfile(SIGHTINGS, os.path.join(d, "sightings.json")) if os.path.exists(SIGHTINGS) else None
        save_json(SIGHTINGS, [])
        try:
            os.unlink(ADVICE)
        except OSError:
            pass
        for c in cams:
            c.caught_at = 0.0
        save_json(MISSION, {"n": n + 1, "start": None})
        build_intel()
    log(f"mission {'preview' if preview else 'packaged'}: {slug} ({totals['caught']} caught, {totals['visits']} visits)")
    return entry


# --------------------------------------------------------------------- admin
PRODUCT_SCHEMA = {
    "type": "object",
    "properties": {
        "found": {"type": "boolean"},
        "source": {"type": "string", "enum": ["page", "search", "name_only"]},
        "name": {"type": "string"}, "brand": {"type": "string"},
        "type": {"type": "string", "enum": ["snap", "cage", "tube", "bait_station", "glue", "other"]},
        "target": {"type": "string", "enum": ["rat", "mouse", "both", "unknown"]},
        "mechanism": {"type": "string"},
        "long_side_cm": {"type": "number"},
        "reusable": {"type": "string", "enum": ["yes", "no", "unknown"]},
        "kills": {"type": "string", "enum": ["yes", "no", "unknown"]},
        "bait_tips": {"type": "string"}, "placement_tips": {"type": "string"},
    },
    "required": ["found", "source", "name", "brand", "type", "target", "mechanism", "long_side_cm",
                 "reusable", "kills", "bait_tips", "placement_tips"],
    "additionalProperties": False,
}


def product_lookup(url):
    """Details of a trap from its shop page. The model fetches the page itself (shops block
    plain scripts); if it cannot, it searches for the product named in the link."""
    if not re.match(r"https?://[\w.-]+/", url) or len(url) > 600:
        raise ValueError("that does not look like a web link")
    prompt = (f"This is a shop link to a rodent trap or bait product: {url}\n"
              "Fetch the page. If it will not load, work out the product from the words and codes in the link "
              "and search the web for it. Then describe the product. `source`: `page` if you read the product "
              "page, `search` if you found it by searching, `name_only` if you could only go by the link text. "
              "`found` false if you cannot tell what product it is. `long_side_cm`: the trap's longest side in "
              "centimetres (0 if unknown). `mechanism`: under 12 words. `bait_tips` and `placement_tips`: one "
              "sentence each, from the maker's instructions where you have them. Say nothing you did not find.")
    msgs = [{"role": "user", "content": prompt}]
    client = vision_client.with_options(timeout=150.0)
    for _ in range(4):
        r = client.messages.create(
            model=VISION.get("model", "claude-sonnet-5-5"), max_tokens=3000, messages=msgs,
            tools=[{"type": "web_fetch_20260318", "name": "web_fetch", "max_uses": 3},
                   {"type": "web_search_20260318", "name": "web_search", "max_uses": 3}],
            output_config={"effort": "low", "format": {"type": "json_schema", "schema": PRODUCT_SCHEMA}})
        pin, pout = PRICES.get(VISION.get("model", "claude-sonnet-5-5"), PRICES["claude-sonnet-5-5"])
        usage_roll()
        usage["usd"] = round(usage["usd"] + (r.usage.input_tokens * pin + r.usage.output_tokens * pout) / 1e6, 5)
        save_usage()
        if r.stop_reason == "pause_turn":
            msgs.append({"role": "assistant", "content": r.content})
            continue
        break
    if r.stop_reason != "end_turn":
        raise RuntimeError(f"stopped: {r.stop_reason}")
    out = json.loads([b.text for b in r.content if b.type == "text"][-1])
    out["url"] = url
    return out


TRAP_FIELDS = {"name": 60, "type": 20, "bait": 80, "notes": 300, "url": 600}
STATUSES = ("armed", "sprung", "caught", "unsure", "missing")
bad_logins = []


def admin_ok(head):
    """True if the request carries the admin password. Five wrong tries lock it for a minute."""
    pw = ADMIN.get("password")
    now = time.time()
    bad_logins[:] = [t for t in bad_logins if now - t < 60]
    if not pw or len(bad_logins) >= 5:
        return False
    m = re.search(rb"\r\nauthorization: *bearer +([^\r\n]+)", head, re.I)
    import hmac
    if m and hmac.compare_digest(m.group(1).strip(), pw.encode()):
        return True
    bad_logins.append(now)
    return False


def admin_state():
    usage_roll()
    tests = load_json(os.path.join(APP, "vision-usage-tests.json"), {})
    return {"review": reviewable() if vision_client else [], "lessons": len(load_json(CORRECTIONS, [])),
            "traps": traps(), "cams": [{"id": c.id, "label": c.label, "online": c.online,
                                        "servicing": bool(c.service_t0), "caught": bool(c.caught_at)} for c in cams],
            "spend": {"day": usage["day"], "usd": usage["usd"], "checks": usage["checks"],
                      "limit": max(VISION.get("max_usd_per_day", 1.0), (VISION.get("boost") or {}).get("usd", 0)
                                   if (VISION.get("boost") or {}).get("day") == usage["day"] else 0), "history": usage.get("history", {}),
                      "tests_usd": tests.get("usd", 0), "tests_day": tests.get("day"),
                      "daily_limit": VISION.get("max_usd_per_day", 1.0),
                      "checks_limit": int(VISION.get("max_per_day", 200)),
                      "month": usage["day"][:7], "month_day": int(usage["day"][8:]),
                      "month_days": calendar.monthrange(int(usage["day"][:4]), int(usage["day"][5:7]))[1],
                      "month_usd": round(usage["usd"] + sum(v["usd"] for k, v in usage.get("history", {}).items()
                                                            if k[:7] == usage["day"][:7]), 2),
                      "month_budget": VISION.get("month_budget")},
            "vision": bool(vision_client), "channels": channels_ready(), "jobs": len(track_jobs), "now": time.time(),
            "settings": setting_list(), "storage": dict({k: v for k, v in storage_state().items() if k != "files"},
                            retain_days=STORAGE.get("retain_days", RETAIN_DAYS), max_gb=STORAGE.get("max_gb"),
                            alert_free_gb=STORAGE.get("alert_free_gb", 20), mission_mb=MISSION_CFG.get("max_mb", 150)),
            "missions": mission_list(), "mission": mission_now(), "notes": load_json(MISSION_NOTES, {}),
            "preview": os.path.exists(os.path.join(MISSIONS, "preview", "mission.json")),
            "pause": dict(PAUSE) if paused() else None}


async def admin(path, head, body, loop):
    """The admin API: (status code, dict)."""
    if not ADMIN.get("password"):
        return 403, {"error": "no admin password is set in cams.json"}
    if not admin_ok(head):
        return 401, {"error": "wrong password" if len(bad_logins) < 5 else "too many tries; wait a minute"}
    try:
        req = json.loads(body) if body else {}
    except ValueError:
        return 400, {"error": "bad request"}
    if path == "/_admin/state":
        return 200, admin_state()
    if path == "/_admin/test-alert":
        res = {}
        if not channels_ready():
            return 400, {"error": "no notification service is set up"}
        await loop.run_in_executor(None, lambda: send_alert(
            cams[0], {"id": "latest-" + cams[0].id, "t0": time.time()}, test=True, results=res))
        return 200, {"results": res}
    if path == "/_admin/settings":
        if not isinstance(req.get("set"), dict):
            return 400, {"error": "bad request"}
        err = settings_save(req["set"])
        return (400, {"error": err}) if err else (200, admin_state())
    if path == "/_admin/pause":
        m = req.get("minutes", 0)
        if not isinstance(m, (int, float)) or m < 0 or m > 60 * 24 * 60:
            return 400, {"error": "bad duration"}
        set_pause(m, bool(req.get("halt")))
        return 200, admin_state()
    if path == "/_admin/resume":
        resume()
        return 200, admin_state()
    if path in ("/_admin/mission/preview", "/_admin/mission/complete"):
        final = path.endswith("complete")
        outcome = "ended" if req.get("outcome") == "ended" else "complete"
        if final:
            if halted() and not load_json(MISSION, {}).get("start") and mission_list():
                return 400, {"error": "the last mission is already closed; resume to start the next"}
            set_pause(0, halt=True)
            await asyncio.sleep(6)          # let the recorders close their files
        try:
            entry = await loop.run_in_executor(None, package_mission, str(req.get("name", "")), outcome, not final)
        except Exception as e:
            log(f"mission packaging failed: {e!r}"[:300])
            return 500, {"error": "packaging failed: " + str(e)[:160]}
        if final and str(req.get("notes", "")).strip():
            save_json(MISSION_NOTES, dict(load_json(MISSION_NOTES, {}), **{entry["slug"]: str(req["notes"])[:2000]}))
        return 200, dict(admin_state(), done=entry)
    if path == "/_admin/mission/start":
        cur = mission_now()
        if cur["active"]:
            return 400, {"error": "a mission is already running"}
        nm = re.sub(r"[^\w .,'&()#/-]", "", str(req.get("name", ""))).strip()[:60]
        save_json(MISSION, {"n": cur["n"], "start": round(time.time(), 1), "name": nm})
        resume()
        log(f"mission {cur['n']} started" + (f": {nm}" if nm else ""))
        return 200, admin_state()
    if path == "/_admin/mission/reopen":
        done = mission_list()
        if mission_now()["active"] or not done:
            return 400, {"error": "there is no closed mission to reopen"}
        last = done[-1]
        saved = os.path.join(MISSIONS, last["slug"], "sightings.json")
        if not os.path.exists(saved):
            return 400, {"error": "that mission's record is missing"}
        with arch_lock:
            shutil.copyfile(saved, SIGHTINGS)
        save_json(os.path.join(MISSIONS, "index.json"), done[:-1])
        save_json(MISSION, {"n": last["n"], "start": last["start"], "name": last["name"], "slug": last["slug"]})
        for e in load_json(SIGHTINGS, []):
            if e.get("caught"):
                for c in cams:
                    if c.id == e["cam"] and any(t.get("status") == "caught" for t in traps_for(c.id)):
                        c.caught_at = max(c.caught_at, e["t0"])
        resume()
        loop.run_in_executor(None, build_intel)
        log(f"mission {last['n']} reopened: {last['name']}")
        return 200, admin_state()
    if path == "/_admin/mission/notes":
        if not any(m["slug"] == req.get("slug") for m in mission_list()):
            return 404, {"error": "no such mission"}
        save_json(MISSION_NOTES, dict(load_json(MISSION_NOTES, {}), **{req["slug"]: str(req.get("notes", ""))[:2000]}))
        return 200, {"ok": True}
    if path == "/_admin/recalibrate":
        if paused():
            return 400, {"error": "paused; resuming recalibrates by itself"}
        open(os.path.join(APP, "recalibrate"), "w").close()
        return 200, {"ok": True, "note": "recalibrating; allow up to six minutes for the footage to be written"}
    if path == "/_admin/product":
        if not vision_client:
            return 400, {"error": "the AI key is not configured"}
        try:
            return 200, await loop.run_in_executor(None, product_lookup, str(req.get("url", "")).strip())
        except Exception as e:
            return 502, {"error": str(e)[:200]}
    if path == "/_admin/correct":
        if not vision_client:
            return 400, {"error": "corrections teach the AI, so they need an AI key: set one under Settings"}
        e = next((e for e in events if e["id"] == req.get("id")), None)
        if e is None or req.get("to") not in ("nothing", "rodent"):
            return 404, {"error": "no such event"}
        note = re.sub(r"[\x00-\x1f]", " ", str(req.get("note") or "")).strip()[:160]
        await loop.run_in_executor(None, correct, e, req["to"], note)
        save_events()
        return 200, admin_state()
    if path == "/_admin/trap":
        data = load_json(TRAPS, {"traps": []})
        t = next((t for t in data["traps"] if t["id"] == req.get("id")), None)
        if t is None:
            return 404, {"error": "no such trap"}
        if req.get("delete"):
            data["traps"].remove(t)
        else:
            now = time.time()
            for k, n in TRAP_FIELDS.items():
                if k in req:
                    v = str(req[k] or "").strip()[:n]
                    if k == "bait" and v != t.get("bait", ""):
                        t["baited_at"] = round(now, 1)
                    if v or k in t:
                        t[k] = v
            if req.get("status") in STATUSES and req["status"] != t.get("status"):
                t["status"], t["since"] = req["status"], round(now, 1)
            if isinstance(req.get("product"), dict):
                t["product"] = {k: req["product"].get(k) for k in PRODUCT_SCHEMA["properties"]}
                cm = req["product"].get("long_side_cm")
                if isinstance(cm, (int, float)) and 3 <= cm <= 150:
                    t["cm"] = round(cm, 1)
            elif req.get("product") is None and "product" in req:
                t.pop("product", None)
        save_json(TRAPS, data)
        loop.run_in_executor(None, build_intel)
        return 200, {"ok": True, "traps": data["traps"]}
    return 404, {"error": "not found"}


def status():
    return {"now": time.time(), "audience": audience(), "paused": paused(), "halted": halted(),
            "mission": {k: v for k, v in mission_now().items() if k != "start"}, "cams": [
        {"id": c.id, "label": c.label, "online": c.online, "since": c.since,
         "rtt_ms": c.rtt and round(c.rtt, 1), "rec": recording(c) and not halted(), "motion": c.motion and not halted()}
        for c in cams]}


async def http(r, w):
    try:
        head = await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 5)
        target = head.split(b" ", 2)[1:2]
        path, _, query = (target[0].decode("latin1") if target else "").partition("?")
        if path.startswith("/_admin/"):
            m = re.search(rb"\r\ncontent-length: *(\d+)", head, re.I)
            n = min(int(m.group(1)), 20000) if m else 0
            body = await asyncio.wait_for(r.readexactly(n), 10) if n else b""
            code, out = await admin(path, head, body, asyncio.get_running_loop())
            out = json.dumps(out).encode()
            w.write(b"HTTP/1.1 %d X\r\nContent-Type: application/json\r\nCache-Control: no-store\r\n"
                    b"Connection: close\r\nContent-Length: %d\r\n\r\n" % (code, len(out)) + out)
            await w.drain()
            return
        ok = path == "/_status"
        # the page sends ?v=<its random id> while it is on screen
        m = re.fullmatch(r"v=([a-f0-9]{16})", query)
        if ok and m:
            touch_visitor(m.group(1))
        body = json.dumps(status()).encode() if ok else b"{}"
        w.write(b"HTTP/1.1 %s\r\nContent-Type: application/json\r\nCache-Control: no-store\r\n"
                b"Connection: close\r\nContent-Length: %d\r\n\r\n"
                % (b"200 OK" if ok else b"404 Not Found", len(body)) + body)
        await w.drain()
    except Exception:
        pass
    finally:
        w.close()


async def shutdown():
    # SIGTERM lets ffmpeg write the MP4 index; a killed segment is unplayable
    for p in list(procs):
        try:
            p.terminate()
        except ProcessLookupError:
            pass
    for _ in range(40):
        if all(p.returncode is not None for p in procs):
            break
        await asyncio.sleep(0.1)
    os._exit(0)


async def main():
    load()
    load_visitors()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda: asyncio.ensure_future(shutdown()))
    for e in load_json(SIGHTINGS, []):      # a restart must not forget a catch
        if e.get("caught"):
            for c in cams:
                here = traps_for(c.id)
                tracked = any("status" in t for t in here)
                if c.id == e["cam"] and (not tracked or any(t.get("status") == "caught" for t in here)):
                    if "cleared" not in e:
                        c.caught_at = max(c.caught_at, e["t0"])
                elif c.id == e["cam"] and "cleared" not in e:
                    # its trap no longer holds it and nobody noted when it went: the trap's last change
                    t = next((t for t in traps() if t["id"] == (e.get("ai") or {}).get("trap")), None)
                    e["cleared"] = max(e["t0"] + 60, (t or {}).get("since") or time.time())
                    archive(e)
    log("cameras: " + ", ".join(f"{c.id} ({c.mac}, last {c.ip})" for c in cams))
    server = await asyncio.start_server(http, "0.0.0.0", PORT)
    loop.run_in_executor(None, build_intel)
    tasks = [server.serve_forever(), prune(), save_visitors(), reporter(), memguard(), tracker()]
    for c in cams:
        tasks += [watch(c), record(c), motion(c), poster(c), listen(c)]
    async with server:
        await asyncio.gather(*tasks)


if "--test-alert" in sys.argv:
    load()
    for c in cams:
        send_alert(c, {"id": "latest-" + c.id, "t0": time.time()}, test=True)
        break
elif "--map-traps" in sys.argv:
    # propose where the traps are in each camera's view; writes traps.proposed.json and a preview image
    load()
    schema = {"type": "object", "properties": {"traps": {"type": "array", "items": {
        "type": "object",
        "properties": {"name": {"type": "string"},
                       "type": {"type": "string", "enum": ["snap", "cage", "tube", "bait_station", "glue", "other"]},
                       "x0": {"type": "integer"}, "y0": {"type": "integer"},
                       "x1": {"type": "integer"}, "y1": {"type": "integer"}},
        "required": ["name", "type", "x0", "y0", "x1", "y1"], "additionalProperties": False}}},
        "required": ["traps"], "additionalProperties": False}
    found, letter = [], 65
    for c in cams:
        frame = grab_frame(c)
        got = ask([frame], f"This {FW}x{FH} image is from a camera watching rodent traps. List every rodent trap or bait "
                           "station you can see, with a tight bounding box in absolute pixel coordinates on this image "
                           "(x0,y0 top-left, x1,y1 bottom-right) and a short name saying which one it is "
                           "(e.g. 'Snap trap, lower left').", schema)["traps"]
        boxes = []
        for t in got:
            box = [round(max(0, min(1, v)), 3) for v in (t["x0"] / FW, t["y0"] / FH, t["x1"] / FW, t["y1"] / FH)]
            found.append({"id": chr(letter), "name": t["name"], "type": t["type"], "views": {c.id: box}})
            boxes.append(f"drawbox=x={t['x0']}:y={t['y0']}:w={t['x1'] - t['x0']}:h={t['y1'] - t['y0']}:color=lime:t=4")
            print(c.id, chr(letter), t["type"], t["name"], box)
            letter += 1
        if boxes:
            out = subprocess.run(["ffmpeg", "-nostdin", "-loglevel", "error", "-f", "mjpeg", "-i", "pipe:0", "-vf",
                                  ",".join(boxes), "-q:v", "4", "-frames:v", "1", "-f", "mjpeg", "pipe:1"],
                                 input=frame, capture_output=True).stdout
            os.makedirs(THUMBS, exist_ok=True)
            open(os.path.join(THUMBS, f"trapmap-{c.id}.jpg"), "wb").write(out)
    save_json(os.path.join(APP, "traps.proposed.json"), {"traps": found})
    print("wrote traps.proposed.json - check thumbs/trapmap-<cam>.jpg, merge traps seen by two cameras into one "
          "entry with two views, then save as traps.json")
elif "--recalibrate" in sys.argv:
    # ask the running service to take stock of the traps now
    open(os.path.join(APP, "recalibrate"), "w").close()
    print("asked the service to recalibrate the traps; watch the log")
elif "--test-report" in sys.argv:
    load()
    for c in cams:
        c.online = True
    print("\n".join(morning(send="--send" in sys.argv)))
elif "--test-vision" in sys.argv:
    load()
    for c in cams:
        try:
            print(c.id, classify([grab_frame(c)], c) if vision_client else "vision is not configured")
        except Exception as e:
            print(c.id, "failed:", str(e)[:300])
else:
    asyncio.run(main())
