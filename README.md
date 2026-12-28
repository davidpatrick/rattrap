# RATTRAP

<img src="assets/rattrap-144.png" width="72" align="right" alt="">

A self-hosted, retro-terminal camera console for catching whatever is moving
around your house at night. Point it at one or more RTSP cameras and you get a
single web page with live low-latency video, 24/7 recording with a scrubbable
timeline, motion detection, and push alerts — all running on your own box, no
cloud.

Built for a pair of TP-Link Tapo cameras and a rat problem; works with any
camera that offers an RTSP stream.

## What it does

- **Live view** of every camera side by side over WebRTC (via
  [go2rtc](https://github.com/AlexxIT/go2rtc)), with pinch/scroll zoom,
  snapshots, fullscreen and one-tap audio.
- **24/7 recording** to 5-minute MP4 segments, pruned after 7 days.
- **Playback timeline** per day with 24h / 6h / 1h / 10m zoom: green where
  footage exists, amber where motion was detected, red where a rodent was
  seen. Drag to scrub, jump event to event, 1-8x speed.
- **Motion detection** on each camera's low-res stream (frame differencing
  against both the last frame and a running average of the picture — a few
  percent of one CPU core per camera), with a thumbnail per event. The average
  is what makes it ignore the "pulse" a low-bitrate stream shows on fine detail
  at every keyframe: on a wire cage trap that pulse alone looked like motion
  about every four minutes, day and night.
- **Optional AI rodent check**: a vision model looks at each motion event and
  flags the ones with an actual rat or mouse in view.
- **INTEL tab**: heatmap of rodent movement, a scoreboard per trap, and
  trap-placement suggestions.
- **Installable**: add it to a phone's home screen and it opens full-screen with
  its own icon.
- **Push alerts** through [Pushover](https://pushover.net), with the snapshot
  attached and a link that opens that moment in playback. Cooldown, minimum
  duration, active hours and per-camera on/off.
- **Follows cameras by MAC address**, so a camera that reconnects on a new DHCP
  address is picked up automatically.
- **Honest status lights**: online/offline, recording, motion, link latency and
  uptime come from the server, not from the page.
- **Visitor counter**: who is watching now, plus distinct visitors over 24h /
  7 days / all time (random browser ids only, no IP addresses stored).

## How it fits together

```
cameras (RTSP) ──► go2rtc ──► WebRTC ──► browser
                     │
                     └──► rattrap service ──► recordings/*.mp4, events.json, thumbs/
                              │   (ffmpeg record + motion, MAC tracking, alerts, /_status)
browser ──► nginx ──► static UI, /clips/ (recordings), /status, /api/ws (go2rtc player socket only)
```

| Path | What |
|---|---|
| `service/rattrap.py` | The whole back end: one stdlib-only Python file plus ffmpeg |
| `web/index.html` | The whole UI: one HTML file, no build step |
| `web/video-rtc.js`, `web/video-stream.js` | go2rtc's player components |
| `nginx/` | nginx config for the UI container |
| `docker-compose.yml` | Runs go2rtc, the service and nginx |

## Quick start

Needs Docker on a Linux host on the same LAN as the cameras.

```bash
git clone https://github.com/davidpatrick/rattrap && cd rattrap
mkdir -p config/rattrap config/go2rtc recordings
cp service/cams.example.json config/rattrap/cams.json
chmod 600 config/rattrap/cams.json
$EDITOR config/rattrap/cams.json      # your cameras; see below
docker compose up -d --build
```

Open `http://<host>:8099`.

### cams.json

One entry per camera. `{ip}` in the URLs is filled in by the service as it
tracks the camera.

| Field | Meaning |
|---|---|
| `id` | Short name used in file names and stream names (`cam1`) |
| `label` | What the UI shows (`CAM 01`) |
| `mac` | The camera's MAC address; this is how it is found on the network |
| `ip` | Optional starting hint; the service finds it by MAC anyway |
| `src` | Main RTSP stream, recorded and shown live |
| `sub` | Low-res RTSP stream used for motion detection and thumbnails (optional, but much cheaper than decoding the main stream) |
| `alerts` | `false` silences push alerts for this camera |
| `motion` | Per-camera overrides of the `MOTION` settings at the top of `rattrap.py` (sensitivity, masks, event length) |

Percent-encode special characters in passwords (`!` is `%21`).

For Tapo cameras: create a *Camera Account* in the Tapo app (Advanced Settings),
then use `rtsp://USER:PASS@{ip}:554/stream1` (main) and `/stream2` (sub).

### Alerts

The optional `alerts` block sends a Pushover notification once motion has lasted
`min_active` seconds of actual movement, at most once per camera per `cooldown`
seconds. With the rodent check on, the default (`"on": "rodent"`) is to push only
for rodents and for things the check cannot identify, and to stay silent when it
sees nothing or a person; `"on": "all"` pushes for every motion event.
`hours: [22, 7]` limits alerts to 10pm-7am (`utc_offset` is your offset from
UTC); `null` means always. `url` is your site's public address, used for the
"replay" link. Test with:

```bash
docker compose exec rattrap python /opt/rattrap/rattrap.py --test-alert
```

### Rodent check (optional)

Add a `vision` block and every motion event is shown to a Claude vision model,
which answers one question: is a rat or mouse actually in view? Events it says
yes to are flagged as sightings (red on the timeline, counted by the eyes counter in the header) and
alerted as "RAT on CAM 01"; everything else is still logged as motion, with a
one-line description of what moved.

```json
"vision": {"api_key": "sk-ant-...", "model": "claude-sonnet-5-5",
           "every": 30, "max_per_day": 200}
```

Each check sends three frames scaled to 1280 px — the instant motion starts,
then 1.5 and 3 seconds later — about 4,900 input tokens. A check runs when an
event starts and again while it keeps moving, at most once per camera per
`every` seconds and `max_per_day` times a day
in total, so the cost is bounded.

#### Trap watch

Motion detection cannot see a catch: a snap trap fires in an instant and what it
holds does not move. So once a minute, while nothing is moving, the service
compares the still scene with the last one it saw (locally, for free). If enough
has changed, the vision model is shown the before and after frames and says what
happened: a rodent caught, a trap sprung empty, bait gone, a trap moved. A catch
is alerted as "CAUGHT on CAM 01" and a sprung trap as "Trap sprung"; the rest
are logged in the events list under Playback. At most one comparison per camera per `trap_every`
seconds (300); `trap_min_px` (60) is how much of the 320x180 detection frame
must differ; `"trap_watch": false` turns it off.

#### Cost and the daily limit

Every vision call is counted, with its cost estimated from the tokens it used.
Two limits apply per local day, whichever is hit first: `max_per_day` calls
(200) and `max_usd_per_day` dollars (1.00). When a limit is reached you get one
push saying so; until midnight the rodent check and trap watch stop and motion
alerts go out without a verdict. Nothing else stops working. Rough costs on the
default model: a rodent check (three frames) about 1 cent, a trap comparison
(two frames) about 0.7 cents. Usage is kept in `vision-usage.json` and reported
each morning. Set a spend limit on the API key's workspace as well; the limits
here are estimates made by this service, not a billing guarantee.

#### Which model

We compared three models on the same live frames: infrared night footage of a
car interior, one camera on an empty wire cage trap with a bait card inside,
the other on a floor with snap traps. No rodent was present in any frame
(checked by eye). Frames were scaled to 1280 px (about 1,600 input tokens each;
at full 2560x1440 they cost about 5,200).

| Model | Empty cage trap | Floor with snap traps | Cost per check (2 frames, as tested) |
|---|---|---|---|
| `claude-opus-5-5` | correct: "empty wire cage trap, no rodent visible" | correct | ~1.5 cents |
| `claude-sonnet-5-5` | correct: "trap appears empty" | correct | ~0.7 cents |
| `claude-haiku-5-5` | **wrong on two of three runs**: reported a rodent in the trap (the bait card); "unclear" on the third | correct | ~0.03 cents |

Sonnet matched Opus at half the price and is the default. (A check now sends
three frames, so expect roughly 1.5 times these per-check figures.) Haiku is fifty times
cheaper but its false alarms on the baited trap would make a "RAT" alert
meaningless. This is a small test — two scenes, a handful of runs, and no frame
with a real rodent in it — so it shows which models stay quiet on an empty
trap, not how reliably any of them spots a rat. Run `--test-vision` against
your own cameras before trusting it. Set `"model"` to change it.

`rat_cooldown` (600 s) spaces out rodent alerts; `rat_priority` (default 1, high)
sets their Pushover priority. Test with:

```bash
docker compose exec rattrap python /opt/rattrap/rattrap.py --test-vision
```

Frames leave your network for this check; leave the block out to keep
everything local.

### Snap listening

A snap trap firing is the loudest thing in the room. The service listens to each
camera's microphone (free, computed locally) and, on a sharp loud bang, compares
the traps before and after on every camera within about three seconds instead of
waiting for the next still-scene check. The comparison is told a snap was heard.

Measured on a real snap two metres from the camera: 20 ms loudness of about
14,000 (16-bit scale) against a background of 8, while rodents moving about
reached 700 to 5,000. The trigger is `snap_level` (3000) and at least 30 times
the background, so a few other bangs a night also trigger a look; the vision
check dismisses those for about a cent each. `"snap": false` turns it off.

What the first real nights taught the trap watch:

- A live rat sitting next to a trap is `animal_present`, not a catch, and a
  reported catch is looked at again 20 seconds later before any alert goes out.
- The first real catch was missed for five hours. The rat dragged the trap to
  the edge of the view, and every check, judged on its own, said "a rodent is
  in view, free". Three changes fixed it on the recorded frames:
  the check now gets a 2x close-up of the part of the scene that changed; it is
  told what is already known (a snap was heard N minutes ago, the last N checks
  of this still scene each found an animal); and if three checks in a row over
  ten minutes find an animal in a scene where nothing moves, that is counted as
  a catch whatever the model says.
- After a catch is reported the model is told so, and the body lying in view
  stops triggering new checks.
- Before a catch is announced the model is shown the same view from hours
  earlier: if the "animal" was already lying there, it is not a catch. (A clump
  of debris beside a sprung trap, unchanged for days, was announced as one when
  the midday sun crossed it.)

A car door is as loud as a trap, so loudness alone is not the test: the bang
must also be sharp. A door is a low thump (measured sharpness 0.00-0.05 on 28
of 35 daytime bangs), a trap firing a crack (0.17 and 0.85 on the two real
ones on record); `snap_sharp` (default 0.08) is the line between them.

One sharp click is the camera's own: its filter clacks, right beside the
microphone, each time it switches between night and day vision. At dawn and
dusk that read as a snap, and comparing a night picture with a day one then
had the model report a cage door as closed. A bang within seconds of most of
the picture changing at once is ignored.

By day the microphones hear doors, traffic and people. Three bangs in half an
hour that moved nothing switch snap-triggered checks off for 30 minutes; the
motion-based trap watch carries on. `vision.boost` (`{"day": "YYYY-MM-DD",
"usd": N}`) raises the daily limit for one day only.

### Trap tracking

Every trap in `traps.json` carries a `status` (armed, sprung, caught, unsure,
missing) and its current position, and both are kept up to date from the
footage, with no markers on the traps:

- **After a snap is heard and the quick trap check sees any change**, once the recording of that minute has been written,
  13 full-size frames from 3 s before to 50 s after are shown to a stronger
  model (`track_model`, default `claude-opus-5-5`) with the traps' last known
  boxes. It follows each trap from frame to frame, says which one fired, where
  each ended up and what state it is in. The frames are cropped to the part of
  the view that changed, at double size: at normal size both models tested
  named the wrong trap. If the footage shows a catch the trap watch did not
  call, the catch is logged and alerted then.
- **When a person is seen at the traps**, trap alerts are put on hold. Two
  minutes after the view goes quiet, the visit's footage is used to recalibrate:
  positions, statuses, new or removed traps, and whether a caught animal is
  gone (which ends the rule that ignores its body). `--recalibrate` asks for
  the same on demand.

Replayed on the first real night (a snap that threw two traps, then a catch
where the rat dragged the trap across the view) it named the right trap both
times and ended with the right states. A track costs about 9 cents. Telling an
armed snap trap from a sprung one that has not moved is still a judgement from
its shape; `unsure` is a legitimate answer.

The INTEL tab shows "N of M traps armed", a status per trap on the scoreboard,
and the status as the colour of each trap's outline on the map; the morning
report carries the same line.

### Play-by-play

Every catch and every trap that fired empty gets a filmstrip: 12 recorded
frames from 15 s before to 40 s after, saved in `recordings/strips/` (kept
after the recordings themselves are pruned) and shown under the catch on the
kill board.

### Missions

A mission is one campaign, from the first sighting to the end. *Mission
complete* (or *End without a catch*) in the admin panel halts the system and
freezes the campaign into `recordings/missions/<slug>/`, with a report page at
`/mission/?m=<slug>`: the kills and close calls with their play-by-play and a
one-minute clip each, the heat map with final trap positions, the trap and bait
scoreboard, sightings night by night, the ten longest visits, and a debrief
written by the model from that record. *Preview report* builds the same page
without ending anything. Private notes stay in the admin panel.

The last closed mission can be reopened: its record and counters come back
and its report is withdrawn until it is closed again.

Closing a mission resets the live counters. Until the next one is started from
the admin panel, the front page shows the case files (`/mission/` lists them at
any time) with a link through to the cameras.

### Admin panel

`/admin/` is a password-protected page for the things a visitor should not be
able to do. Set `admin.password` in `cams.json`; with none set the panel is
off. The password is checked by the service on every request, and five wrong
tries lock it for a minute.

- **Pause** for 30 minutes, 2 hours or until resumed: no AI checks, no alerts
  and no spend, while recording and the motion log carry on. The site shows a
  "paused" bar and the morning report still arrives and says so. Resuming
  treats the pause as one service visit and recalibrates the traps from it.
- **Halt** stops recording, motion detection and listening as well, until
  resumed. The live view still works.
- **Recalibrate now**, with both camera views and each trap's outline.
- **Per trap:** name, type, status override, the bait on it (and when it was
  put on), notes, and a product link. *Look up* has the model read the shop
  page (Amazon, Lowe's, Home Depot...) or, when the shop blocks it, search for
  the product named in the link; it fills in what the trap is, what it is for,
  its size and the maker's bait and placement advice, and says which of those
  routes it used. The bait is passed to the trap watch and the daily advice,
  and recorded with each catch.
- **Settings**, in effect as soon as they are saved and kept in
  `settings.json`, laid over `cams.json`: what to alert about and when, the
  morning report hour, alerts per camera; the daily AI limit and a one-day
  raise, trap watch / tracking / snap listening on or off; how many days of
  recordings to keep, a size limit for them (oldest goes first), a low-disk
  warning, the size limit of a mission report (150 MB by default: catches and
  close calls first, then as many highlight clips as fit); and a few
  fine-tuning numbers; the AI key and models; and the notification services.
  Keys are write-only: the panel can replace one but never shows it. Camera
  addresses and the admin password stay in `cams.json`.
- **Notifications** go to every service that is set up: Pushover, ntfy (free,
  no account, self-hostable; the topic name is the secret) and Telegram (a
  bot token and chat id). *Send test alert* tries each and says which took it.
- **Corrections:** every flagged verdict of the last week (and, on request,
  what the checks passed over in the last day) with its picture. *Not a
  rodent*, *Not a catch*, *Nothing happened* or *It was a rodent* fixes the
  counts, kill board and reports; the few words you add about what it really
  was are shown to the model on every later check of that camera. Needs an AI
  key, since teaching the AI is the point.
- **Usage meters:** AI spend today against the daily limit and this month
  against a monthly budget (with where the month is heading), recordings
  against their size limit, footage age against the days kept, and the disk.

Test runs (`RATTRAP_TEST=1`, or any `--test-*` command) are tallied in
`vision-usage-tests.json` and never count against the daily limit.

### Kill board

Catches are kept for good in `recordings/sightings.json`. The INTEL tab opens
with the tally under a skull and crossbones: time since the last catch, how long
from first sighting to catch, how many sightings it took, and how many live
sightings there have been since (the "is there another one?" number). A skull
counter sits in the header, and catches are marked with a skull in the events
list and on the timeline.

### INTEL: where they go and which traps work

With the rodent check on, the service also studies the visits:

- **Movement tracks.** For every motion event it records where in the frame the
  movement is, three times a second (free, computed locally). Tracks of
  confirmed rodent visits are kept in `recordings/sightings.json` beyond the
  7-day recording window.
- **Visit details.** The rodent check also reports how many animals, rat or
  mouse, what it is doing (passing, sniffing, feeding, entering a trap,
  avoiding) and the nearest trap.
- **Trap map.** `config/rattrap/traps.json` says where each trap is in each
  camera's view. Have the model propose it, then check and edit:

  ```bash
  docker compose exec rattrap python /opt/rattrap/rattrap.py --map-traps
  # look at recordings/thumbs/trapmap-<cam>.jpg, then
  mv config/rattrap/traps.proposed.json config/rattrap/traps.json
  ```

  Boxes are fractions of the frame (`[x0, y0, x1, y1]`); a trap seen by two
  cameras is one entry with two `views`. See `service/traps.example.json`.
  An optional `cm` (the trap's long side) sets the scale for distances;
  otherwise a typical size for the trap `type` is assumed.
- **The INTEL tab** shows a heatmap of time spent over the camera's view with
  the traps outlined, where visits begin and end, visits by hour, a scoreboard
  per trap (passes within half a trap length, closest approach, visits the
  check saw interacting with it, catches) and the visits themselves to replay.
- **Placement advice.** Each morning with visits in the past week, one extra
  vision call reads the week's data and suggests up to three changes; they
  appear in the morning report and on the tab.

Tracks follow the densest patch of changed pixels in each frame, so two animals at once blur into one
track, and distances are approximate, more so on a wide-angle overhead camera.

### Morning report

One push a day at `alerts.report_hour` (local time, default 7; `null` turns it
off) covering the time since the last one. Its first line answers "is there a
new one?": a new catch, live sightings, or NO NEW RODENTS. A caught animal
still lying in view is not a sighting, and a catch from an earlier report is
named as old. The picture is only ever of something new, and the last line
says what it shows. Then trap changes, other motion, cameras offline, and
what the vision checks cost. Preview it with `docker compose exec rattrap python /opt/rattrap/rattrap.py --test-report`
(add `--send` to push it).

## Security — read before exposing this to the internet

- **There is no login.** Anyone who can reach the page can watch and listen.
  Keep it on your LAN or VPN, or put it behind a reverse proxy that adds
  authentication.
- nginx exposes **only** go2rtc's player websocket (`/api/ws`). Do not proxy the
  rest of go2rtc's API: it can rewrite streams.
- go2rtc itself listens on the host (ports 1984 and 8554) without auth. Do not
  forward those ports.
- `cams.json` and the generated `go2rtc.yaml` contain camera passwords and
  alert tokens. They live under `config/`, which is git-ignored — keep it that
  way.

## Notes and limits

- Cameras on weak Wi-Fi reconnect often, and each reconnect restarts the
  stream's timestamps. All ffmpeg readers therefore take wall-clock timestamps;
  a recorder that still stops writing is restarted after about a minute and a
  half, and any reader holding more than 400 MB is restarted.

- Motion detection is frame differencing. It cannot tell a rat from a person or
  a lamp switching on; the snapshot tells you what moved. Tune `px` / `min` /
  `mask` per camera.
- Recordings trail live by up to five minutes (a segment becomes playable when
  it closes).
- Clip file names are in UTC; the UI shows the viewer's local time.
- `nginx/nginx.conf` runs workers as root because the NAS this was built on
  hides bind mounts from other users; remove the `user root;` line if you do
  not need that.
- Battery cameras and cloud-only cameras (no RTSP) will not work.

## Credits

Live streaming is [go2rtc](https://github.com/AlexxIT/go2rtc) by AlexxIT;
`web/video-rtc.js` and `web/video-stream.js` are its player components (MIT).

## License

MIT — see [LICENSE](LICENSE).

## Local overrides

Anything specific to your machine goes in a `docker-compose.override.yml` next
to the compose file (git-ignored; Docker Compose merges it automatically) — for
example attaching `web` to your reverse proxy's network:

```yaml
services:
  web:
    networks:
      default:
      proxy:
        aliases: [rattrap-web]
networks:
  proxy:
    external: true
    name: my_proxy_network
```
