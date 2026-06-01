# Collector tests

This folder contains representative outputs from `HiveCollector` to make
the library's behaviour inspectable without booting the full stack.

## `sample-output.json`

A representative sequence of events the collector POSTs to the ingest
API at `/v1/batch` during a ~60-second session. The session simulates:

- 0 s — `session_start`
- 2 s — ABR settles at 720p, then upgrades to 1080p
- 24 s — Chrome network throttled to *Slow 3G* in DevTools
  - Buffer stall at 24 s, recovered at 28 s (3693 ms)
  - ABR drops to 360p
  - Second stall at 37 s, recovered at 43 s (6108 ms)
- 53 s — throttling removed, ABR climbs back to 720p then 1080p
- 60 s — page closed, `session_end` flushed via `navigator.sendBeacon`

To regenerate from your own run:

1. Boot the project's local stack: `make up` from the repo root
2. Open `http://localhost:5173` (the collector dev server)
3. Open Chrome DevTools → Network tab → preserve log
4. Click Play, throttle to Slow 3G after ~20 s, unthrottle after ~20 s more
5. Right-click in the Network tab → Save all as HAR with content
6. Extract POST bodies for `/v1/batch` requests and concatenate


