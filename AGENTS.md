# AGENTS.md — go-collector (repo memory)

Read this before touching the repo. Maintained by the orchestrating agent after every
subagent session; add durable facts, delete stale ones, keep it under ~15k chars.
Deep design doc: `CONTEXT.md` (daily epoch, discovery, ladders, metadata — read the section you need).

## What it is
Go recorder for Polymarket BTC markets (market WS order books + trades) plus continuous feeds
(Binance spot/perp, Polymarket RTDS incl. Chainlink). Runs on a DigitalOcean droplet via
`deploy.sh` (builds linux/amd64, ships binary + config, wipes the remote dir first — download
before re-deploying). Recordings come back with `download.sh` into `download/` (gitignored).
Hyperliquid recorder (`cmd/hlrecorder`, `pkg/services/hyperliquid`) is separate — leave it alone
unless the task is about it.

## Layout
- `cmd/collector/main.go` — config load (`Config`: `connector` = embedded `polymarket.Config`,
  `series`, `recording`, `collector` health thresholds, `rtds`, `binance`), wiring, watchdog start.
- `pkg/libs/series.go` — series registry (btc_5m/15m/1h/4h/1d up/down, btc_above, btc_range,
  btc_hit daily, btc_hit_1w weekly); `epoch.go` — ET anchors (noon_et, midnight_et, et_boundary,
  weekly_et; DST-safe via AddDate on ET calendar).
- `pkg/services/collector/` — `scheduler.go` (discovery via Gamma series, claims per settle
  instant), `fanout.go` (ladder → sessions; `selectRungs`: `strikes: N` = N rungs each side of
  spot, `<= 0` = full ladder), `session.go` (per-market recording, synthetic resolve, finalize),
  `collector.go` (event routing, connection log, market-silence watchdog), `writer.go`,
  `feeds.go` (continuous feed recorders), `types.go` (metadata schema), `labels.go`.

## Build / test
```
go build ./... && go vet ./... && go test -count=1 ./...
go test -race -count=1 ./pkg/services/collector/
```
Config files: `collector_daily.yaml` (production, multi-epoch), `collector.yaml` (short validation).

## Critical behaviour (learned the hard way)
- **Market WS reconnect handshake**: initial subscribes are small incremental
  `operation:subscribe` frames, but after ANY reconnect the connector re-sends ONE handshake with
  ALL asset_ids and the server replies with every book snapshot (~2.7 KB median each). With
  connector v0.6.0 (32 KiB read limit) this caused a ~1 Hz reconnect loop for ~30 h on
  2026-10-03 (only ~10 min of market data recorded). Fixes: `connector.read_limit_bytes: 8388608`
  (8 MiB) in config; flap backoff in connector v0.7.2.
- **Silence watchdog** (`collector.go`, `StartMarketWatchdog`): whole-feed silence >
  `collector.market_silence_timeout_s` (60) while connected with active sessions →
  `conn.ReconnectMarket()` (connector v0.7.3). Never use per-asset staleness: quiet wing strikes
  go 150 s+ without events on a healthy feed. Feed events (RTDS/Binance) return before the
  `lastMarketEventAt` stamp — keep it that way.
- **Book freshness**: snapshots arrive only on subscribe/reconnect; `price_change` carries
  best_bid/best_ask and keeps the live top-of-book. Staleness/truncation are judged by FEED
  LIVENESS (session disconnect windows + watchdog silence intervals, `feedLostDuring`), not by
  per-market age. `book_stale_timeout_s` is only a fallback when no status source is wired.
- **Never fabricate outcomes**: zero-event session → `no_data`, no book → `no_book`, outage over
  the book window → `stale_book`; all unresolved. Official outcome first via
  `GetResolution` (basis `gamma`), book fallback second. Gamma usually hasn't resolved ~1 min
  after settle, so most decisions still come from the book.
- **Connection stats** are per session (`RecordingSession.RecordConnection`); the global log is
  capped at 2048 entries and is debug-only (the old code derived every market's stats from it →
  identical bogus `disconnect_count: 1024`).
- Settlement facts: above/range/daily up-down settle on the Binance BTCUSDT 1m candle closing
  12:00 ET (above strict `>`, range boundary → higher bucket); hourly up/down = Binance 1h candle
  close ≥ open; 4h/5m/15m = Chainlink (not Binance); hit/dip = any 1m HIGH ≥ / LOW ≤ in the ET
  window, may resolve early when touched.

## Rules for agents
- The user keeps unrelated uncommitted work here (e.g. `collector_hl.yaml`, `.tmp/`,
  `PERP_COLLECTOR_SPEC.md`, `RECORDER_SPEC.md`). Never stage/stash/revert them; commit with
  explicit paths only (no `git add -A` / `.`).
- No push, deploy, ssh or live runs unless the user explicitly asked in this task.

## Current state (update every session)
- 2026-10-14 PM deployment ARMED on new host `608928250` / `206.189.120.29`:
  production start Oct15 00:00:00 UTC, stop Oct22 00:00:00 UTC (exact168h elapsed,
  not7fullysettled epochs; no extra settlement tail). Units `pm-collector.service`,
  `pm-collector-start.timer`, `pm-collector-stop.service`, `pm-collector-stop.timer`.
  Fresh remote timer read-back + NTP verified; future ExecCondition exercised successfully,
  service inactive/MainPID0, production `/root/go-collector/data` empty before start.
  Commit8284c7b binary hash ba52cd89d23d447ebe5f4f27b91c1193b21af6817e56feb71a590a32a23ae45a.
  Private config `.tmp/pm-btc-binance-20261015.local.yaml` -> remote collector.yaml600,
  100ms/gzip6, days0 bounded by absolute stop +RuntimeMax7d. Six Binance-settled families:
  btc_1h/1d/above/range/hit/hit_1w, full ladders; excludes4h/Chainlink. SpotBTCUSDT +RTDSbtcusdt.
  Isolated120s smoke passed77market+2feed gzip streams/5,589coalesced records from25,845inputs;
  peak sampledRSS133.84MiB/CPU10.8%, zero integrity/write/errors. Actual Binance aggTrade/klines
  seen, but NO depth records observed (do not claim depth from configured subscription).
  User expressly approved1GiB swap; active+persistent in fstab. Security updates stay enabled.
  Service GOMEMLIMIT256MiB soft, MemoryHigh512M/max768M/swapmax512M; short smoke not multi-day proof.
  Restart=no +run-20261015.started guard avoids truncating old files after crash/reboot; do not
  restart a begun capture in place. Production and smoke paths separate, all unit/config hashes match.
  Post-start job `4e452c912a9d` Oct15 00:05UTC; end-fetch `8bdece3d4e9e` Oct22 00:10UTC.
  Detailed `.tmp/pm-deploy-20261015/summary.md` +smoke-summary.json; oldPM fetch remainspaused,
  HL recorder/reminder untouched. Scheduled != actually started; await post-start verification.
- 2026-10-14 new PM host provisioned on explicit user authorization: DO `608928250`,
  `ubuntu-london-polymarket`, lon1, public IP `206.189.120.29`, size `s-1vcpu-1gb`
  ($6/month, 1 vCPU/1 GiB/25 GiB), Ubuntu 24.04 LTS, account SSH key `58806615`
  matching local id_ed25519. Fresh API read-back + SSH verified; cloud-init finished.
  Root filesystem ~22 GiB available, ~620 MiB memory available at post-boot check, no swap.
  Monitoring enabled; paid backups off. VM provisioning ONLY: no collector upload/start,
  credentials/config deployment or week-long capture has been performed on this host.
  HL droplet `607937204` remains active/untouched; old PM `608141764` remains retired.
- 2026-10-14 coalescing integration (validation-time evidence; not deployed): committed/pushed
  `8284c7b35ed508a3e8666cdb4956f883b4b38d1f` on `fix/market-ws-recovery` (not merged to main).
  Fresh `git ls-remote` matched local SHA; independent read-only review passed. GitHub API was
  unreachable on follow-up, so no hosted-CI claim. Opt-in
  `collector.price_change_coalesce_ms` (0 = raw/gzip1 unchanged; positive e.g.100 = gzip6).
  `coalescing.go` retains last exact-decimal absolute size per level incl.zero tombstones,
  final per-token BBO, real bucket timer + stale-callback generations, and flushes before
  controls/snapshots/connection transitions/resolve/finalize. Raw observation, freshness and
  gap/latency stats stay separate from aggregate emission. Metadata labels synthetic output.
  Parent corrected late-control expiry, same-ms +1ms lookahead, connection flush, malformed
  batch fallback/input counts, and repeated-Finalize sticky errors; focused race -count5 passes.
  Clean staged-tree PM tests, repo-wide vet, Darwin + static Linux/amd64 builds pass against
  published connector commit `91a1cbca36bb032a0158c7594cd6137e7285dd49` in a clean sibling.
  Current active sibling is newer and needs module updates; do not modify it or real go.mod.
  Tagv0.7.3 is absent remotely but that exact commit is reachable in public GitHub history.
  Clean whole-suite failure `hyperliquid.TestShippedConfigDecodes` also reproduces on dbd4447:
  tracked collector_hl.yaml omits xyz:JP225/vntl:OPENAI expected by the test. Do not commit
  user's dirty HL config to mask this baseline failure. Operator guide has clean-build recipe;
  docs/specs/ contains local investigation context and remains untracked. No live soak yet.
- 2026-10-14: user explicitly authorized destruction of the stopped Polymarket droplet.
  DO droplet `608141764` (`ubuntu-londong`, lon1, former IP `178.62.20.85`) was deleted;
  fresh DO inventory verified it absent and HL droplet `607937204` still active/untouched.
  Local `download-pm-20261011/` remains: 185 files / 1,134,648,303 bytes, matching the
  previously SHA256-verified inventory. Historical remote-host references below are no longer live.
- 2026-10-14 size audit (validation-time evidence; no production change): raw PM backup
  `download-pm-20261011/`, all 185 files / 1,134,648,303 bytes SHA256-verified vs droplet.
  All 129 event streams' readable prefixes parsed: 10,957,707 complete JSON records, 0 invalid;
  49 closed streams, 80 unfinished. Reports `.tmp/pm-size-20261014/summary.md` + JSON/CSV.
  Market tape is 98.25% compressed bytes; price_change is 96.85% uncompressed bytes.
  No foreign-token or duplicate-source inflation found in tested samples (not a universal proof).
  Actual Go gzip benchmark: L6 saved 20.96%, L9 27.95% on five real samples (SUM of bytes).
  Initialized 80-writer heap probe: L1 ~92.1 MiB total, L6/L9 ~62.1 MiB; heap, not live peak RSS.
  Projection from 14h47m40s: ~1.84 GB/day / 12.9 GB/week BEFORE extra tail; even L9 alone
  does not fit in the droplet's ~5.5 GB free. Do not reuse old tiny-capture footprint estimates.
  Exploratory compact schemas were NOT proven lossless (token association/sub-ms timing lost);
  do not adopt them from size-only results. Raw tape remains immutable; no retry armed.
- 2026-10-14 investigation: **PM capture STOPPED by global host OOM**, not a completed week,
  on `178.62.20.85` (ubuntu-londong, 458 MiB usable RAM, no swap). Started Oct 11 16:00:10 UTC;
  killed Oct 12 06:47:50 UTC (14h47m40s). Kernel: `global_oom`, `CONSTRAINT_NONE`, collector
  PID 3087 RSS 176.77 MiB. `apt-daily-upgrade.service` started at 06:47:31; its three transient
  unattended-upgrade processes had RSS 56.96/112.73/110.95 MiB at OOM (shared fork pages mean
  these are NOT additive unique physical RAM). Raw data remains ~1.135 GB in `/root/go-collector/data`;
  settlement-date folders are NOT evidence of elapsed days. No restart/server changes made.
  Config remains `.tmp/collector_daily_7d.local.yaml` (`days: 8`, full ladders, 8 MiB read limit).
  The old `157.245.63.225` is HL-only — leave it alone. Existing Oct-19 fetch cron still assumes
  a finished week; inspect/update it when recovery is authorized, never claim its expected epochs
  were recorded. Oct-18 HL reminder is independent.
- **Launching on an epoch boundary**: `deploy.sh` starts immediately; the manual boundary wrapper
  used `GOMEMLIMIT=256MiB setsid bash -c 'sleep N; exec ./collector -config …'`. GOMEMLIMIT is a
  SOFT Go-runtime GC target, not an RSS cap or host OOM prevention. The prior 80-second smoke
  reading (~78 MB RSS) was not a multi-day peak budget. Legacy `deploy.sh` uses `GOME_MAXHEAP`,
  which has no reader in this collector and is ineffective; it was not used for this run.
  Preserve existing raw recordings before any recovery: `deploy.sh` wipes the remote tree.
  The code streams events to disk, has one gzip.BestSpeed writer per active market, and removes
  finalized sessions from routing maps. Historical logs/short compressor probes cannot exclude a
  separate long-run leak; validate RSS and heap across market rotations before declaring it stable.
- Known noise on a fresh box: `binance.perp` is configured empty (`symbols: ""`), so its stale-data
  watchdog forces a reconnect every 5 s in the log — cosmetic, no data affected.
- 2026-10-09: branch `fix/market-ws-recovery` (10 commits on main, HEAD b3332a4): full ladders
  (`strikes: 0`), btc_hit + btc_hit_1w, kline_1m, 8 MiB read limit, per-session stats, no
  fabricated outcomes, live BBO, liveness-based staleness/truncation, silence watchdog, official
  resolution. `go.mod` has a TEMP `replace … => ../go-exchange-connector` (v0.7.3 tag is local
  only) — drop it after the tag is pushed, before deploying.
- 2026-10-09: HEAD dbd4447 — manual reconnect: `kill -USR1 <pid>` → `ReconnectMarket()`
  (`pkg/services/collector/manual_reconnect.go`, own signal channel, never shuts down, max one per
  5 s). Linux build verified (`GOOS=linux GOARCH=amd64 go build ./cmd/collector`).
- Not yet done: short live run with a forced reconnect (pending user OK); deferred Gamma back-fill
  of official outcomes; unexplained early process stop at 2026-10-05 07:45 UTC in the Oct-3 run.
