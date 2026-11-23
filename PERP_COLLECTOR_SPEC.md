# Perp Collector Spec — implementation reference for the Hyperliquid raw recorder

Written 2026-10-04. **Revised 2026-10-05 for connector v0.7.1**, which shipped
`pkg/hyperliquid` and invalidated the "zero Hyperliquid support" finding this document was
built on. §2 records the delta; §3 marks what is now the connector's; §8 marks which unknowns
are settled; §10 is the current plan. Everything measured or decided on 2026-10-04 that
depended only on *our* behaviour (the gzip numbers in §6, the output layout, the disk guard)
is unaffected.
**The pin moved to v0.7.2 the same day** (§4.4, §8 item 8): it adds `SetOnDisconnect` — so
`disconnected` sentinels now carry the venue's close reason — and stops the reconnect backoff
from resetting on a connection the venue accepts and then immediately closes. Statements
below that describe v0.7.1's *surface* are still accurate; the ones that called the missing
`reason` a gap are marked closed. This is the **implementation** reference for building the perp
(Hyperliquid) collector, and it records what the existing `go-collector` does and does
not give us.

**Two documents, two jobs:**

| Document | Authoritative for |
| --- | --- |
| [`RECORDER_SPEC.md`](RECORDER_SPEC.md) | The **wire/file contract**: what to subscribe, the `<rx_ns>\t<frame>\n` line format, rotation, sentinels, and the mapping to Nautilus types. Written from the ingest side. |
| `PERP_COLLECTOR_SPEC.md` (this file) | The **implementation**: architecture, what exists today, what is missing, decisions taken, costs measured, and what still needs verifying against a live capture. |

If the two disagree on *format*, `RECORDER_SPEC.md` wins — `py_perpbt.data.ingest` parses
it. If they disagree on *how to build it*, this file wins.

---

## 1. Concept

A **launch-and-forget raw recorder** for Hyperliquid perpetuals, feeding
NautilusTrader backtests. The collection goal is *raw capture*, not understanding: a
capture is irreplaceable (you cannot re-fetch an hour of L2 that you failed to record),
so the recorder must survive venue quirks and its own bugs without losing bytes.

Two hard properties follow, and they are the whole design:

1. **Never parse.** The recorder writes received frames to disk and does nothing else.
   No JSON decode, no typed struct, no re-encode. A parse bug then cannot lose data, and
   a new venue field needs no code change.
2. **Memory flat in message count.** Bounded by buffer sizes, never by how many frames
   have arrived, so a week-long run has the same RSS profile as the first minute.

### The load-bearing consequence: route by connection identity

Because the recorder never looks inside a frame, it **cannot** decide where a frame goes
by inspecting it. So routing must be decided *before* the frame arrives:

> **One WebSocket connection per channel.** Each connection subscribes to every coin for
> exactly one channel, and every frame that arrives on it is written to that channel's
> file. The destination is a property of the connection, not of the payload.

This is why `RECORDER_SPEC.md` §1 mandates the connection layout, and it is the reason
the existing collector cannot be adapted by config — that collector's entire model is
parse-then-route.

```mermaid
flowchart LR
  subgraph venue["Hyperliquid WS"]
    V["wss://api.hyperliquid.xyz/ws"]
  end
  subgraph proc["hlrecorder (1 conn per channel)"]
    C1["conn: l2Book"]
    C2["conn: trades"]
    C3["conn: bbo"]
    C4["conn: activeAssetCtx"]
  end
  subgraph disk["data/hyperliquid/"]
    F1["l2Book/&lt;UTC hour&gt;.jsonl.gz"]
    F2["trades/&lt;UTC hour&gt;.jsonl.gz"]
    F3["bbo/&lt;UTC hour&gt;.jsonl.gz"]
    F4["activeAssetCtx/&lt;UTC hour&gt;.jsonl.gz"]
    M["meta.json + manifest.json"]
  end
  V --> C1 --> F1
  V --> C2 --> F2
  V --> C3 --> F3
  V --> C4 --> F4
```

At 5 coins that is 4 connections and 20 subscriptions, against venue limits of 10
connections / 1000 subscriptions per IP. Comfortable.

---

## 2. Findings: does the existing collector support this?

**The collector does not, but as of connector v0.7.1 it no longer has to build the venue
layer. What remains is the write path — which is precisely the part a general-purpose
connector cannot supply, because it is defined by refusing to parse.**

Revised 2026-10-05 against `go-exchange-connector@v0.7.1`. The 2026-10-04 finding ("zero
Hyperliquid support anywhere") was true of v0.6.0 and is now **obsolete**; §2.2 records what
survives of it.

### 2.1 What v0.7.1 changed

`pkg/hyperliquid` now exists (added in v0.7.0, current pin v0.7.1). It supplies almost every
row that §3.1–§3.2 previously listed as *must build*:

| Now provided | Where | Supersedes |
| --- | --- | --- |
| Channel registry — closed set, `IsSubscribable`, `SubscribableChannels` | `hyperliquid/channels.go` | §4.1 `channels.go` |
| Subscription construction + `SubscribeFrame`/`UnsubscribeFrame` | `channels.go` | §4.1 subscription bodies |
| `SubParams` rules (nSigFigs 2–5, mantissa only with nSigFigs=5, fast is l2Book-only) | `channels.go` | §5 validation rules |
| `ValidateCoin`/`NormalizeCoin` — rejects whitespace, quotes, backslashes, control chars | `channels.go` | §5 injection rule |
| App-level `{"method":"ping"}` ticker + WS control ping, both configurable | `hyperliquid.go` | §3.2 app-level ping |
| `ReadLimit` default **1 MiB** | `hyperliquid.go` | §3.2 read limit |
| Data-staleness watchdog **off unless set** | `hyperliquid.go` | §3.2 safe staleness default |
| Reconnect loop, backoff, status callbacks | `websocket.BaseWebSocket` | §3.2 |
| **`SetRawFrameHandler(func(frame []byte, rx time.Time))`** | `hyperliquid.go` (`onMessage`) | the whole never-parse capture path (§3.3/§4.3) |
| `InfoClient.MetaRaw`/`PerpDexsRaw`/`Post` — body verbatim, `json.Valid` checked | `info.go` | §3.1 meta capture (the fetch half) |
| `HyperliquidErrorEvent` for `{"channel":"error"}` frames | `hyperliquid.go` | §3.4 quiet-channel detection |

`SetRawFrameHandler` is the load-bearing addition. It does the two things §4.3 required of a
hand-rolled read loop: `rx` is sampled **on the read-loop goroutine, before the frame is
queued**, and the slice is fresh per message and owned by the caller, so queueing needs no
copy. The package doc then states the routing rule outright — *"a raw recorder that must
route frames without parsing needs one connection per channel instead — it can build those
from `BuildSubscriptions`/`SubscribeFrame`"* — so §1's design is **endorsed by the library**,
not worked around by it.

### 2.2 What is still missing, and must be built here

| Check | Result |
| --- | --- |
| `cmd/collector/main.go` | Still hardwired: `polymarket.New(false, cfg.Connector, rt.Now)`. The new package does not touch it. |
| Config schema | Still `polymarket.Config` + `SeriesConfig` + `RecordingConfig{epoch: noon_et}`. `pkg/hyperliquid` exposes transport `Options`/`SubParams` only — a collector-side config, its strict decode and its validation are ours. |
| **Raw-frame write path** | **Still none, anywhere.** `FeedRecorder.writeOne` unconditionally `json.Marshal`s a typed value, and the connector's raw hook only *delivers* bytes. The `<rx_ns>\t<frame>\n` writer, the `bufio`+gzip flush tiers, UTC-hour rotation, `.open` → final rename and the timer flush are all still §3.3, all still unbuilt. |
| Startup dumps | The *fetch* is provided; writing `meta.json` to the capture root, and `manifest.json` plus its shutdown rewrite, are ours. |
| Disk free-space guard | Nothing in the repo watches free space, and the connector does not either. |
| Counters, drop accounting, quiet-channel warnings | None. `HyperliquidErrorEvent` now gives a **direct** signal for a refused subscription — better than the §3.4 timer heuristic, see §4.6. |
| Deploy / download / clear | Still Polymarket-shaped (§3.4). |

The existing recorder is **daily-epoch, Polymarket-market-centric**: it discovers Gamma
events, records the markets settling at a target instant, and files everything under a
noon-ET epoch. None of that has a Hyperliquid analogue — there are no markets to
discover, no settlement instants, and no epochs. The only shared concept is "stream to
gzip".

**Conclusion:** a new binary. `cmd/collector`, `pkg/services/collector`,
`collector.yaml` and `collector_daily.yaml` stay untouched.

---

## 3. What is missing on the collector

Grouped by layer. Each row is a thing that must be **built**, not configured.

> **Partly superseded 2026-10-05 by §2.1.** Rows marked ✅ are now supplied by connector
> v0.7.1 and are kept only to make the module boundary explicit — they are **not** ours to
> build, and reimplementing them here would be the mistake this section used to invite.
> Rows marked ~ are half-provided, with the remainder named. Unmarked rows are still to
> build.

### 3.1 Venue support

| Missing | Detail |
| --- | --- |
| ✅ Hyperliquid client | **Provided** (`pkg/hyperliquid`, v0.7.1): subscription builder, payload types, `InfoClient`, `WSHyperliquid`. |
| ~ `meta.json` capture | **Fetch provided** (`InfoClient.MetaRaw`: body verbatim, `json.Valid` checked). Writing it to the capture root, and **failing the run** when it is absent, is ours. Without it the ingest cannot build instruments and **the catalog is useless** (`RECORDER_SPEC.md` §2). |
| ~ `perpDexs` capture | Same split; only needed for HIP-3 markets. |

### 3.2 Transport layer

| Missing | Detail |
| --- | --- |
| ✅ App-level ping | **Provided.** `Options.AppPingIntervalMs` (default 50 s, negative disables) runs its own ticker per connection; `Options.WSPingIntervalMs` (default 20 s) keeps the control-ping/pong watchdog. |
| ✅ Safe staleness default | **Provided.** `Options.DataStaleTimeoutMs` is **off unless set** — the exact inverse of the `WSOptions` default this row was written about, so `bbo` and `trades` cannot manufacture reconnect gaps. |
| ✅ Read limit | **Provided.** `Options.ReadLimitBytes`, default 1 MiB. |
| Channel identity | Still no abstraction for "one connection = one channel": `WSHyperliquid` is *one* connection carrying N subscriptions. §1's routing rule is therefore satisfied by instantiating **one `WSHyperliquid` per channel** — which the package doc anticipates. |

### 3.3 Write path

| Missing | Detail |
| --- | --- |
| Raw line format | Existing format is a `RecordedEvent` JSON envelope (`seqID`, `type`, `timestamp`, `receivedAt`, `data`). The spec needs `<rx_ns>\t<verbatim frame>\n` with **nanosecond** rx time — the existing recorder stores `UnixMilli` and wraps the payload. |
| UTC-hourly rotation | Existing rotation is epoch-anchored (noon ET) plus `DefaultFeedPartBytes` (256 MiB) part rotation. Needed: one file per channel per **UTC hour**, rotated on the **local receive clock**. |
| Crash marker | No `.open` suffix → no `.open` → final rename. A crash leaves an `events.gz` that *looks* complete. `RECORDER_SPEC.md` §3 requires the converter be able to tell the two apart. |
| Timer flush | Existing flushes on a **record count** (`f.count%feedFlushEvery == 0`, `feedFlushEvery = 512`). Needed: a ~1 s timer, so `kill -9` costs at most one second and the current hour is readable mid-write. |
| Raw byte writer | No path that writes an unparsed `[]byte`. `FeedRecorder.writeOne` unconditionally `json.Marshal`s a typed value. |
| ~ Sentinel lines | **Status callbacks provided** (`SetOnStatusChange`), and they fire at the right moments — after resubscribing on connect, and on *unexpected* drop only (a deliberate `Close()` suppresses the hook). At v0.7.1 the payload was missing: `SetOnStatusChange` carries **no error**, so `disconnected` could not include §4.4's `"reason"`. **Closed by v0.7.2**, which added `SetOnDisconnect(func(error))`; the recorder now fills the reason from it. See §8 item 8. |

### 3.4 Safety and operations — the ones that bite on a 10 GB box

| Missing | Detail |
| --- | --- |
| **Disk free-space guard** | **Nothing in the repo watches free space.** The Polymarket feed never needed to: it is *event-driven*, so a quiet market writes nothing and its volume self-limits. Hyperliquid's `l2Book` is a **paced** feed — a snapshot every ~0.5 s whether or not anything happens. This is the first workload in this repo that can actually fill a disk. Failure mode is bad: disk full → `gzip` writes fail → **silently truncated hour**. |
| Quiet-channel detection | **Partly solved by v0.7.1.** A refused subscription is no longer invisible: the venue answers `{"channel":"error"}`, which the connector turns into `HyperliquidErrorEvent` — a *direct* signal, strictly better than the timer heuristic this row proposed. Still ours: per-channel frame counters, and a "no frames in N seconds" warning for a channel that is accepted but silent (a coin that does not exist, say). |
| Drop accounting | `FeedRecorder` counts drops (`f.drops`) but nothing surfaces them in a manifest. A capture that dropped frames must be visibly not-clean. |
| Deploy | `deploy.sh` does `rm -rf /root/go-collector` first (re-deploying destroys recorded data) and hardcodes `bin/collector` + `collector_daily.yaml`. |
| Download / clear | `download.sh` / `clear.sh` assume the Polymarket `data/` tree. |
| Config strictness | `TestShippedConfigsDecode` + `dec.KnownFields(true)` is the precedent to mirror for the new config, so a typo'd key is an error rather than a silent no-op. |

### 3.5 What *is* reusable

Four things. The first is new as of v0.7.1 and is now the bulk of the venue layer; the rest
were the original three.

1. **`pkg/hyperliquid`** — the whole venue layer: `Channel` registry and validation,
   `BuildSubscriptions`/`SubscribeFrame`/`UnsubscribeFrame`/`PingFrame`, `SubParams` rules,
   `InfoClient` (`Post`/`MetaRaw`/`PerpDexsRaw`), `WSHyperliquid` connection management, and
   **`SetRawFrameHandler(func(frame []byte, rx time.Time))`**, which is the capture path.
   See §2.1; this is not "reusable code", it is the module we build on.
2. **`websocket.BaseWebSocket`** (reached through `WSHyperliquid`, not used directly) —
   reconnect loop, exponential backoff, ping/pong watchdog, status tracking, stub-safe test
   harness. The two hooks that mattered when this was hand-rolled, and still matter as the
   thing we are *not* writing:
   - `OnConnect(ctx, conn) error` — fires after `b.conn` is set and before the read loop
     starts, on **every** successful dial. v0.7.1 subscribes here, which is where the
     `resubscribed` sentinel gets its ordering guarantee.
   - `OnMessage(ctx, data []byte) error` — the raw frame; the hook `SetRawFrameHandler`
     rides on.
3. **`pkg/services/runtime`** — **not used, deliberately.** §3.5 originally listed it as
   reusable for `rt.Now` / `RootContext` consistency with the Polymarket binary. It exists to
   supply cron scheduling and a clock abstraction to the epoch scheduler, and this recorder
   needs neither: `signal.NotifyContext` gives the root context for free, and the socket
   library owns the clock. Adopting it would have pulled `go-des`/`abstract` in for a
   `context.Context`. The judgement "trivial, but consistent" did not survive contact with
   what it actually contains.
4. **The `FeedRecorder` concurrency *pattern*** (not its code): bounded `chan` +
   single writer goroutine + `select/default` drop + throttled drop warning.

> **The raw hook runs synchronously on the read-loop goroutine** — that is now the
> connector's documented contract, verbatim: "it runs on the read-loop goroutine. Disk or
> network I/O inside it throttles frame reads, which makes the venue drop the connection.
> Do the minimum." So the per-channel queue is not an optimization; it is required, and
> `sink.go` is where it lives.

---

## 4. Design of the new recorder

### 4.1 File map

```
cmd/hlrecorder/main.go              new binary; flags (-config/-data-dir/-duration/-dry-run/-log),
                   signals, wiring, summary, exit codes
collector_hl.yaml                   shipped config (validated by TestShippedConfigDecodes)
deploy-hl.sh                        separate remote dir; refuses the Polymarket dir; and does
                   NOT wipe the data dir (a capture is irreplaceable)
pkg/services/hyperliquid/
  config.go        Config + strict Load (KnownFields) + Validate, which DELEGATES the
                   channel / coin / SubParams rules to the connector and keeps only the
                   rules it has no opinion on (recorded-channel subset, flush interval,
                   compression, queue size, min_free_bytes)
  writer.go        HourlyWriter: rx_ns + tab + raw frame, gzip+bufio, UTC-hour rotation,
                   .open -> final rename, and the two preserve-don't-destroy guards
  sink.go          per-channel bounded queue + writer goroutine + flush ticker + counters
  recorder.go      one WSHyperliquid per channel; raw handler -> sink; status -> sentinels;
                   telemetry dispatcher; disk guard; shutdown sequence
  sentinel.go      the in-band `_meta` lines
  meta.go          meta.json (InfoClient.MetaRaw) + the Manifest types + manifest.json
  disk_unix.go     freeBytes via statfs (Bavail, not Bfree)
  disk_other.go    non-unix fallback: fails loudly rather than disabling the guard
  *_test.go        line format, rotation, crash recovery, clock regression, config
                   decode/validation, delegation, sentinels, and an end-to-end recorder
                   test against a local WebSocket venue
```

**One new direct dependency: `github.com/coder/websocket`** (test-only, already pinned at
v1.8.12 as an indirect dep — nothing new is downloaded). `recorder_test.go` stands up a local
WebSocket server with it, so the connect → subscribe → capture → sentinel → shutdown path is
exercised for real rather than stubbed. That is worth promoting an indirect dependency for:
the shutdown ordering is where the risk lives. `pkg/services/hyperliquid` itself imports only
`go-exchange-connector` and the standard library.

### 4.2 Write path — three tiers

| Moment | Frequency | What happens |
| --- | --- | --- |
| `gz.Write(frame)` | every frame | CPU only (hash-match against the 32 KiB sliding window); output goes to flate's internal buffer. **No syscall.** |
| `gz.Flush()` then `buf.Flush()` | ~1/s | flate emits a byte-aligned **sync block**; bufio pushes it out → **one `write()` syscall**. |
| `gz.Close()`, `file.Sync()`, `Close()`, `os.Rename` | hourly | final block + CRC trailer, then `.open` → final. |

Order matters: `bufio.Writer` wraps the file, `gzip.Writer` wraps the `bufio.Writer`, so
flush must be `gz.Flush()` → `buf.Flush()`, and close must be `gz.Close()` → `buf.Flush()`
→ `Sync` → `Close` → `Rename`.

### 4.3 Frame ownership — no copy needed

`coder/websocket.Read` returns a **freshly allocated** `[]byte` per message, so the slice
handed to `OnMessage` is owned by us and can be queued without copying. `time.Now()` is
sampled **inside `OnMessage`**, on the read-loop goroutine — not when the writer dequeues.
Otherwise queueing delay would pollute `rx_ns`, and a frame queued before an hour boundary
could rotate into the wrong file.

**v0.7.1 makes this the library's contract rather than our discipline.**
`SetRawFrameHandler` is called from `onMessage` at exactly that point — `rx := time.Now()`
is the first statement, before the frame reaches the connector's own decode queue — and the
package doc states both invariants ("it runs on the read-loop goroutine"; "the slice and the
rx time belong to that one frame"). So the two ways this could silently go wrong are now
pinned by someone else's tests. The corollary still binds us: **the handler must not do disk
I/O**, only a channel send.

### 4.4 Sentinels — per connection, not per file

`RECORDER_SPEC.md` §3 wants `_meta` lines on (re)connect and disconnect. Two design notes:

- **A sentinel belongs to its own channel's file only.** Connections are independent, so a
  drop on `trades` is a hole in `trades` and nothing else. (An earlier draft of this design
  said to write sentinels to all four files; that was wrong.)
- **`BaseWebSocket.Close()` does *not* fire `OnDisconnect`** — the read loop suppresses it on
  a deliberate shutdown. `Disconnect()` (including the internal call after a pong timeout)
  *does*. So `OnDisconnect` maps exactly to "unexpected drop" and needs no suppression logic.
  A clean shutdown instead writes a terminal `{"channel":"_meta","event":"stopped"}` line —
  an addition beyond `RECORDER_SPEC.md`, so the ingest can tell "recording ended" from
  "recording was cut off". Flagged in §7 as worth confirming with the ingest author.
- **v0.7.1 confirms the above, and adds one gap.** `SetOnStatusChange(fn func(ws.ConnectionStatus))`
  fires `StatusConnected` from inside `OnConnect` (after the resubscribe frames are written,
  before the read loop starts) and `StatusDisconnected` from `onDisconnect` — i.e. the
  unexpected-drop path only, because `Close()` suppresses the hook. So the sentinel
  *ordering* §4.4 needs is free: a `resubscribed` line is enqueued strictly before any frame
  of that connection can be, because `dialSync` → `OnConnect` completes before
  `Connect()` starts the read loop. **The gap is the payload**: the callback carries no
  error, so `disconnected` loses the `"reason"`. §8 item 8.
- **v0.7.2 closes that gap, and fixes the reconnect storm.** `SetOnDisconnect(func(error))`
  now fires immediately *before* `SetOnStatusChange(StatusDisconnected)`, on the same
  goroutine, and its error carries the peer's close frame — for a policy close,
  coder/websocket renders it as `failed to read: status = policy violation and reason =
  "Cannot open more than 15 connections."`. Because the disconnect hook runs first, the
  sentinel that reports a drop is also the one that can explain it, with no extra ordering
  logic on our side. v0.7.2 additionally makes the backoff escalate on a *flapping*
  connection: `WSOptions.MinStableConnectionMs` (default 5 s) means a connection that dies
  sooner than that counts as a flap rather than a success, so the delay climbs
  500 ms → 1 s → … → 30 s instead of resetting to the base interval every cycle. That is
  the storm this document measured at 719 connections / 3 min, fixed at the source; the
  recorder's flap detector (§5) is now a "give up on a channel that will never work"
  guard rather than the only thing between the venue and a hot loop.
  **Both are pinned here by** `TestDisconnectedSentinelCarriesTheReason` (shape) and
  `TestRecorderStopsWhenAChannelFlapsWithoutDeliveringFrames` (end to end, against a venue
  that closes with the real reason).

### 4.5 Startup one-shots

1. `InfoClient.MetaRaw(ctx)` → save the response body **verbatim** to `{root}/meta.json`.
   The client already checks `json.Valid` (cheap; catches an HTML error page from a proxy)
   but does not parse it — the ingest owns interpretation, and this is the one place where
   "never parse" applies to REST as well as to frames.
2. Optionally `InfoClient.PerpDexsRaw(ctx)` → `perpDexs.json`, only if HIP-3 markets are
   being recorded.
3. Write `manifest.json` (coins, channels, params, start time, version). **Rewrite it at
   clean shutdown** with `ended_ns` and per-channel frame/drop counts, so a capture carries
   its own provenance.

**`meta` failure fails the run.** Retry a few times, then exit non-zero. Recording hours of
frames into a capture with no instrument definitions produces an unusable catalog, and the
failure would otherwise only surface much later.

### 4.6 Shutdown order

```
SIGINT/SIGTERM
  -> cancel ctx (stop ping tickers, stop the disk guard)
  -> ws.Stop() on every channel manager   (no more frames produced)
  -> sink.Stop() on every channel         (drain queues, gz.Close, sync, rename .open)
  -> rewrite manifest.json with final counts
  -> exit 0
```

`WSHyperliquid.Stop()` is the whole of step 3 — it stops the application ping ticker, cancels
the dispatcher, closes the socket and clears the subscription registry. The ordering
argument is unchanged by v0.7.1: connections stop **before** sinks drain, so nothing can
enqueue after a sink closed. Hang-up is documented as losing at most one flush interval
(~1 s); `kill -9` is documented as leaving `.open` files, which is precisely what the suffix
is for.

### 4.7 Disk free-space guard

Checked on every hourly rotation and on the flush tick. Below `min_free_bytes`, log loudly
and stop **cleanly** — the point is that the `.open` → final rename still runs, so you keep
a valid, complete capture rather than a truncated file. This is the highest-value addition
for the 10 GB target and has no equivalent anywhere in the repo.

---

## 5. Config

```yaml
# data/hyperliquid/
data_dir: data/hyperliquid

coins:
  - BTC
  - ETH
  - SOL
  - HYPE
  - DOGE

channels:
  - l2Book
  - trades
  - bbo
  - activeAssetCtx

l2Book:
  fast: true          # 5 levels instead of 20; ~halves l2Book bytes
  # nSigFigs: deliberately unset — RECORDER_SPEC.md §1 says do NOT set it
  #          (it thins prices as well as levels, losing raw precision)
  # mantissa: only legal together with nSigFigs: 5

connector:
  ws_url: "wss://api.hyperliquid.xyz/ws"
  info_url: "https://api.hyperliquid.xyz/info"
  record_perp_dexs: false

recording:
  compression: default          # best_speed | default | best   (see §6.2)
  flush_interval_ms: 1000
  ping_interval_ms: 50000       # app-level {"method":"ping"}; 0 disables
  ws_ping_interval_ms: 20000    # WS control ping + pong watchdog (2x = force reconnect)
  queue_size: 8192
  read_limit_bytes: 1048576
  min_free_bytes: 524288000     # 500 MiB; 0 disables the disk guard
  reconnect_interval_ms: 500
  # reconnect_max_interval_ms is DELIBERATELY absent: the connector's hyperliquid.Start
  # pins ReconnectMaxInterval to the websocket default (30 s) and exposes no override, so a
  # key here would be a silent no-op.
```

Validation, each rule guarding a real footgun:

| Rule | Why |
| --- | --- |
| `channels` ⊆ {`l2Book`,`trades`,`bbo`,`activeAssetCtx`,`allMids`} | A typo'd channel would silently produce an empty directory. Note the connector's `SubscribableChannels()` is *wider* — it also lists `candle` — so the recorded set is checked against our own narrower list, not theirs. |
| No duplicate coins or channels | Duplicate subscriptions waste connection budget and can double-write. |
| Coins trimmed, non-empty, no whitespace / `"` / `\` / control chars | They are interpolated into JSON subscription frames; this is the one injection surface. |
| ≥1 coin, ≥1 channel | A recorder with nothing to record should not start. |
| `mantissa` requires `nSigFigs == 5` | `RECORDER_SPEC.md` §1 states the constraint. Legal values 1, 2, 5. |
| `nSigFigs` ∈ [2,5] when set | Venue range. |
| **No pointer types for the optional params** | v0.7.1's `SubParams` uses plain `int`/`bool`, because **0 is not a legal venue value** (nSigFigs is 2–5, mantissa is 1/2/5), so "unset" and "zero" cannot collide; `fast: false` is likewise identical on the wire to an absent field. So the earlier `*int`/`*bool` plan is dropped — config carries the connector's types directly, and nil-checking disappears with it. |
| **Channel / coin / parameter rules DELEGATE to `BuildSubscriptions`** | v0.7.1 already rejects an unknown channel, a duplicate coin, a coin on `allMids`, a missing coin, a bad candle interval, `nSigFigs` outside 2–5, and `mantissa` without `nSigFigs=5`. Re-stating those here would be a second source of truth that can drift out of step with the venue. `Validate` calls `BuildSubscriptions(channel, coins, params)` and reports its error verbatim — which also means the validator cannot accept something the library would refuse to put on the wire. |
| Strict decode (`dec.KnownFields(true)`) | Mirrors `TestShippedConfigsDecode`; a typo'd key is an error, not a silent no-op. |
| Flush interval in (0, 60000] | A zero interval would spin. |

---

## 6. Measured costs and sizing

Measured 2026-10-04 with `.tmp/gzmem` (400,000 realistic l2Book frames, 454 B avg,
173 MB raw) on this Mac. Re-runnable: `go run ./.tmp/gzmem`.

### 6.1 Measurements

| Level | Ratio (synthetic) | Retained heap after open | Growth 10k → 400k frames | Alloc churn | Speed |
| --- | --- | --- | --- | --- | --- |
| BestSpeed (1) | 4.3:1 | ~0 KB | **+0.0 KB** | 3 B/frame | 122 MB/s |
| Default (6) | 6.1:1 | ~0 KB | **+0.0 KB** | 2 B/frame | 17 MB/s |
| Best (9) | 6.2:1 | ~0 KB | **+0.0 KB** | 2 B/frame | 3.5 MB/s |

Three results matter:

- **Compression is O(1) in message count.** Zero growth across 400,000 frames. If gzip
  buffered per frame, this would show hundreds of MB.
- **~1.15 MB per writer, and only once it has been written to.** Go's flate defers its
  window + hash tables to the first `Write`, which is why the "after open" line reads ~0.
  An idle channel costs nothing; four active channels cost ~4.6 MB.

  (The tool's `4 concurrent writers` line prints ~0 for the same reason — it creates
  writers but never writes to them. Do not read that line as "compression is free".)
- **2–3 bytes allocated per frame.** Compression produces essentially no garbage, so it
  adds no GC pressure — which is what actually matters on 1 CPU.

### 6.2 Compression level: deviate from `FeedRecorder`

`FeedRecorder` uses `gzip.BestSpeed` (`feeds.go:425`). **For this box that is the wrong
end of the trade.** BestSpeed is 7× faster but gives 4.3:1 against 6.1:1 — i.e. ~30% more
disk for CPU that is *already* under 1%:

| Level | CPU at 4 GB/day raw | Retention on a 10 GB disk |
| --- | --- | --- |
| BestSpeed | ~0.04% of one core | ~30% worse |
| **Default (6)** | **~0.27% of one core** | **baseline** |

CPU is ~99% idle — even at the pessimistic 4 GB/day the input is only ~46 KB/s, and it
is never parsed — while the disk is 10 GB and scarce. So the config exposes
`compression` and **defaults to `default` (level 6)**.
BestSpeed remains the right choice if the fleet ever scales past ~20 coins or gains
channels. `BestCompression` (9) is never worth it: +0.2% ratio for 4× the CPU of level 6.

**Measured end to end 2026-10-05 (60 s live capture, 5 coins, 4 channels): 7.1:1 at level
6.** Per channel: `l2Book` 7.5:1, `bbo` 8.3:1, `activeAssetCtx` 8.9:1, `trades` 5.5:1.
So the synthetic 6.1:1 was conservative and `RECORDER_SPEC.md`'s original ~10:1 guess was
optimistic; the real figure sits between them. `trades` compresses worst because the
payload carries transaction hashes, which are high-entropy and incompressible — worth
knowing if `trades` ever becomes the volume leader.

The relative cost/benefit is unchanged and now confirmed: level 6 costs a fraction of a
core and buys ~30% more retention than `BestSpeed`.

### 6.3 Budget on the target droplet

| Component | RAM |
| --- | --- |
| Go runtime + binary | ~15 MB |
| 4 × flate compressor (level 6) | ~4.6 MB |
| 4 × `bufio.Writer` (64 KiB) | ~0.3 MB |
| 4 × queue, worst case (8192 items, disk stalled) | ~15 MB |
| **Total** | **~35 MB** |

Also: ~20 goroutines (per connection: read loop, reconnect loop, ping loop, app-level ping
ticker; per channel: writer goroutine — the data-staleness watchdog goroutine exits
immediately once `DisableDataStaleWatchdog` is set), and CPU well under 1%. **512 MB is
comfortable; 256 MB would work.**

**Revised 2026-10-05 — the disk is not the binding constraint.** A real 60 s capture
measured **53 MB/h raw, 7.5 MB/h compressed** at 5 coins, i.e. ~180 MB/day, so a 10 GB disk
holds ~55 days. This paragraph previously called the disk "the binding constraint", which
assumed the `RECORDER_SPEC.md` §6 estimates (~10:1 on 12 assets); those are ~10× pessimistic
at this universe size. Nothing about the sizing *decision* changes — 512 MB / 1 vCPU / 10 GB
is still the cheapest viable droplet, and `bbo` is still the channel to watch — but the
reason to watch is capture integrity, not running out of room.

**Cheapest viable droplet: 512 MB / 1 vCPU / 10 GB.** Still run one hour before committing to
a long capture and read the per-channel frame counts from `manifest.json`; re-check `bbo`
frame rate and the `trades` max-frame size against §8.1, since those are the two numbers most
likely to move.

---

## 7. Decisions locked

| Decision | Value |
| --- | --- |
| Location | New binary `cmd/hlrecorder` + new package `pkg/services/hyperliquid`. Existing Polymarket path untouched. |
| Output root | `data/hyperliquid/` (already covered by `.gitignore`'s `data/`). |
| Layout | `data/hyperliquid/{meta.json, manifest.json, <channel>/<UTC hour>.jsonl.gz}` |
| Deploy | Separate `deploy-hl.sh` with its own remote dir, so it cannot `rm -rf` the Polymarket capture. |
| Startup dumps | Both `meta.json` and `manifest.json`. |
| Disk guard | On by default, `min_free_bytes: 500 MiB`, **stops cleanly**. Confirmed 2026-10-05 (Kevin): stopping is chosen over warn-only, because a full disk otherwise produces a truncated hour that still looks complete. |
| Compression | Configurable, default `default` (6) — a deliberate deviation from `FeedRecorder`'s `BestSpeed`. |
| Part rotation | **None.** Hourly rotation already bounds files at ~10–40 MB compressed; `DefaultFeedPartBytes` (256 MiB) is meaningless against a 10 GB budget. |
| Connection model | One `WSHyperliquid` per channel (= one socket each); all coins subscribed on each. §1's routing rule, now built *from* `BuildSubscriptions`/`SubscribeFrame` rather than from raw JSON, exactly as the package doc anticipates. |
| Capture path | `SetRawFrameHandler` is the capture of record. The connector's **typed events are advisory telemetry only** — counters, distinct-value checks, anomaly logs — and can never contribute or corrupt a byte. |
| `meta.json` fetch | `InfoClient.MetaRaw` (verbatim body, `json.Valid` checked, never parsed). |
| Sentinels | `resubscribed` on every connect via `SetOnStatusChange` (ordering is guaranteed: `OnConnect` completes before the read loop starts). `disconnected` **carries the venue's reason**, taken from `SetOnDisconnect` (v0.7.2) — which the connector fires *before* the status callback, so the sentinel for a drop is written with that drop's reason already in hand. `stopped` written by us at shutdown. All three carry `ts_ns`; the rx_ns prefix already encodes it, but repeating it inside the JSON keeps a sentinel self-describing if a line is ever lifted out of its file. A capture written by a pre-v0.7.2 build has no `reason` field, so the ingest must treat it as optional. |
| Module boundary | The venue layer lives in the connector; the write path lives here. `pkg/services/hyperliquid` imports `go-exchange-connector` and the standard library — plus `coder/websocket` in tests only, to stand up a local venue. |
| `_meta stopped` | Added beyond `RECORDER_SPEC.md`, so a clean end differs from a cut-off capture. |
| Never overwrite an existing hour | Three guards, because there are three ways to lose an hour: a stale `.open` from a crashed process (preserved as `.open.truncated-<ns>`), a **completed** hour that a restarted run would rename over (preserved as `.replaced-<ns>`), and a receive clock that steps *backwards* across an hour boundary, which used to rotate back onto a finished file (the frame now goes into the current file instead). Each is counted in the manifest: `stale_files`, `replaced_hours`, `clock_regressions`. Silently overwriting a completed hour was a real bug found by a test. |
| `min_free_bytes` is a pointer | The one knob where **both** values are meaningful: `0` disables the guard, an absent key means "use the default". With a plain int64 the safe default would be indistinguishable from "off". Every other optional param stays a plain value, because there 0 is not a legal venue number. |
| `compression: default` = level 6, stated explicitly | Not `gzip.DefaultCompression` (-1) in the mapping, so the manifest records `6` and a reader does not have to know that -1 means 6. |
| No memory-limit knob | The whole process is ~35 MB RSS, so a heap cap would be decoration; the free-space guard is what actually protects the box. (`deploy.sh` sets a `GOME_MAXHEAP` that **nothing in the build graph reads** — verified with `go list -deps` — so its `-heap` flag has never done anything. Not propagated here; worth fixing there.) |
| `deploy-hl.sh` does not wipe data | `deploy.sh` does `rm -rf` on its whole remote dir, which is survivable for a re-derivable Polymarket capture. This one is not, so only the binary and config are replaced, and `-wipe-data` is an explicit opt-in. The script also **refuses to start a second recorder**, because two processes would fight over the same `.open` file and one would lose its bytes. |

---

## 8. Unverified — confirm against one live capture

**Both tools have now run against the venue** (2026-10-05): first a 75 s `.tmp/hlprobe`
probe (4 connections, one per channel, 5 coins), then a real 60 s `hlrecorder` capture that
produced a complete, readable capture — 2,920 frames over 4 channels, every subscription
acknowledged, zero drops, zero write errors, and the hour file correctly renamed from
`.open`. **Items 1–8 are settled; 9–11 record what the 2 h capture's analysis opened.** The
numbers are in §8.1.

| # | Unverified | How to check |
| --- | --- | --- |
| 1 | ~~**Subscription frame shape.**~~ **Settled — and the spec was wrong.** The bare `{"type":"l2Book","coin":"BTC"}` form this document and `RECORDER_SPEC.md` §1 assumed is **not** the protocol; the venue takes `{"method":"subscribe","subscription":{...}}`, one subscription per frame, acknowledged with `{"channel":"subscriptionResponse"}`. **Confirmed in our 4-connection layout:** all four channels delivered data, one clean connect each, zero `error` frames, zero unparseable frames, and zero frames for an unexpected channel. | Done. |
| 2 | ~~**App-level ping.**~~ **Reopened by the 2 h capture, then fixed.** `{"method":"ping"}` is an ordinary text frame answered by `{"channel":"pong"}`; the 75 s probe's "every channel logged exactly 3 pongs" held. But "the connector's 50 s default is comfortably inside the ~60 s idle close" did not: measured over the full run, the interval was **exactly 50.0 s** (72 pongs in hour 09) against a ~60 s idle close. 10 s of margin on a 60 s timer is not margin, and the WS-level control ping is not documented to reset the *application* idle timer, so it does not buy any. Default is now **25 s** (`DefaultAppPingMS`), asserted in the shipped config. | Done 2026-10-05. |
| 3 | ~~**`bbo` frame rate.**~~ **Settled: `bbo` leads on frame count, `l2Book` leads on bytes.** 23.3 frames/s for 5 coins (4.7/s/coin) vs `l2Book`'s 9.3/s — but `l2Book` frames are 3× larger, so bytes/h run 15.1 vs 18.3. Confirmed end to end by the 60 s capture: 526 `l2Book` / 278 `trades` / 1,858 `bbo` / 258 `activeAssetCtx` frames, the same shape at the same rates. | Done — see §8.1. |
| 4 | ~~**Real compression ratio.**~~ **Settled: 7.1:1 at level 6**, measured over the 60 s capture: 53 MB/h raw → 7.5 MB/h compressed → ~180 MB/day. Synthetic frames suggested 4.3–6.1:1 and this document guessed ~10:1, so the truth sat between them. `bbo` compresses best (8.3:1), `trades` worst (5.5:1, transaction hashes). | Done, see §6.2. |
| 5 | ~~**`ReadLimit` headroom.**~~ **REOPENED, and this was the one that mattered.** The 60 s probe's worst frame was **9,003 bytes** (`trades`, a burst), which made the 1 MiB default look like ~116× of headroom. The 2 h capture then produced a single **126,590-byte** `trades` frame — **14× bigger, on five mid-cap coins, three hours later** — leaving **8.3×**, not 116×. The doc had flagged this exact risk (*"`trades` is bursty by nature, and its ~9 KB max is the number most likely to grow"*), and it grew. An oversized frame does not drop the frame: it kills the connection. | Default is now **16 MiB** (`DefaultReadLimitBytes`), ~132× the worst frame seen, and `largest_frame_bytes` is recorded per channel so it can be RE-MEASURED on every long run. The connector already treats a read-limit breach as a per-connection reconnect, never a process exit. Done 2026-10-05. |
| 6 | ~~**`trades[].side` encoding.**~~ **Settled: `"B"`/`"A"`** — never `"buy"/"sell"`. Counted live off the typed events in both runs: `"A"`=225/`"B"`=389 in the probe, `"A"`=421/`"B"`=418 in the capture. | Done. `RECORDER_SPEC.md` §4's field note is now a verified fact rather than a warning. |
| 7 | ~~**Whether 4 connections from one IP are fine long-term**, given the 30 new connections/minute limit and a 500 ms reconnect interval.~~ **Settled by the 2 h run:** one clean connect per channel, `reconnects: 0`, 0 failed connects, 0 drops, 0 write errors, clean hour rotation at all three UTC boundaries, `stop_reason: duration` with a `stopped` sentinel. Four connections from one IP held for two hours. | Done 2026-10-05. |
| 8 | ~~**`disconnected` sentinels carry no reason.**~~ **Fixed in go-exchange-connector v0.7.2** (`SetOnDisconnect(func(error))`) and wired through: the sentinel's `reason` and `ChannelReport.last_disconnect` come from the same error, and the flap detector quotes it instead of listing suspects. The connector hands the error over *before* the status callback, so the file stays consistent without reordering anything here. The older note is still the reason the *decision* to stop is behavioural — a reason is evidence, not a policy. | Done 2026-10-05. |
| 9 | **Findings opened by analysing the 2 h capture** (see §8.3): a delisted market is invisible in its own feed; `resubscribed` was emitted on the *first* connect, so a consumer counted one reconnect per channel on a clean run; the quarantine file name described the file that displaced the orphan rather than the orphan. | All three fixed 2026-10-05: `delisted_policy` (skip/record/fail) reads `isDelisted` at startup and records `coins_skipped`; the first connect emits `subscribed`; quarantine moves to `quarantine/<channel>/<hour>.<kind>-<run_id>.jsonl.gz` with the orphan's own range in `quarantined[]`. |
| 10 | **Where a run's provenance lives.** One `manifest.json` was rewritten at startup and again at shutdown, so the second run on a root destroyed the first run's record — window, counts, stop reason — while its frames survived in quarantine. Run A's record is **unrecoverable**. | Fixed: `manifests/<run_id>.json`, one per run, never overwritten; the root `manifest.json` is kept as a copy of the newest. `run_id` is disambiguated (`-2`) when a restart lands in the same second, and ordering reads `started_ns`, not the file name. |
| 11 | **`failed_connects` is not obtainable.** The connector exposes no callback for a dial that fails, so a run in which every dial fails reports `connect_attempts: 0` — the field counts *successful* dials. Filing this as a connector gap rather than shipping a number that reads as something it is not; the behavioural guard is `checkFlap`. | Connector change needed: a dial-failure callback (or the dial error on the existing status callback). Until then `connect_attempts` must be read as "dials that succeeded". |

### 8.1 Measured 2026-10-05

Two independent measurements: a 60 s end-to-end capture by the real recorder (which is what
the sizing should be read from), and a 75 s `.tmp/hlprobe` probe taken while the probe tool
existed to validate the connection layout (it did not decode frames, so its byte figures are
slightly low).

**A. Real 60 s capture** — `hlrecorder`, 5 coins, 4 channels, `l2Book fast:true`, gzip 6:

| Channel | Frames | Max frame | Raw/hour | On disk/hour | Ratio |
| --- | --- | --- | --- | --- | --- |
| `l2Book` | 526 | 481 B | 15.1 MB | 2.0 MB | 7.5:1 |
| `trades` | 278 | 8,295 B | 14.6 MB | 2.7 MB | 5.5:1 |
| `bbo` | 1,858 | 148 B | 18.3 MB | 2.2 MB | 8.3:1 |
| `activeAssetCtx` | 258 | 325 B | 5.2 MB | 0.6 MB | 8.9:1 |
| **total** | **2,920** | | **53 MB** | **7.5 MB** | **7.1:1** |

Every subscription was acknowledged, no frame was dropped, no write failed, and the hour
file was renamed from `.open` on shutdown as designed.

**A′. Real 2 h capture, 2026-10-05 08:48–10:48 UTC** — the same config, 216,664 frames,
8.8 MB on disk (6.8:1). This is what the numbers in A should be read against:

| Channel | Frames/2 h | Raw/hour (re-measured) | 60 s figure | Drift |
| --- | --- | --- | --- | --- |
| `l2Book` | 66,358 | 12.9 MB | 15.1 MB | −15% |
| `trades` | 10,178 | **4.3 MB** | 14.6 MB | **−71%** |
| `bbo` | 103,805 | **7.3 MB** | 18.3 MB | **−60%** |
| `activeAssetCtx` | 35,323 | 5.3 MB | 5.2 MB | +2% |
| **total** | **215,672** | **29.8 MB** | **53 MB** | **−44%** |

Two conclusions, and the second is the important one:

- **A short run is not a volume measurement.** The 60 s sample overpredicted total volume by
  ~1.8×, and the error is not uniform: `l2Book` and `activeAssetCtx` (the paced feeds) held
  to within 15%, while `trades` and `bbo` (the event-driven ones) were off by 2.5–3.4×. Sizing
  a disk from a probe is guesswork with a plausible-looking number attached.
- **The largest frame is the number a probe gets wrong in the dangerous direction.** The 60 s
  run peaked at 8,295 B; the 2 h run produced 126,590 B — see §8 item 5, where that 14×
  growth turned a comfortable-looking read limit into an 8.3× margin.

**B. `.tmp/hlprobe`, 75 s**, 4 connections, one per channel, 5 coins:

| Channel | Data frames | Data/s | Per coin/s | Max frame | Raw MB/h |
| --- | --- | --- | --- | --- | --- |
| `l2Book` | 700 | 9.33 | 1.87 | 480 B | 15.56 |
| `trades` | 250 | 3.33 | 0.67 | 9,003 B | 8.42 |
| `bbo` | 1,746 | 23.28 | 4.66 | 148 B | 12.03 |
| `activeAssetCtx` | 370 | 4.93 | 0.99 | 324 B | 5.64 |
| **total** | **3,066** | **40.9** | | | **42** |

Four things this settles:

- **The ~2 Hz `l2Book` throttle is real** — 1.87 frames/s/coin. `RECORDER_SPEC.md` §1's
  "resolution is ~500 ms" ceiling is a measured property of the venue, not a doc claim.
- **`activeAssetCtx` is once per block** — 0.99/s/coin, exactly as described.
- **Heartbeats are cheap and reliable:** 5 acks + 3 pongs per channel, no state changes.
  `ACK == len(coins)` is a *positive* confirmation that every subscription was accepted —
  better evidence than a "no frames in N seconds" timer, and it is available within a second
  of startup. The recorder asserts it and reports a shortfall in the manifest.
- **The disk is not the binding constraint it was assumed to be.** ~30 MB/h raw at 5 coins
  (2 h measurement) is ~100 MB/day compressed, so the 10 GB target holds ~100 days — the
  earlier ~55-day figure came from the 60 s extrapolation. §6.3 treated the disk as the thing
  that decides droplet size; the real constraint is that a capture is *irreplaceable*, not
  that it is large. `min_free_bytes: 500 MiB` can stay where it is — it now needs to survive
  a reboot loop, not a full disk.

**Caveat, now discharged:** the earlier version of this section said "60–75 s is one sample…
a full hour is the next check". That check is A′. What it shows is that the *ratio* between
channels is robust (paced vs event-driven is a stable property) while the absolute MB/h from a
short run is not, in either direction. Volume planning should come from a run of at least an
hour, and `largest_frame_bytes` from the longest run you have.

### 8.3 Findings from the 2 h capture's data

Three things the analysis of the real capture added, all of them invisible in a probe:

- **`resubscribed` was emitted on the initial connect.** The manifest said `reconnects: 0`;
  a consumer counting `resubscribed`/`disconnected` counted **4** reconnect events, one per
  channel. First connect now emits `subscribed`, so the count is correct with no consumer
  change (§4.4, `sentinel.go`).
- **A delisted market is not detectable from its feed.** `vntl:OPENAI` is `isDelisted: true`
  in its own dex's universe, and it delivered 13,242 `l2Book` updates and 30 trades over two
  hours — with **zero** `bbo` frames. Because `l2Book` is *paced*, its per-coin frame counts
  were **identical** to every live coin's (13,242 each), so the channel that carries the most
  data was the one that could not reveal it. Now read at startup and governed by
  `delisted_policy` (§8 item 9).
- **The quarantine name described the wrong file.** `<name>.jsonl.gz.replaced-<rx_ns>`: the
  suffix is the **first `rx_ns` of the new file**, not anything about the orphan, and the
  orphan's own range is what a reader needs to reconcile a hole. Verified against all four
  quarantined files. Now `quarantine/<channel>/<hour>.<kind>-<run_id>.jsonl.gz` with the
  range recorded in the manifest.

### 8.2 The typed path pays for itself

Because the connector decodes every frame regardless (we use `SetRawFrameHandler`, which does
*not* replace parsing), items 4–6 can be answered **from the discarded typed events** at no
extra cost: tally distinct `HyperliquidTradeEvent.Side` values, track the largest `frame`
length seen in the raw hook, and count frames per channel. That is exactly the §3.4
"counters and quiet-channel warnings" requirement, arriving as a by-product rather than as a
second parser — and it is why the telemetry dispatcher is worth mounting even though the
capture never reads an event.

The standing danger to guard against is the reverse: **no telemetry number may ever be able
to suppress a frame.** The raw hook enqueues unconditionally; counters are incremented after
that enqueue returns, and a full connector event queue is a warning, never a drop.

---

## 9. What "updating the collector to support Hyperliquid" means

Three options; **A is chosen**, B and C are recorded for later.

**A. A separate binary in the same repo (chosen).** `cmd/hlrecorder` + `pkg/services/hyperliquid`.
Zero risk to the working Polymarket collector, no venue abstraction to invent, and the two
share only `websocket` (indirectly, through the connector) and `runtime` — plus the new
`pkg/hyperliquid`. Cost: two binaries to build and deploy — mitigated by `deploy-hl.sh`.

**B. A venue abstraction inside `cmd/collector`.** Would require splitting
`EventCollector`/`RecordingSession`/`FeedRecorder` behind an interface and untangling the
epoch model from the write path. Large, invasive, and buys nothing today, because the two
venues share no write path (typed+epoch vs raw+hourly).

**C. Grow `pkg/hyperliquid` in `go-exchange-connector`.** The reusable parts are the
subscription builders and the `{"type":"meta"}` fetch — but this recorder never parses, so
it needs almost none of it. Worth doing only when a *second* consumer appears (e.g. the
Nautilus Hyperliquid adapter, or a fill-model calibration tool). Until then, keeping it
local avoids slowing the connector's release cycle for one consumer.

> **This has since happened** (v0.7.0, 2026-10-04; pinned at v0.7.2 on 2026-10-05), so the
> three options are no longer alternatives. The venue layer is now C's, the write path is A's,
> and the split fell exactly where this section predicted: the connector owns subscriptions,
> transport and `/info`, while the recorder — which still parses nothing — consumes **one**
> function from it, the raw frame hook. "It needs almost none of it" turned out to be true;
> what it needed was one hook, not a client.

**Explicitly out of scope:** `py_perpbt.data.ingest` (the consumer, in another repo) and
anything that parses frames. Applying funding inside the backtest remains an open gap on
the ingest side per `RECORDER_SPEC.md` §7 — that is not a recorder problem, but it will
need a decision before funding data is usable.

---

## 10. Plan of record — **completed 2026-10-05**

Rewritten for v0.7.1, then executed. The old steps 1 and 5 (channel registry, subscription
bodies, ping ticker, connection management) turned out to be the connector's, so the plan
started with the one thing v0.7.1 cannot supply: **the write path**.

| # | Step | Status |
| --- | --- | --- |
| 0 | `.tmp/hlprobe` — 4 managers, one channel each, against the live venue | ✅ settled §8 items 1–2 in our layout |
| 1 | `writer.go` — line format, UTC-hour rotation, `.open` → final, timer flush | ✅ including the three never-overwrite guards |
| 2 | `sink.go` — queue, writer goroutine, flush ticker, drain, counters, drops | ✅ |
| 3 | `config.go` — strict load, `Validate` that delegates to the connector | ✅ no `channels.go` of ours, no pointer-typed params, no duplicated rules |
| 4 | `meta.go` — `meta.json` via `MetaRaw`, manifest write + shutdown rewrite | ✅ |
| 5 | `recorder.go` — 4 × `NewWithOptions` + raw hook + sentinels + telemetry + disk guard | ✅ |
| 6 | `cmd/hlrecorder/main.go` — flags, signals, shutdown, summary, exit codes | ✅ |
| 7 | `collector_hl.yaml` + `deploy-hl.sh` | ✅ |
| 8 | Gate: `gofmt`, `go build`, `go vet`, `go test`, `go test -race` | ✅ all green |
| 9 | ~~One-hour live run; re-tune from the real numbers~~ | ✅ **Done** — a 2 h capture (08:48:29→10:48:29 UTC, 216,664 frames, 8.8 MB on disk = 6.8:1) settled §8 items 2 and 7 and reopened item 5. See §8.1 for the re-measured volumes. |

Plus the `RECORDER_SPEC.md` §9 checklist, and these additions:

- [x] Disk guard stops **cleanly** at the threshold (`.open` → final still happens) — pinned by
      `TestRecorderStopsCleanlyWhenFreeSpaceRunsOut`, which asserts the hour file is renamed
      and the last line is the `stopped` sentinel
- [x] `meta.json` fetched before any frame is written; absent `meta` fails the run
- [x] `manifest.json` rewritten at shutdown with `ended_ns` and per-channel counts
- [x] Per-channel drop counts non-zero ⇒ the capture is visibly not clean — drops,
      dropped sentinels, write errors, stale files, replaced hours and clock regressions all
      land in `channel_reports[]`, and `main` prints a warning line for any of them
- [x] A quiet channel warns rather than hiding a failed subscription — plus the stronger
      check: `acks == subscriptions` is asserted and a shortfall is recorded per channel
- [x] `deploy-hl.sh` cannot touch `/root/go-collector` — the guard is a tripwire on the
      remote path, and it fires before anything else runs
- [~] `.open` → final rename verified by killing the process mid-hour — covered by tests that
      abandon a flushed writer (the partial hour is readable, the name stays `.open`), but an
      actual `kill -9` on a live run has **not** been performed

### What is still open

1. **A full-hour live run.** 60 s proves the plumbing; an hour is what settles §8 item 7
   (four connections from one IP over time, the only question a short run cannot touch) and
   gives a trustworthy absolute volume rather than an extrapolation.
2. **`kill -9` mid-hour**, for the same reason: the crash path is tested but not yet
   experienced.
3. **`download.sh` / `clear.sh`** still assume the Polymarket `data/` tree (§3.4). They are
   ops, not the recorder, so they are the natural next pair of small tasks.
4. ~~**The `disconnected` reason** (§8 item 8) needs a connector change to close.~~
   **Closed** by go-exchange-connector v0.7.2, which added `SetOnDisconnect(func(error))`;
   the reason is now recorded in the sentinel (`reason`) and the manifest
   (`channel_reports[].last_disconnect`), and quoted in the flap-detector error.
5. **The ingest side** — `py_perpbt.data.ingest` — is out of scope (§9), but note that it now
   has a *hard* requirement discovered during this build: the capture contains the venue's
   handshake frames (`subscriptionResponse`, `pong`) and the recorder's `_meta` sentinels
   inline, so a converter that assumes every line is market data fails on line 1.
   `RECORDER_SPEC.md` §7 records this.
6. **The dead `GOME_MAXHEAP`** in `deploy.sh` (§7): the `-heap` flag it advertises has never
   been read by anything. Either wire up `GOMEMLIMIT` or drop the flag and the README line.
