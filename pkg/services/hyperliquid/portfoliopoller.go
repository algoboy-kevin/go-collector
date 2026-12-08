package hyperliquid

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// PortfolioChannel is the capture directory (and manifest channel name) for the
// account-state poller. It has no WebSocket subscription: like bookAnchors it is a REST
// dumper that shares the capture root, the hour-file framing and the run's manifest.
const PortfolioChannel = "portfolio"

// The four /info request types the poller issues. They are recorded in the line envelope
// so a reader can tell a clearinghouse state from an open-orders array without guessing
// from the payload.
const (
	PortfolioClearinghouse = "clearinghouseState"
	PortfolioOpenOrders    = "frontendOpenOrders"
	PortfolioPerpDexs      = "perpDexs"
	PortfolioFillsByTime   = "userFillsByTime"
)

// Poll round triggers, as recorded in the manifest.
const (
	PortfolioStartup   = "startup"
	PortfolioReconnect = "reconnect"
	PortfolioPeriodic  = "periodic"
)

// Venue limits, from the Hyperliquid docs (exchange-docs-hub catalog.json → the
// hyperliquid llms-full source, section "Retrieve a user's fills by time"): a
// userFillsByTime response carries AT MOST 2000 fills, and only the 10000 most recent
// fills are available at all. The cap is not an error the venue returns, so the poller
// has to detect it by exhausting the pages and say so.
const (
	FillsPageLimit  = 2000
	FillsHistoryCap = 10000
	// fillsMaxPages bounds one backfill at the cap's worth of pages plus one, so a venue
	// that returns a full page forever costs a bounded number of requests.
	fillsMaxPages = FillsHistoryCap/FillsPageLimit + 1
)

// Poller defaults.
const (
	DefaultPortfolioPollInterval = 300 * time.Second
	DefaultPerpDexsSweep         = 20 * time.Minute
	DefaultFillsStartLookback    = time.Hour
	// DefaultPortfolioDelay spaces consecutive REST calls inside one round, so a round
	// over several dexes does not burst against the /info request budget.
	DefaultPortfolioDelay = 100 * time.Millisecond
	// portfolioFetchTimeout bounds one REST call, so a hung request costs one sample.
	portfolioFetchTimeout = 10 * time.Second
)

// PortfolioConfig configures the account-state poller (portfoliopoller.go).
//
// The poller records the account side of the capture: collateral and positions per dex
// (clearinghouseState), resting orders (frontendOpenOrders), the dex list (perpDexs) and
// a fill backfill (userFillsByTime) that closes the gap a dropped `userFills` socket
// leaves. It is optional; absent or enabled=false changes nothing in the capture.
type PortfolioConfig struct {
	// Enabled turns the poller on. Off by default.
	Enabled bool `yaml:"enabled"`

	// PollIntervalSecs is the cadence of one clearinghouseState + frontendOpenOrders
	// round across the active dexes. 0 selects 300s; the floor is 30s because the
	// venue's /info budget is shared with every other client on the IP and
	// clearinghouseState weighs 2 per call.
	PollIntervalSecs int `yaml:"poll_interval_s"`

	// PerpDexsSweepSecs is how often the perpDexs list is re-read, so a dex deployed
	// mid-capture joins the poll set. 0 selects 20 minutes (the card's 15-30 min band).
	PerpDexsSweepSecs int `yaml:"perp_dexs_sweep_s"`

	// FillsStartLookbackSecs bounds the fill backfill a STARTUP round performs. A
	// reconnect round starts from the newest fill already seen, so this only decides how
	// far back the very first round reaches. 0 selects one hour.
	FillsStartLookbackSecs int `yaml:"fills_start_lookback_s"`

	// Dexes optionally pins the non-default dexes to poll, instead of learning them
	// from perpDexs. The default dex ("" on the wire) is always polled.
	Dexes []string `yaml:"dexes"`
}

// PollInterval returns the effective poll cadence.
func (p PortfolioConfig) PollInterval() time.Duration {
	if p.PollIntervalSecs <= 0 {
		return DefaultPortfolioPollInterval
	}
	return time.Duration(p.PollIntervalSecs) * time.Second
}

// SweepInterval returns the effective perpDexs sweep cadence.
func (p PortfolioConfig) SweepInterval() time.Duration {
	if p.PerpDexsSweepSecs <= 0 {
		return DefaultPerpDexsSweep
	}
	return time.Duration(p.PerpDexsSweepSecs) * time.Second
}

// FillsLookback returns the effective startup lookback for the fill backfill.
func (p PortfolioConfig) FillsLookback() time.Duration {
	if p.FillsStartLookbackSecs <= 0 {
		return DefaultFillsStartLookback
	}
	return time.Duration(p.FillsStartLookbackSecs) * time.Second
}

// portfolioHead is the envelope around one REST body, mirroring the venue's own
// `{"channel":...,"data":...}` frame shape so a reader handles this channel with the
// parser it already has. The request fields are the recorder's own accounting: the
// verbatim body alone does not say which /info call produced it.
type portfolioHead struct {
	Channel string `json:"channel"`
	Request string `json:"request"`
	User    string `json:"user,omitempty"`
	Dex     string `json:"dex,omitempty"`
	StartMS int64  `json:"start_time_ms,omitempty"`
	EndMS   int64  `json:"end_time_ms,omitempty"`
}

// PortfolioManifest is the poller's entry in the run manifest. It carries the cadence,
// the dex set actually polled and the REST-side accounting a sink cannot see.
type PortfolioManifest struct {
	Enabled           bool     `json:"enabled"`
	PollIntervalSecs  int      `json:"poll_interval_s"`
	DexSweepSecs      int      `json:"perp_dexs_sweep_s"`
	FillsLookbackSecs int      `json:"fills_start_lookback_s"`
	User              string   `json:"user,omitempty"`
	Dexes             []string `json:"dexes,omitempty"`
	// Rounds counts poll rounds by trigger (startup, reconnect, periodic).
	Rounds map[string]int64 `json:"rounds,omitempty"`
	// Polls counts the clearinghouseState+open-orders pairs attempted, Fetches every REST
	// call attempted, Failures those that errored or returned a body that cannot be put
	// on one line.
	Polls     int64 `json:"polls"`
	Fetches   int64 `json:"fetches"`
	Failures  int64 `json:"failures"`
	DexSweeps int64 `json:"dex_sweeps"`
	// FillsBackfilled counts fills written from userFillsByTime; Backfills counts the
	// backfill runs. FillsCapHit is set when a backfill exhausted the venue's 10000-fill
	// history window, which means older fills are GONE, not merely unfetched.
	FillsBackfilled int64 `json:"fills_backfilled"`
	Backfills       int64 `json:"backfills"`
	FillsCapHit     int64 `json:"fills_cap_hit"`
	// UnknownCoins counts coins seen in account frames that are not in the configured
	// universe. Static universe: they are logged, never subscribed.
	UnknownCoins []string `json:"unknown_coins,omitempty"`
	LastError    string   `json:"last_error,omitempty"`
}

// dexPollState tracks one HIP-3 dex across rounds. "Active" means the last round found a
// position or a resting order there; a dex that has never been probed is polled once so
// a pre-existing position cannot be missed by starting from nothing.
type dexPollState struct {
	probed bool
	active bool
}

// portfolioPoller samples the account over REST on its own sink.
type portfolioPoller struct {
	info      InfoClient
	sink      *Sink
	user      string
	pollEvery time.Duration
	sweepEver time.Duration
	lookback  time.Duration
	delay     time.Duration
	now       func() time.Time
	// pollTick / sweepTick override the tickers; tests drive them by hand.
	pollTick  <-chan time.Time
	sweepTick <-chan time.Time

	trigger chan string // reconnect requests, coalesced (cap 1)

	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu         sync.Mutex
	dexes      []string
	dexState   map[string]*dexPollState
	lastFillMS int64
	// lastSweepMS is when perpDexs was last read successfully; 0 until the first sweep.
	lastSweepMS int64
	rounds      map[string]int64
	lastError   string
	unknown     map[string]int64

	polls     atomic.Int64
	fetches   atomic.Int64
	failures  atomic.Int64
	sweeps    atomic.Int64
	fills     atomic.Int64
	backfills atomic.Int64
	capHits   atomic.Int64
}

func newPortfolioPoller(info InfoClient, sink *Sink, cfg PortfolioConfig, user string,
	now func() time.Time, pollTick, sweepTick <-chan time.Time) *portfolioPoller {
	delay := DefaultPortfolioDelay
	p := &portfolioPoller{
		info: info, sink: sink, user: user,
		pollEvery: cfg.PollInterval(), sweepEver: cfg.SweepInterval(), lookback: cfg.FillsLookback(),
		delay: delay, now: now, pollTick: pollTick, sweepTick: sweepTick,
		trigger:  make(chan string, 1),
		dexState: map[string]*dexPollState{},
		rounds:   map[string]int64{},
		unknown:  map[string]int64{},
	}
	for _, dex := range cfg.Dexes {
		dex = strings.TrimSpace(dex)
		if dex == "" {
			continue
		}
		p.addDex(dex)
	}
	return p
}

// Request asks for a round, used after a user-stream reconnect to close the fill gap.
// Never blocks: a pending request is coalesced.
func (p *portfolioPoller) Request(reason string) {
	select {
	case p.trigger <- reason:
	default:
	}
}

// Start launches the poll loop. The startup round runs inside it so a slow /info call
// cannot delay the WebSocket connections; the capture comes first, the poll is a bonus.
func (p *portfolioPoller) Start(ctx context.Context) {
	ctx, p.cancel = context.WithCancel(ctx)
	p.wg.Add(1)
	go p.loop(ctx)
}

// Stop ends the loop and waits for any in-flight round, so nothing can enqueue onto the
// sink after the recorder starts closing it. Idempotent.
func (p *portfolioPoller) Stop() {
	if p.cancel != nil {
		p.cancel()
	}
	p.wg.Wait()
}

func (p *portfolioPoller) loop(ctx context.Context) {
	defer p.wg.Done()

	p.round(ctx, PortfolioStartup)

	pollC, sweepC := p.pollTick, p.sweepTick
	if pollC == nil && p.pollEvery > 0 {
		t := time.NewTicker(p.pollEvery)
		defer t.Stop()
		pollC = t.C
	}
	if sweepC == nil && p.sweepEver > 0 {
		t := time.NewTicker(p.sweepEver)
		defer t.Stop()
		sweepC = t.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case reason := <-p.trigger:
			p.round(ctx, reason)
		case <-pollC:
			p.round(ctx, PortfolioPeriodic)
		case <-sweepC:
			p.sweep(ctx)
		}
	}
}

// round is one full sample: the dex sweep when due, a clearinghouseState +
// frontendOpenOrders pair per active dex, then the fill backfill.
//
// A failure costs that call, never the round: an account sample is a bonus on top of the
// stream, and the capture must not be able to be stopped by the /info endpoint.
func (p *portfolioPoller) round(ctx context.Context, reason string) {
	p.mu.Lock()
	p.rounds[reason]++
	p.mu.Unlock()

	if !p.swept() || reason == PortfolioStartup {
		p.sweep(ctx)
	}

	for i, dex := range p.pollDexes() {
		if ctx.Err() != nil {
			return
		}
		if i > 0 {
			p.pause(ctx)
		}
		p.polls.Add(1)
		chBody, chErr := p.call(ctx, portfolioHead{
			Channel: PortfolioChannel, Request: PortfolioClearinghouse, User: p.user, Dex: dex,
		}, map[string]any{"type": PortfolioClearinghouse, "user": p.user, "dex": dex})
		if chErr != nil {
			p.recordError(fmt.Sprintf("clearinghouseState dex=%s: %v", dexLabel(dex), chErr))
			slog.Warn("hyperliquid: portfolio clearinghouseState failed", "dex", dexLabel(dex), "err", chErr)
		}
		p.pause(ctx)
		ordBody, ordErr := p.call(ctx, portfolioHead{
			Channel: PortfolioChannel, Request: PortfolioOpenOrders, User: p.user, Dex: dex,
		}, map[string]any{"type": PortfolioOpenOrders, "user": p.user, "dex": dex})
		if ordErr != nil {
			p.recordError(fmt.Sprintf("frontendOpenOrders dex=%s: %v", dexLabel(dex), ordErr))
			slog.Warn("hyperliquid: portfolio frontendOpenOrders failed", "dex", dexLabel(dex), "err", ordErr)
		}
		p.observeDex(ctx, dex, chBody, ordBody)
	}

	p.backfillFills(ctx, reason)
}

// sweep re-reads perpDexs and merges the names into the poll set. A dex deployed after
// startup joins on the next sweep; nothing is ever removed, so a transient empty
// response cannot silently stop polling a dex the account holds a position on.
func (p *portfolioPoller) sweep(ctx context.Context) {
	if p.sink == nil {
		return
	}
	body, err := p.call(ctx, portfolioHead{Channel: PortfolioChannel, Request: PortfolioPerpDexs},
		map[string]any{"type": PortfolioPerpDexs})
	if err != nil {
		p.recordError(fmt.Sprintf("perpDexs: %v", err))
		slog.Warn("hyperliquid: portfolio perpDexs sweep failed", "err", err)
		return
	}
	p.sweeps.Add(1)
	for _, name := range parsePerpDexNames(body) {
		p.addDex(name)
	}
	p.mu.Lock()
	p.lastSweepMS = p.now().UnixMilli()
	p.mu.Unlock()
}

// addDex adds a non-default dex to the poll set, idempotently.
func (p *portfolioPoller) addDex(dex string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.dexState[dex]; ok {
		return
	}
	p.dexState[dex] = &dexPollState{}
	p.dexes = append(p.dexes, dex)
}

// swept reports whether perpDexs has been read at least once this run.
func (p *portfolioPoller) swept() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lastSweepMS > 0
}

// pollDexes returns the dexes to sample this round: the default dex, then every HIP-3 dex
// that is either active or not yet probed. A dex that answers with no positions and no
// orders is dropped from the poll set after its first probe and re-admitted by the next
// sweep — the account side of 20 HIP-3 dexes at 300s would otherwise be pure waste.
func (p *portfolioPoller) pollDexes() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, 0, len(p.dexes)+1)
	out = append(out, DefaultDex)
	for _, dex := range p.dexes {
		st := p.dexState[dex]
		if st == nil || !st.probed || st.active {
			out = append(out, dex)
		}
	}
	return out
}

// observeDex folds one round's two bodies into the dex's activity state.
//
// A body that cannot be read counts as active: keeping a request that turns out to be
// unnecessary costs 2 units of /info weight, dropping one that was necessary loses a
// position from the capture.
func (p *portfolioPoller) observeDex(_ context.Context, dex string, chBody, ordBody []byte) {
	active := true
	if chBody != nil && ordBody != nil {
		active = clearinghouseActive(chBody) || len(openOrders(ordBody)) > 0
	}
	p.mu.Lock()
	st := p.dexState[dex]
	if st == nil {
		st = &dexPollState{}
		p.dexState[dex] = st
		p.dexes = append(p.dexes, dex)
	}
	st.probed = true
	st.active = active
	p.mu.Unlock()
}

// backfillFills pages userFillsByTime from the newest fill already seen (or the startup
// lookback) to now, so a fill that arrived while `userFills` was disconnected is in the
// capture. The overlap with the WebSocket stream is deliberate: the converter dedupes
// fills on (tid, oid, ts), and a gap is unrecoverable while a duplicate is not.
func (p *portfolioPoller) backfillFills(ctx context.Context, reason string) {
	if p.sink == nil {
		return
	}
	nowMS := p.now().UnixMilli()
	p.mu.Lock()
	start := p.lastFillMS
	p.mu.Unlock()
	if start <= 0 {
		start = nowMS - p.lookback.Milliseconds()
	} else {
		start++ // inclusive startTime; the last fill is already recorded
	}
	if start >= nowMS {
		return
	}

	p.backfills.Add(1)
	var total int64
	for page := 0; page < fillsMaxPages && ctx.Err() == nil; page++ {
		if page > 0 {
			p.pause(ctx)
		}
		head := portfolioHead{
			Channel: PortfolioChannel, Request: PortfolioFillsByTime, User: p.user,
			StartMS: start, EndMS: nowMS,
		}
		body, err := p.call(ctx, head, map[string]any{
			"type": PortfolioFillsByTime, "user": p.user, "startTime": start, "endTime": nowMS,
		})
		if err != nil {
			p.recordError(fmt.Sprintf("userFillsByTime: %v", err))
			slog.Warn("hyperliquid: portfolio fill backfill failed", "reason", reason, "err", err)
			return
		}
		fills := parseFills(body)
		total += int64(len(fills))
		p.fills.Add(int64(len(fills)))
		if len(fills) == 0 {
			break
		}
		last := fills[len(fills)-1].Time
		p.mu.Lock()
		if last > p.lastFillMS {
			p.lastFillMS = last
		}
		p.mu.Unlock()
		if len(fills) < FillsPageLimit {
			break
		}
		next := last + 1
		if next <= start {
			// A full page whose newest timestamp did not advance would loop forever.
			break
		}
		start = next
	}

	if total >= FillsHistoryCap {
		p.capHits.Add(1)
		slog.Warn("hyperliquid: fill backfill exhausted the venue's 10000-fill history window; older fills are not available from userFillsByTime",
			"fills", total, "reason", reason)
	}
}

// call performs one REST request and enqueues its body as one capture line. rx is taken
// as the request returns: it is the instant the body was in hand.
func (p *portfolioPoller) call(ctx context.Context, head portfolioHead, payload map[string]any) ([]byte, error) {
	p.fetches.Add(1)
	cctx, cancel := context.WithTimeout(ctx, portfolioFetchTimeout)
	defer cancel()

	body, err := p.info.Post(cctx, payload)
	rx := p.now()
	if err != nil {
		p.failures.Add(1)
		return nil, err
	}
	line, err := portfolioLine(head, body)
	if err != nil {
		p.failures.Add(1)
		return nil, err
	}
	if !p.sink.Enqueue(rx, line) {
		// The sink counts the drop in its own report; nothing more to do here.
		return body, fmt.Errorf("portfolio queue full or closed, sample dropped")
	}
	return body, nil
}

func (p *portfolioPoller) pause(ctx context.Context) {
	if p.delay <= 0 {
		return
	}
	select {
	case <-ctx.Done():
	case <-time.After(p.delay):
	}
}

func (p *portfolioPoller) recordError(msg string) {
	p.mu.Lock()
	p.lastError = msg
	p.mu.Unlock()
}

// noteUnknownCoin records a coin seen in an account frame that is not in the configured
// universe. Static universe: this logs and counts, and never subscribes.
func (p *portfolioPoller) noteUnknownCoin(coin string) {
	p.mu.Lock()
	first := p.unknown[coin] == 0
	p.unknown[coin]++
	p.mu.Unlock()
	if first {
		slog.Warn("hyperliquid: coin seen in an account frame is not in the configured universe; static universe, not subscribed",
			"coin", coin, "user", p.user)
	}
}

func (p *portfolioPoller) manifest(cfg PortfolioConfig) *PortfolioManifest {
	p.mu.Lock()
	defer p.mu.Unlock()
	m := &PortfolioManifest{
		Enabled:           true,
		PollIntervalSecs:  int(cfg.PollInterval() / time.Second),
		DexSweepSecs:      int(cfg.SweepInterval() / time.Second),
		FillsLookbackSecs: int(cfg.FillsLookback() / time.Second),
		User:              p.user,
		Dexes:             append([]string(nil), p.dexes...),
		Polls:             p.polls.Load(),
		Fetches:           p.fetches.Load(),
		Failures:          p.failures.Load(),
		DexSweeps:         p.sweeps.Load(),
		FillsBackfilled:   p.fills.Load(),
		Backfills:         p.backfills.Load(),
		FillsCapHit:       p.capHits.Load(),
		LastError:         p.lastError,
	}
	if len(p.rounds) > 0 {
		m.Rounds = make(map[string]int64, len(p.rounds))
		for k, v := range p.rounds {
			m.Rounds[k] = v
		}
	}
	if len(p.unknown) > 0 {
		m.UnknownCoins = make([]string, 0, len(p.unknown))
		for coin := range p.unknown {
			m.UnknownCoins = append(m.UnknownCoins, coin)
		}
	}
	return m
}

// ─────────────────────────────────────────────────────────────
// Payload helpers
// ─────────────────────────────────────────────────────────────

// portfolioLine wraps a REST body in the channel envelope. The body must be a single
// line of valid JSON, because the file format is one record per line: a body that is not
// is refused (and counted) rather than written in a way that would corrupt its
// neighbours.
func portfolioLine(head portfolioHead, body []byte) ([]byte, error) {
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return nil, fmt.Errorf("empty body")
	}
	if bytes.ContainsAny(body, "\r\n") {
		return nil, fmt.Errorf("body contains a newline")
	}
	if !json.Valid(body) {
		return nil, fmt.Errorf("body is not valid JSON")
	}
	envelope := struct {
		portfolioHead
		Data json.RawMessage `json:"data"`
	}{portfolioHead: head, Data: body}
	return json.Marshal(envelope)
}

// parsePerpDexNames extracts the dex names from a perpDexs body. The venue's response is
// an array whose FIRST element is null (the default dex, which has no name) and whose
// remaining elements are {"name":"...","fullName":"..."} objects.
func parsePerpDexNames(body []byte) []string {
	var entries []json.RawMessage
	if err := json.Unmarshal(body, &entries); err != nil {
		return nil
	}
	var out []string
	for _, raw := range entries {
		raw = bytes.TrimSpace(raw)
		if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
			continue
		}
		var dex struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(raw, &dex); err != nil {
			continue
		}
		if name := strings.TrimSpace(dex.Name); name != "" {
			out = append(out, name)
		}
	}
	return out
}

// clearinghouseActive reports whether a clearinghouseState body describes anything: a
// position, or a non-zero account value. A body that cannot be read is treated as active
// (see observeDex).
func clearinghouseActive(body []byte) bool {
	var state struct {
		AssetPositions []json.RawMessage `json:"assetPositions"`
		MarginSummary  struct {
			AccountValue string `json:"accountValue"`
		} `json:"marginSummary"`
	}
	if err := json.Unmarshal(body, &state); err != nil {
		return true
	}
	if len(state.AssetPositions) > 0 {
		return true
	}
	v := strings.TrimSpace(state.MarginSummary.AccountValue)
	return v != "" && v != "0" && v != "0.0" && v != "0.00"
}

// openOrders parses a frontendOpenOrders body just far enough to count it.
func openOrders(body []byte) []json.RawMessage {
	var orders []json.RawMessage
	if err := json.Unmarshal(body, &orders); err != nil {
		return nil
	}
	return orders
}

// fill is the only part of a userFillsByTime element the poller reads: its venue time,
// which is where the next backfill starts.
type fill struct {
	Time int64 `json:"time"`
	Tid  int64 `json:"tid"`
}

func parseFills(body []byte) []fill {
	var fills []fill
	if err := json.Unmarshal(body, &fills); err != nil {
		return nil
	}
	return fills
}

// ─────────────────────────────────────────────────────────────
// Static universe watch
// ─────────────────────────────────────────────────────────────

// coinWatch notices a coin in an account stream that is not in the configured universe.
//
// It is telemetry, not a subscription path: the subscription set is built once, at
// Start, from the config's coins and never changes. A coin first seen later in
// `orderUpdates`/`userFills` is logged and counted in the manifest, because the design
// forbids a dynamic subscribe — a study whose universe grew mid-capture would otherwise
// blend two instrument sets, which is exactly what on_universe_change exists to refuse.
//
// The scan looks for `"coin":"` inside the raw frame. That is a byte search, not a parse:
// it cannot lose or alter a frame (the frame is enqueued before it runs), and a frame it
// misreads costs a log line, never data.
type coinWatch struct {
	configured map[string]bool
	mu         sync.Mutex
	seen       map[string]int64
}

func newCoinWatch(coins []string) *coinWatch {
	w := &coinWatch{configured: make(map[string]bool, len(coins)), seen: map[string]int64{}}
	for _, c := range coins {
		w.configured[c] = true
	}
	return w
}

// Observe records every coin-shaped token in a frame and returns the newly seen unknown
// ones (so the caller can log them once).
func (w *coinWatch) Observe(frame []byte) []string {
	const marker = `"coin":"`
	var out []string
	for {
		i := bytes.Index(frame, []byte(marker))
		if i < 0 {
			return out
		}
		rest := frame[i+len(marker):]
		j := bytes.IndexByte(rest, '"')
		if j < 0 {
			return out
		}
		coin := string(rest[:j])
		frame = rest[j+1:]
		if coin == "" {
			continue
		}
		w.mu.Lock()
		_, known := w.seen[coin]
		w.seen[coin] = w.seen[coin] + 1
		w.mu.Unlock()
		if !known && !w.configured[coin] {
			out = append(out, coin)
		}
	}
}

// Unknown returns the coins observed but not configured, with their occurrence counts.
func (w *coinWatch) Unknown() map[string]int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := map[string]int64{}
	for coin, n := range w.seen {
		if !w.configured[coin] {
			out[coin] = n
		}
	}
	return out
}
