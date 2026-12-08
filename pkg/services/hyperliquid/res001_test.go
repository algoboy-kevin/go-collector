package hyperliquid

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	hl "github.com/algoboy-kevin/go-exchange-connector/pkg/hyperliquid"
)

const res001User = "0x1081e214bd6f0137234b92432d9b6033b88965b7"

// res001Config is the lean L2 shape of the RES-001 capture, in miniature: two HIP-3 coins
// on `bbo`, both account streams, the 300 s poller.
func res001Config(t *testing.T) *Config {
	t.Helper()
	cfg := &Config{
		DataDir:     t.TempDir(),
		Coins:       []string{"xyz:SMH", "para:SMH"},
		UserAddress: res001User,
		Channels:    []string{"bbo", "orderUpdates", "userFills"},
		Portfolio: PortfolioConfig{
			Enabled:           true,
			PollIntervalSecs:  300,
			PerpDexsSweepSecs: 1200,
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("config: %v", err)
	}
	return cfg
}

// TestAccountChannelFrames pins the subscription frame per channel: a coin channel carries
// `coin` and no `user`, an account channel carries `user` and no `coin`.
//
// Venue shape (Hyperliquid docs, "WebSocket subscriptions" — exchange-docs-hub catalog.json,
// hyperliquid llms-full source): orderUpdates/userFills subscribe
// `{"type":"orderUpdates","user":"<address>"}`.
func TestAccountChannelFrames(t *testing.T) {
	cfg := res001Config(t)
	plans, err := cfg.Plan()
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(plans) != 3 {
		t.Fatalf("plans = %d, want 3 (bbo, orderUpdates, userFills)", len(plans))
	}

	byChannel := map[string]ChannelPlan{}
	for _, p := range plans {
		byChannel[string(p.Channel)] = p
	}

	bbo := byChannel[string(hl.ChannelBBO)]
	if len(bbo.Frames) != 2 {
		t.Fatalf("bbo frames = %d, want 2 (one per coin)", len(bbo.Frames))
	}
	for _, frame := range bbo.Frames {
		if !bytes.Contains(frame, []byte(`"type":"bbo"`)) || !bytes.Contains(frame, []byte(`"coin":"`)) {
			t.Errorf("bbo frame %s is missing type/coin", frame)
		}
		if bytes.Contains(frame, []byte(`"user"`)) {
			t.Errorf("bbo frame %s carries a user; coin channels take none", frame)
		}
	}

	for _, ch := range []hl.Channel{hl.ChannelOrderUpdates, hl.ChannelUserFills} {
		p := byChannel[string(ch)]
		if len(p.Subscriptions) != 1 {
			t.Fatalf("%s subscriptions = %d, want 1", ch, len(p.Subscriptions))
		}
		want := `{"method":"subscribe","subscription":{"type":"` + string(ch) + `","user":"` + res001User + `"}}`
		if got := string(p.Frames[0]); got != want {
			t.Errorf("%s frame = %s, want %s", ch, got, want)
		}
		if bytes.Contains(p.Frames[0], []byte(`"coin"`)) {
			t.Errorf("%s frame %s carries a coin; account channels take none", ch, p.Frames[0])
		}
		if p.Subscriptions[0].User != res001User {
			t.Errorf("%s subscription user = %q, want the configured address", ch, p.Subscriptions[0].User)
		}
	}
}

// TestAccountChannelNeedsAnAddress: without user_address the account channels cannot build
// a frame, so this is a config error rather than a run that records nothing.
func TestAccountChannelNeedsAnAddress(t *testing.T) {
	cfg := &Config{
		DataDir:  t.TempDir(),
		Coins:    []string{"SOL"},
		Channels: []string{"bbo", "orderUpdates"},
	}
	err := cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "user_address") {
		t.Fatalf("Validate = %v, want a user_address error", err)
	}

	// A malformed address is refused too, and the connector's validator is the one that
	// decides: the address ends up inside a subscription frame.
	cfg.UserAddress = "0xnot-an-address"
	err = cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "user_address") {
		t.Fatalf("Validate = %v, want a user_address error for a malformed address", err)
	}
}

// TestPortfolioConfigBounds: the poll cadence is a budget knob, not a free choice. 30 s is
// the floor (clearinghouseState weighs 2 per call on a shared /info budget), and the sweep
// stays in the card's 15-30 minute band.
func TestPortfolioConfigBounds(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  PortfolioConfig
		want string
	}{
		{"interval too fast", PortfolioConfig{Enabled: true, PollIntervalSecs: 5}, "poll_interval_s"},
		{"sweep too fast", PortfolioConfig{Enabled: true, PerpDexsSweepSecs: 30}, "perp_dexs_sweep_s"},
		{"empty dex", PortfolioConfig{Enabled: true, Dexes: []string{" "}}, "dexes[0]"},
		{"duplicate dex", PortfolioConfig{Enabled: true, Dexes: []string{"xyz", "xyz"}}, "duplicate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{
				DataDir:     t.TempDir(),
				Coins:       []string{"SOL"},
				Channels:    []string{"bbo"},
				UserAddress: res001User,
				Portfolio:   tc.cfg,
			}
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate = %v, want an error mentioning %q", err, tc.want)
			}
		})
	}

	// The defaults are the design's numbers, not the library's.
	def := PortfolioConfig{Enabled: true}
	if got := def.PollInterval(); got != 300*time.Second {
		t.Errorf("default poll interval = %s, want 5m", got)
	}
	if got := def.SweepInterval(); got != 20*time.Minute {
		t.Errorf("default dex sweep = %s, want 20m", got)
	}
}

// TestStaticUniverseLogsButNeverSubscribes is the loan guarantee of the lean design: a coin
// that first appears in an account frame after startup is observed and counted, and the
// subscription plan does not change.
func TestStaticUniverseLogsButNeverSubscribes(t *testing.T) {
	cfg := res001Config(t)
	before, err := cfg.Plan()
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	subsBefore := 0
	for _, p := range before {
		subsBefore += len(p.Subscriptions)
	}

	watch := newCoinWatch(cfg.Coins)
	// An orderUpdates frame for a coin that is NOT in the universe.
	frame := []byte(`{"channel":"orderUpdates","data":[{"order":{"coin":"xyz:NEWCOIN","oid":1,"side":"B"}}]}`)
	unknown := watch.Observe(frame)
	if len(unknown) != 1 || unknown[0] != "xyz:NEWCOIN" {
		t.Fatalf("Observe = %v, want [xyz:NEWCOIN]", unknown)
	}
	// Observed once, logged once: a busy stream of that coin must not flood the log.
	if again := watch.Observe(frame); len(again) != 0 {
		t.Errorf("second Observe = %v, want no new unknown coins", again)
	}
	// A configured coin is never "unknown", however often it appears.
	if got := watch.Observe([]byte(`{"channel":"userFills","data":[{"coin":"xyz:SMH","tid":1}]}`)); len(got) != 0 {
		t.Errorf("configured coin reported unknown: %v", got)
	}

	after, err := cfg.Plan()
	if err != nil {
		t.Fatalf("Plan after observation: %v", err)
	}
	subsAfter := 0
	for _, p := range after {
		subsAfter += len(p.Subscriptions)
	}
	if subsAfter != subsBefore {
		t.Errorf("subscriptions changed from %d to %d: a new coin must not be subscribed", subsBefore, subsAfter)
	}
	for _, p := range after {
		for _, sub := range p.Subscriptions {
			if sub.Coin == "xyz:NEWCOIN" {
				t.Fatal("the new coin was subscribed: the universe is static")
			}
		}
	}
	if unknown := watch.Unknown(); unknown["xyz:NEWCOIN"] != 2 {
		t.Errorf("Unknown() = %v, want xyz:NEWCOIN counted twice", unknown)
	}
}

// TestPollerTracksUnknownCoinsSeparately: the manifest names the coins the config did not
// list, because the study's universe is reconstructed from the manifest months later.
func TestPollerTracksUnknownCoinsSeparately(t *testing.T) {
	stub := &pollInfoStub{
		bodies: map[string][]byte{
			PortfolioPerpDexs:      []byte(`[null]`),
			PortfolioClearinghouse: []byte(`{"assetPositions":[]}`),
			PortfolioOpenOrders:    []byte(`[]`),
		},
	}
	p, _ := newTestPoller(t, stub, PortfolioConfig{Enabled: true})
	p.noteUnknownCoin("xyz:NEWCOIN")
	p.noteUnknownCoin("xyz:NEWCOIN")
	m := p.manifest(PortfolioConfig{Enabled: true, PollIntervalSecs: 300})
	if len(m.UnknownCoins) != 1 || m.UnknownCoins[0] != "xyz:NEWCOIN" {
		t.Errorf("manifest.unknown_coins = %v, want [xyz:NEWCOIN]", m.UnknownCoins)
	}
	if m.PollIntervalSecs != 300 || m.DexSweepSecs != 1200 || m.User != testUser {
		t.Errorf("manifest = %+v, want the effective cadence and the account", m)
	}
	_ = p.sink.Stop()
}

// TestStartupUniverseValidation: every configured coin is checked against its own dex's
// meta before a frame is recorded. A typo is one error line here, not a reconnect storm
// (the venue closes the connection rather than refusing a subscription).
func TestStartupUniverseValidation(t *testing.T) {
	// A HIP-3 dex's meta carries the FULLY QUALIFIED name ("xyz:SMH"), not the bare symbol:
	// that is what the venue returns and what the subscription must match.
	dexMeta := []byte(`{"universe":[{"name":"xyz:SMH","szDecimals":2}]}`)
	stub := &stubInfo{
		meta:    []byte(`{"universe":[{"name":"BTC","szDecimals":5}]}`),
		dexMeta: map[string][]byte{"xyz": dexMeta},
	}

	// Known coins pass.
	if _, err := FetchStartupMeta(context.Background(), stub, t.TempDir(),
		[]string{"BTC", "xyz:SMH"}, DefaultMetaOptions()); err != nil {
		t.Fatalf("known coins rejected: %v", err)
	}

	// A coin the dex does not list is refused, and the message names it and its dex.
	_, err := FetchStartupMeta(context.Background(), stub, t.TempDir(),
		[]string{"BTC", "xyz:NOPE"}, DefaultMetaOptions())
	if err == nil {
		t.Fatal("an unlisted coin was accepted")
	}
	if !strings.Contains(err.Error(), "xyz:NOPE") || !strings.Contains(err.Error(), "xyz") {
		t.Errorf("error = %v, want it to name xyz:NOPE and its dex", err)
	}
}

// TestShippedRES001Config pins the shipped lean-L2 config: the channel set, the static
// universe's shape and the poller's numbers. A capture whose config drifted from the
// contract is a 120-hour mistake, so the file is a test fixture.
func TestShippedRES001Config(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "collector_hl_res001.yaml"))
	if err != nil {
		t.Fatalf("read shipped config: %v", err)
	}
	path := filepath.Join(t.TempDir(), "collector_hl_res001.yaml")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("stage config: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("shipped config does not load: %v", err)
	}

	if got := cfg.UserAddress; got != res001User {
		t.Errorf("user_address = %q, want the study account %s", got, res001User)
	}
	wantChannels := []string{"bbo", "orderUpdates", "userFills"}
	if !slices.Equal(cfg.Channels, wantChannels) {
		t.Errorf("channels = %v, want %v", cfg.Channels, wantChannels)
	}
	if len(cfg.Coins) < 40 || len(cfg.Coins) > 90 {
		t.Errorf("coins = %d, want the ~58-coin portfolio universe (derived set is 70)", len(cfg.Coins))
	}
	// Every coin is a HIP-3 market on one of the three dexes the book quotes, carrying its
	// prefix: a bare name here would be a different (or non-existent) market.
	for _, coin := range cfg.Coins {
		dex := CoinDex(coin)
		if !slices.Contains([]string{"xyz", "para", "io"}, dex) {
			t.Errorf("coin %q is on dex %q, want xyz/para/io", coin, dex)
		}
	}
	if len(cfg.Portfolio.Dexes) != 0 {
		t.Errorf("portfolio.dexes = %v, want empty (learned from perpDexs)", cfg.Portfolio.Dexes)
	}
	if got, want := cfg.Portfolio.PollInterval(), 300*time.Second; got != want {
		t.Errorf("poll interval = %s, want %s", got, want)
	}
	if got, want := cfg.Portfolio.SweepInterval(), 20*time.Minute; got != want {
		t.Errorf("dex sweep = %s, want %s", got, want)
	}
	if !cfg.Portfolio.Enabled {
		t.Error("the portfolio poller must be enabled")
	}
	if !cfg.Connector.RecordPerpDexs {
		t.Error("record_perp_dexs must be true: every coin is a HIP-3 market")
	}
	if cfg.MinFree() <= 0 {
		t.Error("disk floor must be set for a 120h capture")
	}
	if cfg.OnUniverseChangeOrDefault() != UniverseChangeFail {
		t.Error("on_universe_change must fail: two universes in one root backtest at wrong prices")
	}

	plans, err := cfg.Plan()
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	subs := map[string]int{}
	for _, p := range plans {
		subs[string(p.Channel)] = len(p.Subscriptions)
	}
	if subs["bbo"] != len(cfg.Coins) {
		t.Errorf("bbo subscriptions = %d, want one per coin (%d)", subs["bbo"], len(cfg.Coins))
	}
	if subs["orderUpdates"] != 1 || subs["userFills"] != 1 {
		t.Errorf("account subscriptions = %d/%d, want 1 each", subs["orderUpdates"], subs["userFills"])
	}
	if _, ok := subs["l2Book"]; ok {
		t.Error("l2Book must not be recorded in the lean design")
	}
	if _, ok := subs["trades"]; ok {
		t.Error("trades must not be recorded in the lean design")
	}
}

// TestFlapGuardIgnoresAccountChannels: the reconnect guard stops a channel that reconnects
// repeatedly without ever receiving a frame, which is the right diagnosis for a coin channel
// whose subscription was refused. For an account channel, silence is correct behaviour — the
// venue pushes a fill only when the account trades — so a 120h capture must not be stopped by
// it. The userFills backfill covers a missed window instead.
func TestFlapGuardIgnoresAccountChannels(t *testing.T) {
	root := t.TempDir()
	r := &Recorder{opts: RecorderConfig{FlapThreshold: 3}}
	mk := func(ch hl.Channel) *channelConn {
		sink, err := NewSink(SinkConfig{Channel: string(ch), Root: root, Compression: 1, QueueSize: 8,
			FlushEvery: 10 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewSink: %v", err)
		}
		cc := &channelConn{ch: ch, sink: sink, plan: ChannelPlan{Channel: ch}}
		cc.connectsSinceProgress.Store(3) // at the threshold, never a frame
		return cc
	}

	r.conns = []*channelConn{mk(hl.ChannelUserFills)}
	if err := r.checkFlap(); err != nil {
		t.Errorf("an idle account channel tripped the flap guard: %v", err)
	}
	for _, cc := range r.conns {
		_ = cc.sink.Stop()
	}

	r.conns = []*channelConn{mk(hl.ChannelBBO)}
	if err := r.checkFlap(); err == nil {
		t.Error("a market channel that never received a frame should trip the flap guard")
	}
	for _, cc := range r.conns {
		_ = cc.sink.Stop()
	}
}
