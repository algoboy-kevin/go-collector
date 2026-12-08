package hyperliquid

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const testUser = "0x1081e214bd6f0137234b92432d9b6033b88965b7"

// pollInfoStub stands in for the connector's /info client on the poller's path.
//
// It serves per-request-type bodies, records every payload (so a test can assert the
// startTime a backfill used), and can fail one request type to prove a failure costs one
// call and not the round.
type pollInfoStub struct {
	mu     sync.Mutex
	calls  []map[string]any
	bodies map[string][]byte
	// pages are consumed one per userFillsByTime call; the last page repeats.
	pages  [][]byte
	pageIx int
	errs   map[string]error
	fills  []byte
}

func (s *pollInfoStub) MetaRaw(context.Context) ([]byte, error) {
	return []byte(`{"universe":[]}`), nil
}

func (s *pollInfoStub) PerpDexsRaw(context.Context) ([]byte, error) { return []byte(`[]`), nil }

func (s *pollInfoStub) Post(_ context.Context, payload any) ([]byte, error) {
	m, ok := payload.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("stub: unexpected payload %T", payload)
	}
	typ, _ := m["type"].(string)
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make(map[string]any, len(m))
	for k, v := range m {
		cp[k] = v
	}
	s.calls = append(s.calls, cp)
	if err := s.errs[typ]; err != nil {
		return nil, err
	}
	if typ == PortfolioFillsByTime {
		if len(s.pages) == 0 {
			return []byte(`[]`), nil
		}
		if s.pageIx >= len(s.pages) {
			return s.pages[len(s.pages)-1], nil
		}
		body := s.pages[s.pageIx]
		s.pageIx++
		return body, nil
	}
	if body, ok := s.bodies[typ]; ok {
		return body, nil
	}
	return []byte(`{}`), nil
}

func (s *pollInfoStub) payloads(typ string) []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []map[string]any
	for _, c := range s.calls {
		if c["type"] == typ {
			out = append(out, c)
		}
	}
	return out
}

func newTestPoller(t *testing.T, stub *pollInfoStub, cfg PortfolioConfig) (*portfolioPoller, string) {
	t.Helper()
	root := t.TempDir()
	sink, err := NewSink(SinkConfig{Channel: PortfolioChannel, Root: root, Compression: 1, QueueSize: 64, FlushEvery: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewSink: %v", err)
	}
	return newPortfolioPoller(stub, sink, cfg, testUser, time.Now, nil, nil), root
}

// TestPortfolioLineEnvelope pins the line shape: the venue frame shape plus the request
// that produced it, with the body embedded verbatim.
func TestPortfolioLineEnvelope(t *testing.T) {
	body := []byte(` {"assetPositions":[],"marginSummary":{"accountValue":"1.0"}} `)
	line, err := portfolioLine(portfolioHead{
		Channel: PortfolioChannel, Request: PortfolioClearinghouse, User: testUser, Dex: "xyz",
	}, body)
	if err != nil {
		t.Fatalf("portfolioLine: %v", err)
	}
	if bytes.ContainsAny(line, "\r\n") {
		t.Fatalf("line contains a newline: %q", line)
	}
	var got struct {
		Channel string          `json:"channel"`
		Request string          `json:"request"`
		User    string          `json:"user"`
		Dex     string          `json:"dex"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(line, &got); err != nil {
		t.Fatalf("line is not valid JSON: %v (%s)", err, line)
	}
	if got.Channel != PortfolioChannel || got.Request != PortfolioClearinghouse || got.User != testUser || got.Dex != "xyz" {
		t.Errorf("envelope = %+v, want channel/request/user/dex from the head", got)
	}
	if !bytes.Equal(bytes.TrimSpace(body), got.Data) {
		t.Errorf("data = %s, want the body verbatim %s", got.Data, bytes.TrimSpace(body))
	}

	// A body that is not one line of JSON is refused, not written.
	for _, bad := range [][]byte{nil, []byte("  "), []byte("{\n}"), []byte("not json")} {
		if _, err := portfolioLine(portfolioHead{Channel: PortfolioChannel}, bad); err == nil {
			t.Errorf("portfolioLine(%q) should have failed", bad)
		}
	}
}

func TestParsePerpDexNamesSkipsTheDefaultEntry(t *testing.T) {
	// The venue's response is [null, {"name":"xyz"}, ...]: the first element is the default
	// dex, which has no name on the wire.
	body := []byte(`[null,{"name":"xyz","fullName":"XYZ"},{"name":"para"},{"name":""}]`)
	got := parsePerpDexNames(body)
	if len(got) != 2 || got[0] != "xyz" || got[1] != "para" {
		t.Fatalf("parsePerpDexNames = %v, want [xyz para]", got)
	}
}

// waitFor polls a condition until it holds or two seconds pass. The poller runs on its own
// goroutine, so a test asserts on a condition rather than on a sleep.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition did not hold within 2s")
}

// TestPollerStartupRoundSweepsThenPolls: the startup round reads perpDexs, then samples the
// default dex and every dex the sweep revealed, then backfills fills.
func TestPollerStartupRoundSweepsThenPolls(t *testing.T) {
	stub := &pollInfoStub{
		bodies: map[string][]byte{
			PortfolioPerpDexs:      []byte(`[null,{"name":"xyz"},{"name":"para"}]`),
			PortfolioClearinghouse: []byte(`{"assetPositions":[],"marginSummary":{"accountValue":"0.0"}}`),
			PortfolioOpenOrders:    []byte(`[]`),
		},
	}
	p, root := newTestPoller(t, stub, PortfolioConfig{Enabled: true})
	p.round(context.Background(), PortfolioStartup)

	if got := len(stub.payloads(PortfolioPerpDexs)); got != 1 {
		t.Errorf("perpDexs calls = %d, want 1", got)
	}
	// Default dex + xyz + para: an unprobed dex is polled once so a pre-existing position
	// cannot be missed.
	got := stub.payloads(PortfolioClearinghouse)
	if len(got) != 3 {
		t.Fatalf("clearinghouseState calls = %d, want 3 (default, xyz, para)", len(got))
	}
	var dexes []string
	for _, c := range got {
		dexes = append(dexes, fmt.Sprint(c["dex"]))
	}
	if strings.Join(dexes, ",") != ",xyz,para" {
		t.Errorf("dexes = %v, want the default dex then xyz then para", dexes)
	}
	if n := len(stub.payloads(PortfolioFillsByTime)); n != 1 {
		t.Errorf("userFillsByTime calls = %d, want 1", n)
	}

	// An empty account on xyz/para is not polled again, so a 300 s round does not pay for
	// 20 HIP-3 dexes the book has nothing on.
	stub.pages = nil
	p.round(context.Background(), PortfolioPeriodic)
	if got := len(stub.payloads(PortfolioClearinghouse)); got != 4 {
		t.Errorf("clearinghouseState calls after round 2 = %d, want 4 (one more, default dex only)", got)
	}
	if p.polls.Load() != 4 {
		t.Errorf("polls = %d, want 4", p.polls.Load())
	}
	if p.manifest(PortfolioConfig{Enabled: true}).Rounds[PortfolioPeriodic] != 1 {
		t.Error("manifest rounds do not count the periodic round")
	}
	_ = p.sink.Stop()
	if _, err := os.Stat(filepath.Join(root, PortfolioChannel)); err != nil {
		t.Errorf("portfolio channel dir: %v", err)
	}
}

// TestPollerSchedulingDrivesARoundPerTick proves the cadence is the injected ticker's, not
// a sleep inside the loop.
func TestPollerSchedulingDrivesARoundPerTick(t *testing.T) {
	stub := &pollInfoStub{
		bodies: map[string][]byte{
			PortfolioPerpDexs:      []byte(`[null]`),
			PortfolioClearinghouse: []byte(`{"assetSpans":[],"assetPositions":[]}`),
			PortfolioOpenOrders:    []byte(`[]`),
		},
	}
	root := t.TempDir()
	sink, err := NewSink(SinkConfig{Channel: PortfolioChannel, Root: root, Compression: 1, QueueSize: 256, FlushEvery: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewSink: %v", err)
	}
	tick := make(chan time.Time)
	p := newPortfolioPoller(stub, sink, PortfolioConfig{Enabled: true}, testUser, time.Now, tick, make(chan time.Time))
	ctx, cancel := context.WithCancel(context.Background())
	p.Start(ctx)

	// The startup round must not block Start: the WS connections come first.
	waitFor(t, func() bool { return p.polls.Load() >= 1 })
	for i := 0; i < 3; i++ {
		tick <- time.Now()
		want := int64(i + 2)
		waitFor(t, func() bool { return p.polls.Load() == want })
	}
	cancel()
	p.Stop()
	if err := sink.Stop(); err != nil {
		t.Fatalf("sink.Stop: %v", err)
	}
}

// TestPollerBackfillResumesFromTheNewestFill: a reconnect must not re-read the whole
// history, and must not leave a gap — it starts one millisecond after the newest fill seen.
func TestPollerBackfillResumesFromTheNewestFill(t *testing.T) {
	nowMS := int64(1_800_000_000_000)
	clock := func() time.Time { return time.UnixMilli(nowMS) }

	page1 := []byte(fmt.Sprintf(`[{"coin":"xyz:SMH","time":%d,"tid":1},{"coin":"xyz:SMH","time":%d,"tid":2}]`,
		nowMS-3000, nowMS-2000))
	one := []byte(fmt.Sprintf(`[{"coin":"xyz:SMH","time":%d,"tid":3}]`, nowMS-1000))
	stub := &pollInfoStub{
		bodies: map[string][]byte{
			PortfolioPerpDexs:      []byte(`[null]`),
			PortfolioClearinghouse: []byte(`{"assetPositions":[]}`),
			PortfolioOpenOrders:    []byte(`[]`),
		},
		pages: [][]byte{one},
	}
	root := t.TempDir()
	sink, err := NewSink(SinkConfig{Channel: PortfolioChannel, Root: root, Compression: 1, QueueSize: 64, FlushEvery: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewSink: %v", err)
	}
	p := newPortfolioPoller(stub, sink, PortfolioConfig{Enabled: true, FillsStartLookbackSecs: 3600}, testUser, clock, nil, nil)

	p.backfillFills(context.Background(), PortfolioStartup)
	calls := stub.payloads(PortfolioFillsByTime)
	if len(calls) != 1 {
		t.Fatalf("startup backfill calls = %d, want 1", len(calls))
	}
	if got, want := fmt.Sprint(calls[0]["startTime"]), fmt.Sprint(nowMS-int64(time.Hour/time.Millisecond)); got != want {
		t.Errorf("startup startTime = %s, want now-1h %s", got, want)
	}

	stub.pages = [][]byte{page1}
	p.backfillFills(context.Background(), PortfolioReconnect)
	calls = stub.payloads(PortfolioFillsByTime)
	if len(calls) != 2 {
		t.Fatalf("calls after reconnect = %d, want 2", len(calls))
	}
	if got, want := fmt.Sprint(calls[1]["startTime"]), fmt.Sprint(nowMS-1000+1); got != want {
		t.Errorf("reconnect startTime = %s, want the newest fill + 1ms %s", got, want)
	}
	if p.fills.Load() != 3 {
		t.Errorf("fills backfilled = %d, want 3", p.fills.Load())
	}
	_ = sink.Stop()
}

// TestPollerPagesUntilAShortPage: a full page (2000) is continued; a short page ends the
// backfill, and a backfill that reaches the venue's 10000-fill window is recorded as a cap
// hit — the older fills are gone, not merely unfetched.
func TestPollerPagesUntilAShortPage(t *testing.T) {
	base := int64(1_800_000_000_000)
	fullPage := func(page int) []byte {
		var sb strings.Builder
		sb.WriteByte('[')
		for i := 0; i < FillsPageLimit; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			ts := base + int64(page*FillsPageLimit+i)
			fmt.Fprintf(&sb, `{"coin":"xyz:SMH","time":%d,"tid":%d}`, ts, ts)
		}
		sb.WriteByte(']')
		return []byte(sb.String())
	}

	// Five full pages, each one millisecond-ordered after the last, then an empty page: the
	// venue's 10000 most recent fills, and nothing older to fetch.
	stub := &pollInfoStub{
		bodies: map[string][]byte{
			PortfolioPerpDexs:      []byte(`[null]`),
			PortfolioClearinghouse: []byte(`{"assetPositions":[]}`),
			PortfolioOpenOrders:    []byte(`[]`),
		},
		pages: [][]byte{fullPage(0), fullPage(1), fullPage(2), fullPage(3), fullPage(4), []byte(`[]`)},
	}
	p, _ := newTestPoller(t, stub, PortfolioConfig{Enabled: true})
	p.delay = 0
	p.backfillFills(context.Background(), PortfolioStartup)

	if n := len(stub.payloads(PortfolioFillsByTime)); n != 6 {
		t.Fatalf("fills calls = %d, want 6 (5 full pages then an empty one)", n)
	}
	if p.capHits.Load() != 1 {
		t.Errorf("cap hits = %d, want 1: 10000 fills is the venue's whole history window", p.capHits.Load())
	}
	m := p.manifest(PortfolioConfig{Enabled: true})
	if m.FillsCapHit != 1 || m.FillsBackfilled != 5*FillsPageLimit {
		t.Errorf("manifest = %+v, want one cap hit and %d fills", m, 5*FillsPageLimit)
	}
	_ = p.sink.Stop()
}

// TestPollerFailureCostsOneCallNotTheRound: /info is a bonus on top of the capture, so a
// failed sample is logged and counted and the rest of the round still happens.
func TestPollerFailureCostsOneCallNotTheRound(t *testing.T) {
	stub := &pollInfoStub{
		bodies: map[string][]byte{
			PortfolioPerpDexs:   []byte(`[null]`),
			PortfolioOpenOrders: []byte(`[]`),
		},
		errs: map[string]error{PortfolioClearinghouse: fmt.Errorf("502 bad gateway")},
	}
	p, _ := newTestPoller(t, stub, PortfolioConfig{Enabled: true})
	p.delay = 0
	p.round(context.Background(), PortfolioStartup)
	if p.failures.Load() == 0 {
		t.Error("a failed sample was not counted")
	}
	if n := len(stub.payloads(PortfolioOpenOrders)); n != 1 {
		t.Errorf("frontendOpenOrders calls = %d, want 1: the failed clearinghouseState must not skip it", n)
	}
	if n := len(stub.payloads(PortfolioFillsByTime)); n != 1 {
		t.Errorf("userFillsByTime calls = %d, want 1", n)
	}
	m := p.manifest(PortfolioConfig{Enabled: true})
	if m.LastError == "" {
		t.Error("manifest.last_error is empty after a failed sample")
	}
	_ = p.sink.Stop()
}

// TestRecorderWiresThePortfolioChannel: the poller is not a Recorder field that only exists
// in tests. A recorder built from a config with the poller on has the sink, the channel
// report and the manifest entry — and the REST channel gets its own `stopped` mark, because
// a stream with no terminal mark reads as cut off.
func TestRecorderWiresThePortfolioChannel(t *testing.T) {
	root := t.TempDir()
	cfg := &Config{
		DataDir:     root,
		Coins:       []string{"xyz:SMH"},
		UserAddress: testUser,
		Channels:    []string{"bbo", "orderUpdates", "userFills"},
		Portfolio:   PortfolioConfig{Enabled: true},
	}
	stub := &pollInfoStub{bodies: map[string][]byte{}}
	rec, err := NewRecorder(RecorderConfig{Config: cfg, Info: stub})
	if err != nil {
		t.Fatalf("NewRecorder: %v", err)
	}
	if rec.portfolioSink == nil || rec.portfolio == nil {
		t.Fatal("portfolio sink/poller not built for an enabled config")
	}
	if _, err := os.Stat(filepath.Join(root, PortfolioChannel)); err != nil {
		t.Errorf("portfolio dir: %v", err)
	}

	// The terminal mark reaches the REST channel too.
	rec.writeSentinel(Sentinel{Event: EventStopped})
	rec.writeFinalManifest()

	raw, err := os.ReadFile(filepath.Join(root, ManifestFile))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("manifest json: %v", err)
	}
	if m.Portfolio == nil || !m.Portfolio.Enabled {
		t.Fatalf("manifest.portfolio = %+v, want it enabled", m.Portfolio)
	}
	if m.UserAddress != testUser {
		t.Errorf("manifest.user_address = %q, want %s", m.UserAddress, testUser)
	}
	if m.Portfolio.PollIntervalSecs != 300 || m.Portfolio.DexSweepSecs != 1200 {
		t.Errorf("manifest.portfolio cadence = %+v, want 300s / 1200s", m.Portfolio)
	}
	var sawPortfolio bool
	for _, rep := range m.ChannelReports {
		if rep.Channel == PortfolioChannel {
			sawPortfolio = true
			if rep.Sentinels < 1 {
				t.Error("the portfolio channel has no sentinel: its stream would read as cut off")
			}
		}
	}
	if !sawPortfolio {
		t.Errorf("channel_reports = %+v, want a %s entry", m.ChannelReports, PortfolioChannel)
	}
	if err := rec.closeSinks(); err != nil {
		t.Fatalf("closeSinks: %v", err)
	}
}
