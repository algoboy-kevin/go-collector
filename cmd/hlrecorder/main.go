// Command hlrecorder is a launch-and-forget raw recorder for Hyperliquid perpetuals.
//
// It subscribes to the public market-data channels — one WebSocket connection per
// channel, every configured coin on each — and archives every frame it receives to
//
//	<data_dir>/<channel>/<UTC hour>.jsonl.gz
//
// as `<rx_ns>\t<verbatim frame>\n`. Nothing is parsed: a capture is irreplaceable, so
// the recorder's only job is to not lose bytes. The wire and file contract is
// RECORDER_SPEC.md; the design rationale is PERP_COLLECTOR_SPEC.md.
//
// Usage:
//
//	hlrecorder -config collector_hl.yaml
//	hlrecorder -config collector_hl.yaml -dry-run          # validate + print, no network
//	hlrecorder -config collector_hl.yaml -duration 1h      # a one-hour capture
//	hlrecorder -config collector_hl.yaml -start-at 2026-10-11T00:00:00Z -duration 168h
//	hlrecorder -config collector_hl.yaml -coins BTC,ETH    # replaces the config's coins
//
// Exit codes: 0 for a run ended by a signal or -duration, 1 for a run that failed or
// stopped early (low disk, write error, startup failure), 2 for bad usage or config.
//
// A capture that stopped early says so in its own manifest.json, so a capture can be
// checked without consulting the logs that produced it.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	hl "github.com/algoboy-kevin/go-exchange-connector/pkg/hyperliquid"

	"github.com/algoboy-kevin/go-collector/pkg/services/hyperliquid"
)

func main() {
	os.Exit(run())
}

// startLead is how early the recorder dials before the requested start instant. Zero: dial
// exactly AT the boundary.
//
// A pre-roll looks attractive (the dial, subscribe and ack take ~1.3s, so waking exactly on
// the instant loses the first second of the window) but it buys that second with the artefact
// -start-at exists to remove: a few frames land in the PREVIOUS hour's bucket, i.e. a stray
// partial file belonging to the previous day. One second at the start of a multi-day capture
// is worth far less than a clean set of whole-day buckets, so the dial is at the boundary and
// the first frame lands ~1.3s later.
//
// Raise this only if the first second of a window matters more than day-aligned buckets.
const startLead = 0 * time.Second

// parseStartAt accepts the -start-at value: empty for "start now", or an RFC3339 instant that
// must be UTC.
//
// The UTC requirement is deliberate. This flag exists to begin a capture on a UTC day boundary,
// and an offset like +07:00 would silently mean a different instant to the operator who typed
// it and to the file names it produces. Rejecting it turns that into one line of usage error.
func parseStartAt(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, fmt.Errorf(
			"start-at: %q is not an RFC3339 instant (want e.g. 2026-10-11T00:00:00Z): %w", s, err)
	}
	if _, offset := t.Zone(); offset != 0 {
		return time.Time{}, fmt.Errorf(
			"start-at: %q is not UTC (want e.g. 2026-10-11T00:00:00Z)", s)
	}
	return t.UTC(), nil
}

// startWait is how long to wait before dialling, given the requested instant and the current
// time. Non-positive means dial at once, which is also what happens if the instant has already
// passed (a late deploy should record, not refuse).
func startWait(startAt, now time.Time) time.Duration {
	return startAt.Add(-startLead).Sub(now)
}

func run() int {
	configPath := flag.String("config", "collector_hl.yaml", "path to the config file")
	dataDir := flag.String("data-dir", "", "override data_dir from the config")
	duration := flag.Duration("duration", 0, "stop after this long (0 runs until signalled)")
	startAt := flag.String("start-at", "",
		"UTC RFC3339 instant to begin recording at, e.g. 2026-10-11T00:00:00Z (\"\" starts now)")
	dryRun := flag.Bool("dry-run", false, "validate the config and print the plan, without connecting")
	logLevel := flag.String("log", "info", "log level: debug, info, warn, error")
	coinsFlag := flag.String("coins", "", "comma-separated venue symbols replacing coins from the config, e.g. BTC,ETH,xyz:JP225")
	flag.Parse()

	if err := setupLogging(*logLevel); err != nil {
		fmt.Fprintf(os.Stderr, "hlrecorder: %v\n", err)
		return 2
	}

	cfg, err := hyperliquid.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "hlrecorder: %v\n", err)
		return 2
	}
	if *dataDir != "" {
		cfg.DataDir = *dataDir
	}
	if err := applyCoins(cfg, *coinsFlag); err != nil {
		fmt.Fprintf(os.Stderr, "hlrecorder: %v\n", err)
		return 2
	}

	if *dryRun {
		return printPlan(cfg, *configPath)
	}

	// A signal and a -duration both end the run the same way; only the reason recorded
	// in the manifest differs, and the recorder distinguishes them from ctx.Err().
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Wait for the requested start BEFORE anything is constructed. The recorder stamps its run
	// id and its start time, and fetches the venue metadata, inside NewRecorder — so building it
	// first would date a midnight capture to the deploy and freeze hours-stale meta.json into
	// the run that midnight actually opened.
	if target, err := parseStartAt(*startAt); err != nil {
		fmt.Fprintf(os.Stderr, "hlrecorder: %v\n", err)
		return 2
	} else if wait := startWait(target, time.Now()); wait > 0 {
		slog.Info("hlrecorder waiting for the requested start",
			"start_at", target.Format(time.RFC3339),
			"connect_at", time.Now().Add(wait).UTC().Format(time.RFC3339),
			"lead", startLead,
			"in", wait.Round(time.Second))
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			// A signal while waiting is a clean short-circuit, not a failure: nothing was
			// connected, recorded or written, so there is nothing to report.
			slog.Info("hlrecorder stopped while waiting for the start", "reason", ctx.Err())
			return 0
		}
	} else if !target.IsZero() {
		slog.Warn("hlrecorder start-at is in the past or within the lead; starting now",
			"start_at", target.Format(time.RFC3339), "lead", startLead)
	}

	// The span is measured from the RECORDING start, not from process launch: a run that waited
	// eight hours for a UTC midnight must still record its full -duration.
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	rec, err := hyperliquid.NewRecorder(hyperliquid.RecorderConfig{
		Config: cfg,
		Info:   hl.NewInfoClient(cfg.Connector.InfoURL),
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "hlrecorder: %v\n", err)
		return 2
	}

	slog.Info("hlrecorder starting",
		"config", *configPath,
		"data_dir", cfg.DataDir,
		"coins", strings.Join(cfg.Coins, ","),
		"channels", strings.Join(cfg.Channels, ","),
		"start_at", startAtLabel(*startAt),
		"duration", durationLabel(*duration),
		"min_free_bytes", cfg.MinFree(),
	)

	start := time.Now()
	runErr := rec.Run(ctx)
	elapsed := time.Since(start)

	printSummary(rec, elapsed)

	if runErr != nil {
		slog.Error("hlrecorder stopped early", "reason", rec.StopReason(), "err", runErr)
		return 1
	}
	slog.Info("hlrecorder stopped cleanly", "reason", rec.StopReason(), "elapsed", elapsed.Round(time.Second))
	return 0
}

func setupLogging(level string) error {
	var lvl slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		lvl = slog.LevelDebug
	case "", "info":
		lvl = slog.LevelInfo
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		return fmt.Errorf("unknown log level %q", level)
	}
	// Logs go to stderr so the summary on stdout stays readable and greppable.
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl})))
	return nil
}

func durationLabel(d time.Duration) string {
	if d <= 0 {
		return "until signalled"
	}
	return d.String()
}

// startAtLabel renders the start-at flag for the startup log, where an empty value means
// "now" rather than an empty field.
func startAtLabel(s string) string {
	if strings.TrimSpace(s) == "" {
		return "now"
	}
	return s
}

// dexName renders a dex for the plan's universe lines: the default dex has no name on
// the wire (it is the empty string), so it is spelled out here.
func dexName(dex string) string {
	if dex == "" {
		return "(default)"
	}
	return dex
}

// printPlan validates and describes what a run would do, touching nothing.
//
// It builds the real subscriptions through the same code the recorder uses, so a
// config that prints cleanly is a config that can connect.
func printPlan(cfg *hyperliquid.Config, path string) int {
	plans, err := cfg.Plan()
	if err != nil {
		fmt.Fprintf(os.Stderr, "hlrecorder: %v\n", err)
		return 2
	}
	compression, err := cfg.CompressionLevel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "hlrecorder: %v\n", err)
		return 2
	}

	fmt.Printf("config      %s\n", path)
	fmt.Printf("data_dir    %s\n", cfg.DataDir)
	fmt.Printf("coins       %s\n", strings.Join(cfg.Coins, ","))
	fmt.Printf("channels    %d (one connection each)\n", len(plans))
	fmt.Printf("compression gzip level %d\n", compression)
	fmt.Printf("flush       %s\n", cfg.FlushEvery())
	fmt.Printf("queue       %d frames per channel\n", cfg.QueueSize())
	if floor := cfg.MinFree(); floor > 0 {
		fmt.Printf("disk floor  %d bytes\n", floor)
	} else {
		fmt.Printf("disk floor  disabled\n")
	}
	fmt.Printf("ws          %s\n", cfg.Connector.WSURL)
	fmt.Printf("info        %s\n", cfg.Connector.InfoURL)
	if cfg.UserAddress != "" {
		fmt.Printf("user        %s\n", cfg.UserAddress)
	} else {
		fmt.Printf("user        (none: no account channels)\n")
	}
	if cfg.Portfolio.Enabled {
		fmt.Printf("portfolio   clearinghouseState + frontendOpenOrders every %s across the default dex and the active HIP-3 dexes\n",
			cfg.Portfolio.PollInterval())
		fmt.Printf("            perpDexs sweep every %s; fills backfill %s back at startup and from the newest fill after a reconnect\n",
			cfg.Portfolio.SweepInterval(), cfg.Portfolio.FillsLookback())
		fmt.Printf("fills       userFillsByTime, %d fills/response, venue history cap %d\n",
			hyperliquid.FillsPageLimit, hyperliquid.FillsHistoryCap)
	} else {
		fmt.Printf("portfolio   disabled\n")
	}
	// Static universe: the coin set is fixed here and validated against each dex's meta
	// at startup. -dry-run does not fetch meta (it makes no network call at all), so what
	// it can say is which dex each coin belongs to and which meta files the run will need.
	for _, group := range hyperliquid.GroupCoinsByDex(cfg.Coins) {
		fmt.Printf("universe    %-8s %2d coin(s): %s\n", dexName(group.Dex), len(group.Coins), strings.Join(group.Coins, ","))
	}
	fmt.Printf("            static: no dynamic subscribe; a coin first seen later in an account frame is logged, never subscribed\n")
	fmt.Println()
	for _, plan := range plans {
		fmt.Printf("  %-15s %d subscription(s)\n", plan.Channel, len(plan.Subscriptions))
		for _, frame := range plan.Frames {
			fmt.Printf("      %s\n", frame)
		}
	}
	fmt.Println("\nplan is valid; nothing was written and no connection was made")
	return 0
}

// printSummary writes the per-channel accounting to stdout, so an operator sees the
// numbers without opening manifest.json.
func printSummary(rec *hyperliquid.Recorder, elapsed time.Duration) {
	m := rec.Manifest()

	fmt.Printf("\n%s\n", strings.Repeat("-", 78))
	fmt.Printf("%-15s %10s %10s %7s %9s %10s\n",
		"CHANNEL", "FRAMES", "SENTINELS", "ACKS", "DROPS", "BYTES")
	fmt.Printf("%s\n", strings.Repeat("-", 78))

	var missingAcks bool
	for _, r := range m.ChannelReports {
		fmt.Printf("%-15s %10d %10d %7d %9d %10d\n",
			r.Channel, r.Frames, r.Sentinels, r.Acks, r.Drops, r.Bytes)
		if r.Acks < int64(r.Subscriptions) {
			missingAcks = true
		}
	}
	fmt.Printf("%s\n", strings.Repeat("-", 78))
	fmt.Printf("elapsed %s, stop reason %q\n", elapsed.Round(time.Second), m.StopReason)

	if missingAcks {
		fmt.Println("WARNING: some subscriptions were never acknowledged; see the logs and channel_reports[].acks")
	}
	for _, r := range m.ChannelReports {
		if r.Drops > 0 || r.DroppedSentinels > 0 || r.WriteErrors > 0 || r.Error != "" {
			fmt.Printf("WARNING: %s is not clean: drops=%d dropped_sentinels=%d write_errors=%d err=%q\n",
				r.Channel, r.Drops, r.DroppedSentinels, r.WriteErrors, r.Error)
		}
	}
	if m.Error != "" {
		fmt.Printf("run error: %s\n", m.Error)
	}
	fmt.Printf("manifest: %s/%s\n", rec.Config().DataDir, hyperliquid.ManifestFile)

	if errors.Is(rec.Err(), context.DeadlineExceeded) {
		fmt.Println("note: ended because -duration elapsed")
	}
}
