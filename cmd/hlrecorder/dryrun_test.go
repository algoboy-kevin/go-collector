package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/algoboy-kevin/go-collector/pkg/services/hyperliquid"
)

// TestPrintPlanRES001Config is the third gate in miniature: the shipped RES-001 config must
// validate and print a plan WITHOUT dialling or writing anything.
//
// printPlan is the whole of -dry-run's work — main calls it before it constructs a recorder
// — so a green here is a green `-dry-run`, and it proves the account channels and the
// portfolio cadence are described rather than merely accepted.
func TestPrintPlanRES001Config(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "collector_hl_res001.yaml"))
	if err != nil {
		t.Fatalf("read shipped config: %v", err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "collector_hl_res001.yaml")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("stage config: %v", err)
	}

	cfg, err := hyperliquid.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	out := captureStdout(t, func() {
		if code := printPlan(cfg, path); code != 0 {
			t.Errorf("printPlan exit = %d, want 0", code)
		}
	})

	for _, want := range []string{
		"channels    3",
		`"type":"orderUpdates","user":"0x1081e214bd6f0137234b92432d9b6033b88965b7"`,
		`"type":"userFills","user":"0x1081e214bd6f0137234b92432d9b6033b88965b7"`,
		"clearinghouseState + frontendOpenOrders every 5m0s",
		"perpDexs sweep every 20m0s",
		"2000 fills/response, venue history cap 10000",
		"static: no dynamic subscribe",
		"universe    io",
		"universe    para",
		"universe    xyz",
		"plan is valid; nothing was written and no connection was made",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("plan output is missing %q\n---\n%s", want, out)
		}
	}
	// The lean design records no l2Book and no trades, and the plan must not pretend to.
	for _, unwanted := range []string{`"type":"l2Book"`, `"type":"trades"`, `"type":"candle"`} {
		if strings.Contains(out, unwanted) {
			t.Errorf("plan output subscribes %s, which the lean design excludes", unwanted)
		}
	}
	// Nothing was written: the data root must not exist.
	if _, err := os.Stat(cfg.DataDir); !os.IsNotExist(err) {
		t.Errorf("dry-run touched %s: %v", cfg.DataDir, err)
	}
}

// captureStdout runs fn with os.Stdout redirected and returns what it printed.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	orig := os.Stdout
	os.Stdout = w
	done := make(chan string, 1)
	go func() {
		b, _ := io.ReadAll(r)
		done <- string(b)
	}()
	fn()
	os.Stdout = orig
	if err := w.Close(); err != nil {
		t.Fatalf("close pipe: %v", err)
	}
	out := <-done
	_ = r.Close()
	return out
}
