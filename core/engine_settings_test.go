//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package core

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/lesismal/fib/log"
	"github.com/lesismal/fib/sidepool"
)

// Settings reports what the engine runs with, after the defaults have filled
// in what the config left out, and its line carries every basic value.
func TestEngineSettings(t *testing.T) {
	config := DefaultConfig()
	engine, err := New(config, Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{}})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	got := engine.Settings()
	if got.Name != config.Name {
		t.Errorf("Name = %q, want %q", got.Name, config.Name)
	}
	if got.Network != "tcp" {
		t.Errorf("Network = %q, want tcp", got.Network)
	}
	if got.ReadBufferSize != config.ReadBufferSize {
		t.Errorf("ReadBufferSize = %d, want %d", got.ReadBufferSize, config.ReadBufferSize)
	}
	if got.WriteBufferHighWatermark != config.WriteBufferHighWatermark {
		t.Errorf("WriteBufferHighWatermark = %d, want %d", got.WriteBufferHighWatermark, config.WriteBufferHighWatermark)
	}
	if got.MaxPendingBytes != 0 || got.MaxWriteQueueBytes != 0 || got.MaxConns != DefaultMaxConns() {
		t.Errorf("limits = pending %d, queue %d, conns %d, want off, off, %d",
			got.MaxPendingBytes, got.MaxWriteQueueBytes, got.MaxConns, DefaultMaxConns())
	}
	if got.WorkerCount != config.WorkerCount || got.MaxEvents != config.MaxEvents {
		t.Errorf("pool = %d workers, %d events, want %d, %d", got.WorkerCount, got.MaxEvents, config.WorkerCount, config.MaxEvents)
	}
	if got.UDPIdleTimeout != DefaultUDPIdleTimeout {
		t.Errorf("UDPIdleTimeout = %v, want %v", got.UDPIdleTimeout, DefaultUDPIdleTimeout)
	}
	if got.MaxUDPPeers != DefaultMaxUDPPeers {
		t.Errorf("MaxUDPPeers = %d, want %d", got.MaxUDPPeers, DefaultMaxUDPPeers)
	}
	if !got.LogSettings {
		t.Error("LogSettings = false, want fib's default on")
	}

	line := got.String()
	for _, want := range []string{
		"name=fib",
		"network=tcp",
		"readBuffer=16384",
		"readBufferStart=16384",
		"writeWatermark=65536",
		"maxPendingBytes=0",
		"maxWriteQueueBytes=0",
		"taskPoolMode=adaptive",
		"splitEventLoops=true",
		"coalesceWrites=true",
		"useWritev=true",
		"socketSyscalls=true",
		"blockingWait=false",
		"udpIdleTimeout=1m0s",
		"maxUDPPeers=16384",
		"logStatus=false",
		"logSettings=true",
	} {
		if !strings.Contains(line, want) {
			t.Errorf("Settings.String() = %q, missing %q", line, want)
		}
	}
	if want := fmt.Sprintf("maxConns=%d ", DefaultMaxConns()); !strings.Contains(line, want) {
		t.Errorf("Settings.String() = %q, missing %q", line, want)
	}
	if strings.Contains(line, "%!") {
		t.Errorf("Settings.String() has a formatting error: %q", line)
	}
}

// The startup log prints the settings list at debug level, with the sized
// values, when LogSettings asks for it.
func TestLogRunPrintsSettings(t *testing.T) {
	// The CI environment silences the list by default; this test is about
	// the list, so it asks for it.
	t.Setenv(logSettingsEnv, "1")
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(old)

	config := DefaultConfig()
	config.LogStatus = true
	engine, err := New(config, Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{}})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	engine.logRun()

	out := buf.String()
	if !strings.Contains(out, "level=DEBUG msg=\"fib: engine config\"") {
		t.Fatalf("logRun did not print the settings header at debug level: %q", out)
	}
	for _, want := range []string{
		"changed=logStatus",
		"engine=" + DefaultName,
		"parameter=streamWorkers",
		"parameter=sidePools.fib-tls-handshake",
		"parameter=name",
		"parameter=readBuffer",
		"parameter=writeWatermark",
		"parameter=maxPendingBytes",
		"value=\"16384 (16 KiB)\"",
		"value=\"65536 (64 KiB)\"",
		"source=default",
		"about=",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("logRun output %q is missing %q", out, want)
		}
	}
}

// A setting the caller changed is reported as custom, one fib sized from the
// read buffer and the machine as default.
func TestSettingsParameterSources(t *testing.T) {
	source := func(settings Settings, name string) string {
		t.Helper()
		for _, p := range settings.Parameters() {
			if p.Name == name {
				return p.Source
			}
		}
		t.Fatalf("no parameter %q", name)
		return ""
	}

	engine, err := New(DefaultConfig(), Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{}})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"name", "readBuffer", "writeWatermark", "maxPendingBytes", "useWritev", "splitEventLoops"} {
		if got := source(engine.Settings(), name); got != "default" {
			t.Errorf("DefaultConfig %s source = %q, want default", name, got)
		}
	}
	engine.Close()

	config := DefaultConfig()
	config.Name = "custom"
	config.ReadBufferSize = 64 << 10
	config.WriteBufferHighWatermark = 0 // sized from the new read buffer
	config.MaxPendingBytes = 1 << 30
	config.MaxConns = 100_000
	config.MaxWriteQueueBytes = 32 << 20
	config.UseWritev = false
	config.SplitEventLoops = false
	config.LogStatus = true
	engine, err = New(config, Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{}})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	settings := engine.Settings()
	for _, name := range []string{"name", "readBuffer", "maxPendingBytes", "maxConns", "maxWriteQueueBytes", "useWritev", "splitEventLoops", "logStatus"} {
		if got := source(settings, name); got != "custom" {
			t.Errorf("%s source = %q, want custom", name, got)
		}
	}
	// The watermark was left to fib, so it is default even though its
	// effective value follows the custom read buffer and budget.
	if got := source(settings, "writeWatermark"); got != "default" {
		t.Errorf("writeWatermark source = %q, want default", got)
	}
}

// The settings list is on by default and can be turned off; the method still
// prints it on demand.
func TestLogSettingsDefaultAndDisable(t *testing.T) {
	t.Setenv(logSettingsEnv, "1")
	if !DefaultConfig().LogSettings {
		t.Fatal("DefaultConfig does not log its settings")
	}
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	defer slog.SetDefault(old)

	config := DefaultConfig()
	config.LogStatus = false
	config.LogSettings = false
	engine, err := New(config, Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{}})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	engine.logRun()
	if buf.Len() != 0 {
		t.Fatalf("logRun with LogSettings false wrote %q", buf.String())
	}
	engine.LogSettings()
	if out := buf.String(); !strings.Contains(out, "fib: engine config") || !strings.Contains(out, "parameter=readBuffer") {
		t.Fatalf("LogSettings did not print the list: %q", out)
	}
}

// FIB_LOG_SETTINGS silences the automatic settings list, as fib's CI sets it,
// while Engine.LogSettings still prints the list on demand.
func TestLogSettingsEnvSilences(t *testing.T) {
	for _, value := range []string{"0", "false", "off", "no", "FALSE", " off "} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(logSettingsEnv, value)
			var buf bytes.Buffer
			old := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
			defer slog.SetDefault(old)

			engine, err := New(DefaultConfig(), Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{}})
			if err != nil {
				t.Fatal(err)
			}
			defer engine.Close()
			engine.logRun()
			if buf.Len() != 0 {
				t.Fatalf("logRun with %s=%q wrote %q", logSettingsEnv, value, buf.String())
			}
			engine.LogSettings()
			if out := buf.String(); !strings.Contains(out, "fib: engine config") || !strings.Contains(out, "parameter=readBuffer") {
				t.Fatalf("LogSettings with %s=%q printed %q", logSettingsEnv, value, out)
			}
		})
	}
}

// In fib/log's FormatLine the settings are one record with a table below it,
// a row a parameter, its columns aligned.
func TestLogSettingsLineTable(t *testing.T) {
	var buf bytes.Buffer
	log.Setup(log.Config{Output: &buf})
	defer log.SetLogger(nil)
	config := DefaultConfig()
	config.ReadBufferSize = 64 << 10
	engine, err := New(config, Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{}})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	engine.LogSettings()
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	parameters := engine.Settings().Parameters()
	if len(lines) != len(parameters)+3 {
		t.Fatalf("got %d lines, want a record, a key, a header and %d rows:\n%s", len(lines), len(parameters), buf.String())
	}
	if !strings.Contains(lines[0], "INFO  fib: engine config engine=fib parameters=") || lines[1] != "\tsettings:" {
		t.Fatalf("record %q, %q", lines[0], lines[1])
	}
	value, source, about := strings.Index(lines[2], "value"), strings.Index(lines[2], "source"), strings.Index(lines[2], "about")
	for i, p := range parameters {
		row := lines[i+3]
		if !strings.HasPrefix(row, "\t\t"+p.Name+" ") || !strings.HasPrefix(row[value:], p.Value+"  ") ||
			!strings.HasPrefix(row[source:], p.Source+" ") || row[about:] != p.About {
			t.Errorf("row %q for %+v", row, p)
		}
	}
}

// At the default info level neither the sizing made at New nor the startup
// list is logged.
func TestSizingLogsAreDebug(t *testing.T) {
	t.Setenv(logSettingsEnv, "1")
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	defer slog.SetDefault(old)
	engine, err := New(DefaultConfig(), Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{}})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	engine.logRun()
	if out := buf.String(); strings.Contains(out, "engine pool sizing") || strings.Contains(out, "engine config") {
		t.Fatalf("logged at info level: %q", out)
	}
}

// New logs the pool sizes at debug level, marking those the caller set, and
// the startup list names them as changed.
func TestSizingLogMarksCustomPools(t *testing.T) {
	t.Setenv(logSettingsEnv, "1")
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(old)
	config := DefaultConfig()
	config.Name = "sizing-log-test"
	config.WorkerCount = 123
	config.StreamWorkerCount = 456
	engine, err := New(config, Binding{Addr: "127.0.0.1:0", Handler: HandlerFuncs{}})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	engine.logRun()
	out := buf.String()
	for _, want := range []string{
		"msg=\"fib: engine pool sizing\"", "workers=123", "streamWorkers=456", "custom=workers,streamWorkers",
		"cpus=", "poolBudget=", "fib-tls-handshake=",
		"changed=name,workers,streamWorkers",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("log %q is missing %q", out, want)
		}
	}
}

// A side pool size the config sets other than fib's default is custom.
func TestCustomConfigSidePools(t *testing.T) {
	config := DefaultConfig()
	def := sidepool.DefaultSizing()
	config.SidePools.File = sidepool.PoolSize{Workers: def.File.Workers + 1}
	config.SidePools.Flush = sidepool.PoolSize{Workers: def.Flush.Workers}
	custom := customConfig(config)
	if !custom["sidePools.fib-file"] || custom["sidePools.fib-flush"] || custom["sidePools.fib-client"] {
		t.Fatalf("custom %v, want sidePools.fib-file alone among the side pools", custom)
	}
}
