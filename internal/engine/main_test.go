package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/darved2305/Tessera/internal/config"
)

const abandonedParent = "abandoned-parent"

func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		switch {
		case os.Args[1] == GuardCommand:
			os.Exit(RunGuard(os.Args[2:], os.Stdin, os.Stdout, os.Stderr))
		case os.Args[1] == abandonedParent:
			runAbandonedParent(os.Args[2])
		case os.Args[1] == "--model":
			runFakeServer(os.Args[1:])
		}
	}
	os.Exit(m.Run())
}

func runAbandonedParent(model string) {
	e, err := Start(context.Background(), fakeConfig(model), slog.New(slog.DiscardHandler))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(e.PID())
	select {}
}

func fakeConfig(model string) config.Engine {
	cfg := config.Default().Engine
	cfg.Binary = os.Args[0]
	cfg.Model = model
	cfg.StartupTimeoutMS = 10_000
	cfg.StopTimeoutMS = 500
	return cfg
}

func fakeModel(t *testing.T, behavior string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "model.gguf")
	if err := os.WriteFile(path, []byte(behavior), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func argument(args []string, name string) string {
	return args[slices.Index(args, name)+1]
}

func runFakeServer(args []string) {
	model := argument(args, "--model")
	content, err := os.ReadFile(model)
	if err != nil {
		os.Exit(1)
	}
	behavior := string(content)
	if behavior == "reject" {
		fmt.Fprintln(os.Stderr, "unsupported tensor layout")
		os.Exit(3)
	}
	if behavior == "stubborn" {
		signal.Ignore(syscall.SIGTERM)
	}

	var busy atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		if behavior == "loading" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	mux.HandleFunc("GET /props", func(w http.ResponseWriter, _ *http.Request) {
		slots, _ := strconv.Atoi(argument(args, "--parallel"))
		context, _ := strconv.Atoi(argument(args, "--kv-unified-per-slot"))
		reported := model
		if behavior == "impostor" {
			reported = "another.gguf"
		}
		json.NewEncoder(w).Encode(map[string]any{
			"build_info":                  "fake",
			"model_path":                  reported,
			"total_slots":                 slots,
			"default_generation_settings": map[string]any{"n_ctx": context},
		})
	})
	mux.HandleFunc("GET /slots", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode([]map[string]any{{"is_processing": busy.Load() > 0}})
	})
	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		busy.Add(1)
		defer busy.Add(-1)
		for {
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"word \"}}]}\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	})
	authenticated := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if r.URL.Path != "/health" && (key == "" || key != os.Getenv("LLAMA_API_KEY")) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	})
	listener, err := net.Listen("tcp", net.JoinHostPort(argument(args, "--host"), argument(args, "--port")))
	if err != nil {
		os.Exit(1)
	}
	http.Serve(listener, authenticated)
}
