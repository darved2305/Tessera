package main

import (
	"bufio"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/darved2305/Tessera/internal/buildinfo"
	"github.com/darved2305/Tessera/internal/replay"
)

const usage = `Usage:

  replay generate [flags] > trace.jsonl     write conversations to replay
  replay run --trace FILE --targets FILE --results FILE [flags]
                                            replay them against every target
  replay engine --prompt-rate N --output-rate N [flags] -- [llama-server arguments]
                                            act like llama-server at a given speed, without a model
  replay report --results FILE               check the results and compare its targets
`

type header struct {
	StartedAt time.Time       `json:"started_at"`
	Revision  string          `json:"revision"`
	Platform  string          `json:"platform"`
	TraceSHA  string          `json:"trace_sha256"`
	Trace     []replay.Turn   `json:"trace"`
	Targets   []replay.Target `json:"targets"`
	Blocks    int             `json:"blocks"`
	Warmup    int             `json:"warmup"`
	Seed      uint64          `json:"seed"`
	Note      string          `json:"note,omitempty"`
	BreakMS   int64           `json:"break_after_ms,omitempty"`
	OutageMS  int64           `json:"outage_ms,omitempty"`
}

type line struct {
	replay.Record
	Broken *replay.Broken `json:"broken"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := execute(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "replay:", err)
		os.Exit(1)
	}
}

func execute(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	command := ""
	if len(args) > 0 {
		command, args = args[0], args[1:]
	}
	flags := flag.NewFlagSet("replay "+command, flag.ContinueOnError)
	flags.SetOutput(stderr)
	switch command {
	case "generate":
		var shape replay.Shape
		flags.IntVar(&shape.Sessions, "sessions", 20, "conversations")
		flags.IntVar(&shape.Turns, "turns", 5, "requests in each conversation")
		flags.DurationVar(&shape.Every, "every", time.Second, "mean time between conversations starting")
		flags.DurationVar(&shape.Pause, "pause", 500*time.Millisecond, "mean time between an answer and the next request")
		flags.IntVar(&shape.SystemWords, "system-words", 400, "words in each conversation's opening")
		flags.IntVar(&shape.TurnWords, "turn-words", 60, "words each request adds")
		flags.IntVar(&shape.Tokens, "tokens", 32, "most tokens in an answer")
		seed := flags.Uint64("seed", 1, "random seed")
		if err := flags.Parse(args); err != nil {
			return err
		}
		turns, err := replay.Generate(shape, *seed)
		if err != nil {
			return err
		}
		encoder := json.NewEncoder(stdout)
		for _, turn := range turns {
			if err := encoder.Encode(turn); err != nil {
				return err
			}
		}
		return nil
	case "run":
		tracePath := flags.String("trace", "", "conversations `file`")
		targetsPath := flags.String("targets", "", "JSON `file` listing targets with name, url, model and key_file; the others are compared with the first")
		resultsPath := flags.String("results", "", "new `file` for what happened to every request")
		blocks := flags.Int("blocks", 3, "times to replay against every target, in a new random order each time")
		warmup := flags.Int("warmup", 10, "requests sent to each target first and not counted")
		seed := flags.Uint64("seed", 1, "random seed for the order of targets")
		breakAfter := flags.Duration("break-after", 0, "run each target's break command this long into every block")
		outage := flags.Duration("outage", 0, "run each target's mend command this long after breaking it; 0 breaks nothing")
		note := flags.String("note", "", "engine, model, machine and settings, kept in the results")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if *tracePath == "" || *targetsPath == "" || *resultsPath == "" || *blocks < 1 || *warmup < 0 || *outage < 0 || *breakAfter < 0 || *breakAfter > 0 && *outage == 0 {
			return errors.New("--trace, --targets and --results are required, with at least one block, and --break-after needs --outage")
		}
		h := header{StartedAt: time.Now(), Revision: buildinfo.Revision(), Platform: runtime.GOOS + "/" + runtime.GOARCH, Blocks: *blocks, Warmup: *warmup, Seed: *seed, Note: *note,
			BreakMS: breakAfter.Milliseconds(), OutageMS: outage.Milliseconds()}
		if err := h.load(*tracePath, *targetsPath); err != nil {
			return err
		}
		if err := h.run(ctx, *resultsPath, stderr); err != nil {
			return err
		}
		return report(*resultsPath, stdout)
	case "engine":
		var speed replay.Speed
		flags.Float64Var(&speed.PromptRate, "prompt-rate", 0, "prompt tokens a second")
		flags.Float64Var(&speed.OutputRate, "output-rate", 0, "output tokens a second for one answer alone")
		flags.Float64Var(&speed.SharedOutputRate, "shared-output-rate", 0, "output tokens a second for each answer when every slot is busy, the same as alone by default")
		flags.IntVar(&speed.Batch, "batch", 2048, "most tokens in one step")
		if err := flags.Parse(args); err != nil {
			return err
		}
		return serveEngine(ctx, speed, flags.Args(), stdout)
	case "report":
		resultsPath := flags.String("results", "", "results `file`")
		if err := flags.Parse(args); err != nil {
			return err
		}
		return report(*resultsPath, stdout)
	}
	fmt.Fprint(stderr, usage)
	return errors.New("name a command: generate, run, engine or report")
}

func serveEngine(ctx context.Context, speed replay.Speed, arguments []string, stdout io.Writer) error {
	if slices.Contains(arguments, "--version") {
		fmt.Fprintln(stdout, "version: pretend")
		return nil
	}
	if slices.Contains(arguments, "--list-devices") {
		return nil
	}
	value := func(name, otherwise string) string {
		if at := slices.Index(arguments, name); at >= 0 && at+1 < len(arguments) {
			return arguments[at+1]
		}
		return otherwise
	}
	var slotsErr, contextErr error
	speed.Slots, slotsErr = strconv.Atoi(value("--parallel", "1"))
	speed.Context, contextErr = strconv.Atoi(value("--kv-unified-per-slot", "4096"))
	if err := errors.Join(slotsErr, contextErr); err != nil {
		return err
	}
	speed.SharedOutputRate = cmp.Or(speed.SharedOutputRate, speed.OutputRate)
	engine, err := replay.NewEngine(speed, value("--model", "pretend"), os.Getenv("LLAMA_API_KEY"))
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", net.JoinHostPort(value("--host", "127.0.0.1"), value("--port", "8080")))
	if err != nil {
		return err
	}
	server := &http.Server{Handler: engine.Handler(), ReadHeaderTimeout: 10 * time.Second}
	context.AfterFunc(ctx, func() { server.Close() })
	go engine.Run(ctx)
	if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (h *header) load(tracePath, targetsPath string) error {
	content, err := os.ReadFile(tracePath)
	if err != nil {
		return err
	}
	h.TraceSHA = fmt.Sprintf("%x", sha256.Sum256(content))
	if h.Trace, err = replay.ReadTrace(strings.NewReader(string(content))); err != nil {
		return fmt.Errorf("%s: %w", tracePath, err)
	}
	if content, err = os.ReadFile(targetsPath); err != nil {
		return err
	}
	if err := json.Unmarshal(content, &h.Targets); err != nil {
		return fmt.Errorf("%s: %w", targetsPath, err)
	}
	names := map[string]bool{}
	for i := range h.Targets {
		target := &h.Targets[i]
		if target.Name == "" || target.URL == "" || target.Model == "" || names[target.Name] {
			return fmt.Errorf("%s: target %d needs a url, a model and a name of its own", targetsPath, i+1)
		}
		names[target.Name] = true
		if h.OutageMS > 0 && (len(target.Break) == 0 || len(target.Mend) == 0 || target.BrokenWorker == "") {
			return fmt.Errorf("%s: %s needs a break command, a mend command and broken_worker", targetsPath, target.Name)
		}
		if target.KeyFile != "" {
			key, err := os.ReadFile(target.KeyFile)
			if err != nil {
				return err
			}
			target.Key, target.KeyFile = strings.TrimSpace(string(key)), ""
		}
	}
	if len(names) == 0 {
		return fmt.Errorf("%s lists no targets", targetsPath)
	}
	return nil
}

func (h *header) run(ctx context.Context, path string, progress io.Writer) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	results := json.NewEncoder(file)
	saved := *h
	saved.Targets = slices.Clone(h.Targets)
	for i := range saved.Targets {
		saved.Targets[i].Break, saved.Targets[i].Mend = nil, nil
	}
	if err := results.Encode(saved); err != nil {
		return err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.MaxIdleConnsPerHost = len(h.Trace)
	client := &http.Client{Transport: transport}
	warm := slices.Clone(h.Trace[:min(h.Warmup, len(h.Trace))])
	for i := range warm {
		warm[i].AtMS, warm[i].PauseMS = 0, 0
	}
	for _, target := range h.Targets {
		if len(warm) == 0 {
			break
		}
		if err := replay.Run(ctx, client, target, 0, warm, func(got replay.Record) error {
			if got.End != replay.Completed {
				return fmt.Errorf("%s is not ready: %s %d %s", target.Name, got.End, got.Status, got.Error)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	random := rand.New(rand.NewPCG(h.Seed, 1))
	for block := 1; block <= h.Blocks; block++ {
		for _, index := range random.Perm(len(h.Targets)) {
			target := h.Targets[index]
			fmt.Fprintf(progress, "block %d of %d: %s\n", block, h.Blocks, target.Name)
			record := func(got replay.Record) error { return results.Encode(got) }
			if h.OutageMS == 0 {
				if err := replay.Run(ctx, client, target, block, h.Trace, record); err != nil {
					return err
				}
				continue
			}
			outage := replay.Outage{After: time.Duration(h.BreakMS) * time.Millisecond, For: time.Duration(h.OutageMS) * time.Millisecond}
			broken, err := replay.RunBroken(ctx, client, target, block, h.Trace, outage, record)
			if err != nil {
				return err
			}
			if err := results.Encode(map[string]any{"broken": broken}); err != nil {
				return err
			}
		}
	}
	return file.Close()
}

func report(path string, stdout io.Writer) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	decoder := json.NewDecoder(bufio.NewReader(file))
	var h header
	if err := decoder.Decode(&h); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	var records []replay.Record
	var breaks []replay.Broken
	for {
		var next line
		if err := decoder.Decode(&next); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return fmt.Errorf("%s: record %d: %w", path, len(records)+1, err)
		}
		if next.Broken != nil {
			breaks = append(breaks, *next.Broken)
			continue
		}
		records = append(records, next.Record)
	}
	var names []string
	for _, target := range h.Targets {
		names = append(names, target.Name)
	}
	if err := replay.Check(h.Trace, names, h.Blocks, records); err != nil {
		return fmt.Errorf("the results do not add up: %w", err)
	}
	if err := replay.CheckBreaks(names, h.Blocks, breaks); err != nil || (h.OutageMS > 0) != (len(breaks) > 0) {
		return fmt.Errorf("the outages do not add up: %w", errors.Join(err, errors.New("they must match the settings")))
	}
	fmt.Fprintf(stdout, "%d requests to each target in each of %d blocks. Every one is accounted for.\n\n", len(h.Trace), h.Blocks)
	fmt.Fprintf(stdout, "%-16s %9s %8s %12s %12s %10s %10s %10s %10s %7s %7s\n", "target", "completed", "refused", "interrupted", "unreachable",
		"first p50", "first p95", "total p50", "total p95", "cached", "late")
	for _, s := range replay.Summarize(names, records) {
		fmt.Fprintf(stdout, "%-16s %9d %8d %12d %12d %10.1f %10.1f %10.1f %10.1f %6.0f%% %7.1f\n", s.Target, s.Completed, s.Refused, s.Interrupted, s.Unreachable,
			s.FirstText50, s.FirstText95, s.Total50, s.Total95, 100*float64(s.CachedTokens)/float64(max(s.PromptTokens, 1)), s.WorstLate)
	}
	fmt.Fprintln(stdout, "\nTimes are milliseconds seen by the client. First is the wait for the first text. Late is the latest any request was sent after its planned moment.")
	if len(breaks) > 0 {
		fmt.Fprintln(stdout, "\nOnly requests that were under way at some point between the break and the start of the mend:")
		fmt.Fprintf(stdout, "%-16s %9s %9s %8s %12s %12s %10s %10s %11s %12s\n", "target", "requests", "completed", "refused", "interrupted", "unreachable", "first p50", "first p95", "first worst", "used again")
		var slowest []string
		for _, d := range replay.During(names, breaks, records) {
			fmt.Fprintf(stdout, "%-16s %9d %9d %8d %12d %12d %10.1f %10.1f %11.1f %12s\n", d.Target, d.During, d.Completed, d.Refused, d.Interrupted, d.Unreachable, d.First50, d.First95, d.FirstWorst, fmt.Sprintf("%d of %d", d.Returned, d.Blocks))
			if d.Returned > 0 {
				slowest = append(slowest, fmt.Sprintf("%s %.1f s", d.Target, d.SlowestReturn/1000))
			}
		}
		fmt.Fprintf(stdout, "\nUsed again counts the blocks in which the broken worker finished a request sent after the mend began. Slowest first request: %s.\n", cmp.Or(strings.Join(slowest, ", "), "none"))
	}
	if len(names) < 2 || h.Blocks < 2 {
		return nil
	}
	differences, err := replay.Compare(names, h.Blocks, records)
	if err != nil {
		return err
	}
	fmt.Fprintln(stdout)
	for _, d := range differences {
		fmt.Fprintf(stdout, "%s against %s, the same %d requests: first text %+.1f ms at the median (95%% interval %+.1f to %+.1f), %+.1f ms at p95.\n",
			d.Target, names[0], d.Pairs, d.Extra, d.Low, d.High, d.Extra95)
	}
	return nil
}
