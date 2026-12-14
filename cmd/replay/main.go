package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"slices"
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
  replay report --results FILE               check a results and compare its targets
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
		note := flags.String("note", "", "engine, model, machine and settings, kept in the results")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if *tracePath == "" || *targetsPath == "" || *resultsPath == "" || *blocks < 1 || *warmup < 0 {
			return errors.New("--trace, --targets and --results are required, with at least one block")
		}
		h := header{StartedAt: time.Now(), Revision: buildinfo.Revision(), Platform: runtime.GOOS + "/" + runtime.GOARCH, Blocks: *blocks, Warmup: *warmup, Seed: *seed, Note: *note}
		if err := h.load(*tracePath, *targetsPath); err != nil {
			return err
		}
		if err := h.run(ctx, *resultsPath, stderr); err != nil {
			return err
		}
		return report(*resultsPath, stdout)
	case "report":
		resultsPath := flags.String("results", "", "results `file`")
		if err := flags.Parse(args); err != nil {
			return err
		}
		return report(*resultsPath, stdout)
	}
	fmt.Fprint(stderr, usage)
	return errors.New("name a command: generate, run or report")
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
	if err := results.Encode(h); err != nil {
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
			if err := replay.Run(ctx, client, target, block, h.Trace, func(got replay.Record) error { return results.Encode(got) }); err != nil {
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
	for {
		var record replay.Record
		if err := decoder.Decode(&record); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return fmt.Errorf("%s: record %d: %w", path, len(records)+1, err)
		}
		records = append(records, record)
	}
	var names []string
	for _, target := range h.Targets {
		names = append(names, target.Name)
	}
	if err := replay.Check(h.Trace, names, h.Blocks, records); err != nil {
		return fmt.Errorf("the results does not add up: %w", err)
	}
	fmt.Fprintf(stdout, "%d requests to each target in each of %d blocks. Every one is accounted for.\n\n", len(h.Trace), h.Blocks)
	fmt.Fprintf(stdout, "%-16s %9s %8s %12s %12s %10s %10s %10s %10s %7s %7s\n", "target", "completed", "refused", "interrupted", "unreachable",
		"first p50", "first p95", "total p50", "total p95", "cached", "late")
	for _, s := range replay.Summarize(names, records) {
		fmt.Fprintf(stdout, "%-16s %9d %8d %12d %12d %10.1f %10.1f %10.1f %10.1f %6.0f%% %7.1f\n", s.Target, s.Completed, s.Refused, s.Interrupted, s.Unreachable,
			s.FirstText50, s.FirstText95, s.Total50, s.Total95, 100*float64(s.CachedTokens)/float64(max(s.PromptTokens, 1)), s.WorstLate)
	}
	fmt.Fprintln(stdout, "\nTimes are milliseconds seen by the client. First is the wait for the first text. Late is the latest any request was sent after its planned moment.")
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
