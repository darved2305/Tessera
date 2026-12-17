package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"

	"github.com/darved2305/Tessera/internal/buildinfo"
	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/engine"
)

const usage = `Tessera runs AI inference on computers you own.

Usage:

  tessera hardware [flags]          report this machine and its inference runtime
  tessera run [flags] PROMPT        stream one answer from a local model
  tessera bench [flags]             measure a local model
  tessera serve [flags]             start the coordinator
  tessera join [flags]              add this machine to a cluster
  tessera pause [--until TIME]      take this computer back now, tessera resume lends it again
  tessera status [flags]            list the workers in a cluster
  tessera explain [flags]           show which follow-ups were slow and why
  tessera token create --id NAME    issue a worker token, also revoke and list
  tessera model approve FILE        allow workers to serve a model file, also revoke and list
  tessera batch --input FILE        send a file of requests, each answered once, and report on all
  tessera batch submit --input FILE hand a file to the coordinator and leave, also list, fetch and cancel
  tessera check [flags]             test that a coding tool will work before starting it
  tessera version                   print the source revision and platform

Run tessera COMMAND --help for the flags of a command.
`

type command func(ctx context.Context, args []string, stdout, stderr io.Writer) error

var commands = map[string]command{
	"hardware": reportHardware,
	"run":      runPrompt,
	"bench":    runBenchmark,
	"serve":    serveCluster,
	"join":     joinCluster,
	"pause":    pauseLending,
	"resume":   resumeLending,
	"status":   showStatus,
	"explain":  explainTurns,
	"version":  showVersion,
	"token":    manageTokens,
	"model":    manageModels,
	"batch":    runBatch,
	"check":    checkClient,
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == engine.GuardCommand {
		os.Exit(engine.RunGuard(os.Args[2:], os.Stdin, os.Stdout, os.Stderr))
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop)
	os.Exit(execute(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	if args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Fprint(stdout, usage)
		return 0
	}
	run, known := commands[args[0]]
	if !known {
		fmt.Fprintf(stderr, "tessera: unknown command %q\n\n%s", args[0], usage)
		return 2
	}
	err := run(ctx, args[1:], stdout, stderr)
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, context.Canceled) && ctx.Err() != nil:
		fmt.Fprintln(stderr, "tessera: interrupted")
		return 130
	default:
		fmt.Fprintf(stderr, "tessera: %v\n", err)
		return 1
	}
}

func showVersion(_ context.Context, _ []string, stdout, _ io.Writer) error {
	_, err := fmt.Fprintf(stdout, "tessera %s %s/%s %s\n", buildinfo.Revision(), runtime.GOOS, runtime.GOARCH, runtime.Version())
	return err
}

func newFlags(name string, cfg *config.Config, stderr io.Writer) *flag.FlagSet {
	flags := flag.NewFlagSet("tessera "+name, flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.String("config", "", "JSON configuration `file`, overridden by flags")
	flags.StringVar(&cfg.LogLevel, "log-level", cfg.LogLevel, "debug, info, warn or error")
	flags.StringVar(&cfg.LogFormat, "log-format", cfg.LogFormat, "text or json")
	return flags
}

func addEngineFlags(flags *flag.FlagSet, cfg *config.Engine) {
	flags.StringVar(&cfg.Binary, "engine", cfg.Binary, "llama-server `executable`")
	flags.StringVar(&cfg.Model, "model", cfg.Model, "GGUF model `file`")
	flags.StringVar(&cfg.ModelSHA256, "model-sha256", cfg.ModelSHA256, "refuse a model with a different `digest`")
	flags.IntVar(&cfg.ContextPerSlot, "context", cfg.ContextPerSlot, "context `tokens` per slot")
	flags.IntVar(&cfg.Slots, "slots", cfg.Slots, "requests processed at once")
	flags.IntVar(&cfg.CacheRAMMB, "cache-ram-mb", cfg.CacheRAMMB, "most memory the engine keeps recent prompts in, 0 for none")
	flags.StringVar(&cfg.GPULayers, "gpu-layers", cfg.GPULayers, "layers to offload, a `number` or all")
}

func parseFlags(flags *flag.FlagSet, cfg *config.Config, args []string) error {
	if err := flags.Parse(args); err != nil {
		return err
	}
	path := flags.Lookup("config").Value.String()
	if path == "" {
		return nil
	}
	if err := cfg.LoadFile(path); err != nil {
		return err
	}
	return flags.Parse(args)
}

func flagsFirst(flags *flag.FlagSet, args []string) []string {
	var named, positional []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positional = append(positional, args[i:]...)
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			positional = append(positional, arg)
			continue
		}
		named = append(named, arg)
		name, _, inline := strings.Cut(strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-"), "=")
		defined := flags.Lookup(name)
		if defined == nil || inline {
			continue
		}
		if boolean, ok := defined.Value.(interface{ IsBoolFlag() bool }); ok && boolean.IsBoolFlag() {
			continue
		}
		if i+1 < len(args) {
			i++
			named = append(named, args[i])
		}
	}
	if len(positional) > 0 && positional[0] != "--" {
		named = append(named, "--")
	}
	return append(named, positional...)
}
