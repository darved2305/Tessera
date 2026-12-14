package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strings"

	"github.com/darved2305/Tessera/internal/access"
	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/engine"
)

func manageModels(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || !strings.Contains(" approve revoke list ", " "+args[0]+" ") {
		return errors.New("usage: tessera model approve FILE|--sha256 DIGEST --name NAME, revoke --sha256 DIGEST, or list")
	}
	cfg := config.Default()
	flags := newFlags("model "+args[0], &cfg, stderr)
	flags.StringVar(&cfg.Serve.StateDirectory, "state-dir", cfg.Serve.StateDirectory, "coordinator state `directory`")
	digest := flags.String("sha256", "", "model file `digest`")
	name := flags.String("name", "", "model `name` to show, the file name by default")
	if err := parseFlags(flags, &cfg, flagsFirst(flags, args[1:])); err != nil {
		return err
	}
	directory, err := coordinatorDirectory(cfg.Serve.StateDirectory)
	if err != nil {
		return err
	}
	switch args[0] {
	case "list":
		if flags.NArg() > 0 || *digest != "" || *name != "" {
			return errors.New("model list takes no arguments")
		}
		approved, enforced, err := access.ApprovedModels(directory)
		if err != nil {
			return err
		}
		if !enforced {
			_, err = fmt.Fprintln(stdout, "Any model is accepted. Approving a model limits workers to approved files.")
			return err
		}
		if len(approved) == 0 {
			_, err = fmt.Fprintln(stdout, "No model is approved, so workers receive no requests.")
			return err
		}
		for _, digest := range slices.Sorted(maps.Keys(approved)) {
			fmt.Fprintf(stdout, "%s  %s\n", digest, printable(approved[digest]))
		}
		return nil
	case "revoke":
		if flags.NArg() > 0 || *digest == "" {
			return errors.New("model revoke needs --sha256 and nothing else")
		}
		if err := access.RevokeModel(directory, *digest); err != nil {
			return err
		}
		fmt.Fprintf(stderr, "revoked %s, workers serving it get no new requests within one heartbeat\n", *digest)
		return nil
	}
	switch {
	case flags.NArg() == 1 && *digest == "":
		path := flags.Arg(0)
		if *digest, err = engine.VerifyModel(ctx, path, ""); err != nil {
			return err
		}
		if *name == "" {
			*name = filepath.Base(path)
		}
	case flags.NArg() == 0 && *digest != "" && *name != "":
	default:
		return errors.New("model approve needs a model file, or --sha256 with --name")
	}
	if err := access.ApproveModel(directory, *digest, *name); err != nil {
		return err
	}
	fmt.Fprintf(stderr, "approved %s as %s\n", strings.ToLower(*digest), *name)
	return nil
}
