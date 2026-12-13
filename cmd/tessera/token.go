package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/darved2305/Tessera/internal/access"
	"github.com/darved2305/Tessera/internal/config"
)

func manageTokens(_ context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || !strings.Contains(" create revoke list ", " "+args[0]+" ") {
		return errors.New("usage: tessera token create|revoke|list [flags]")
	}
	cfg := config.Default()
	flags := newFlags("token "+args[0], &cfg, stderr)
	flags.StringVar(&cfg.Serve.StateDirectory, "state-dir", cfg.Serve.StateDirectory, "coordinator state `directory`")
	worker := flags.String("id", "", "worker `identity`")
	output := flags.String("output", "", "write the new token to this `file` instead of standard output")
	if err := parseFlags(flags, &cfg, args[1:]); err != nil {
		return err
	}
	directory, err := coordinatorDirectory(cfg.Serve.StateDirectory)
	if err != nil {
		return err
	}
	switch args[0] {
	case "list":
		names, err := access.ListWorkerTokens(directory)
		if err != nil {
			return err
		}
		for _, name := range names {
			fmt.Fprintln(stdout, name)
		}
		return nil
	case "revoke":
		if *worker == "" {
			return errors.New("--id is required")
		}
		if err := access.RevokeWorkerToken(directory, *worker); err != nil {
			return err
		}
		fmt.Fprintf(stderr, "revoked %s, its connection closes within one heartbeat\n", *worker)
		return nil
	}
	if *worker == "" {
		return flag.ErrHelp
	}
	token, err := access.CreateWorkerToken(directory, *worker)
	if err != nil {
		return err
	}
	text := token.Encode() + "\n"
	if *output == "" {
		_, err = io.WriteString(stdout, text)
		return err
	}
	if err := os.WriteFile(*output, []byte(text), 0o600); err != nil {
		return fmt.Errorf("write token: %w", err)
	}
	return nil
}
