package engine

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"
)

const GuardCommand = "engine-guard"

func RunGuard(args []string, parent io.Reader, report io.Writer, logs *os.File) int {
	flags := flag.NewFlagSet(GuardCommand, flag.ContinueOnError)
	flags.SetOutput(logs)
	stopTimeout := flags.Duration("stop-timeout", 5*time.Second, "time allowed for the engine to exit")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() == 0 {
		fmt.Fprintln(logs, "engine guard requires a command")
		return 2
	}

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)

	command := exec.Command(flags.Arg(0), flags.Args()[1:]...)
	command.Stdout = logs
	command.Stderr = logs
	if err := command.Start(); err != nil {
		fmt.Fprintln(logs, err)
		return 127
	}
	fmt.Fprintln(report, command.Process.Pid)

	exited := make(chan error, 1)
	go func() { exited <- command.Wait() }()
	released := make(chan struct{})
	go func() {
		io.Copy(io.Discard, parent)
		close(released)
	}()

	select {
	case err := <-exited:
		return exitStatus(err)
	case <-released:
	case <-signals:
	}

	command.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-exited:
		return exitStatus(err)
	case <-time.After(*stopTimeout):
		fmt.Fprintln(logs, "engine ignored the stop request and was killed")
		command.Process.Kill()
		return exitStatus(<-exited)
	}
}

func exitStatus(err error) int {
	if err == nil {
		return 0
	}
	exit, ok := errors.AsType[*exec.ExitError](err)
	if !ok {
		return 1
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int(status.Signal())
	}
	return exit.ExitCode()
}
