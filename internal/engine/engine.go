package engine

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/darved2305/Tessera/internal/config"
)

const (
	readinessInterval = 20 * time.Millisecond
	guardMargin       = 2 * time.Second
)

var ErrStopped = errors.New("inference engine stopped")

type Engine struct {
	client       *Client
	properties   Properties
	loadDuration time.Duration
	pid          int
	guard        *exec.Cmd
	lifeline     io.Closer
	stopTimeout  time.Duration
	logs         *logTail
	stopOnce     sync.Once
	stopping     chan struct{}
	done         chan struct{}
	exitErr      error
}

func Start(ctx context.Context, cfg config.Engine, logger *slog.Logger) (*Engine, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	binary, err := exec.LookPath(cfg.Binary)
	if err != nil {
		return nil, fmt.Errorf("find inference engine: %w", err)
	}
	port, err := freeLoopbackPort()
	if err != nil {
		return nil, err
	}
	key := rand.Text()
	ctx, cancel := context.WithTimeout(ctx, config.Milliseconds(cfg.StartupTimeoutMS))
	defer cancel()

	started := time.Now()
	e, err := launch(binary, serverArguments(cfg, port), key, config.Milliseconds(cfg.StopTimeoutMS), logger)
	if err != nil {
		return nil, err
	}
	e.client = newClient(fmt.Sprintf("http://127.0.0.1:%d", port), key, config.Milliseconds(cfg.ProbeTimeoutMS))
	if err := e.waitUntilReady(ctx, cfg); err != nil {
		e.Stop()
		return nil, fmt.Errorf("start inference engine: %w%s", err, e.logs.suffix())
	}
	e.loadDuration = time.Since(started)
	return e, nil
}

func (e *Engine) Client() *Client             { return e.client }
func (e *Engine) Properties() Properties      { return e.properties }
func (e *Engine) LoadDuration() time.Duration { return e.loadDuration }
func (e *Engine) PID() int                    { return e.pid }
func (e *Engine) Done() <-chan struct{}       { return e.done }

func (e *Engine) Err() error {
	select {
	case <-e.done:
		return e.exitErr
	default:
		return nil
	}
}

func (e *Engine) Kill() {
	e.stopOnce.Do(func() {
		close(e.stopping)
		syscall.Kill(-e.guard.Process.Pid, syscall.SIGKILL)
	})
	<-e.done
	e.client.http.CloseIdleConnections()
}

func (e *Engine) Stop() {
	e.stopOnce.Do(func() {
		close(e.stopping)
		e.lifeline.Close()
		select {
		case <-e.done:
		case <-time.After(e.stopTimeout + guardMargin):
			syscall.Kill(-e.guard.Process.Pid, syscall.SIGKILL)
		}
	})
	<-e.done
	if e.client != nil {
		e.client.http.CloseIdleConnections()
	}
}

func launch(binary string, arguments []string, key string, stopTimeout time.Duration, logger *slog.Logger) (*Engine, error) {
	self, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("locate tessera executable: %w", err)
	}
	guardArguments := []string{GuardCommand, "--stop-timeout", stopTimeout.String(), "--", binary}
	guard := exec.Command(self, append(guardArguments, arguments...)...)
	guard.Env = engineEnvironment(os.Environ(), key)
	guard.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	guard.WaitDelay = time.Second
	logs := &logTail{logger: logger}
	guard.Stderr = logs

	lifeline, err := guard.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("open engine lifeline: %w", err)
	}
	report, err := guard.StdoutPipe()
	if err != nil {
		lifeline.Close()
		return nil, fmt.Errorf("open engine report: %w", err)
	}
	if err := guard.Start(); err != nil {
		return nil, fmt.Errorf("start engine guard: %w", err)
	}
	line, readErr := bufio.NewReader(report).ReadString('\n')

	e := &Engine{
		guard:       guard,
		lifeline:    lifeline,
		stopTimeout: stopTimeout,
		logs:        logs,
		stopping:    make(chan struct{}),
		done:        make(chan struct{}),
	}
	go e.watch()
	if readErr != nil {
		<-e.done
		return nil, fmt.Errorf("start inference process: %w%s", e.exitErr, logs.suffix())
	}
	if e.pid, err = strconv.Atoi(strings.TrimSpace(line)); err != nil {
		e.Stop()
		return nil, fmt.Errorf("decode inference process id: %w", err)
	}
	return e, nil
}

func (e *Engine) watch() {
	defer close(e.done)
	err := e.guard.Wait()
	if !e.guard.ProcessState.Exited() || errors.Is(err, exec.ErrWaitDelay) {
		syscall.Kill(-e.guard.Process.Pid, syscall.SIGKILL)
	}
	select {
	case <-e.stopping:
		e.exitErr = ErrStopped
	default:
		e.exitErr = fmt.Errorf("inference process terminated unexpectedly: %s", e.guard.ProcessState)
	}
}

func (e *Engine) waitUntilReady(ctx context.Context, cfg config.Engine) error {
	ticker := time.NewTicker(readinessInterval)
	defer ticker.Stop()
	for {
		ready, err := e.client.Ready(ctx)
		if err != nil {
			return err
		}
		if ready {
			break
		}
		select {
		case <-e.done:
			return e.exitErr
		case <-ctx.Done():
			return fmt.Errorf("model did not become ready: %w", ctx.Err())
		case <-ticker.C:
		}
	}
	properties, err := e.client.Properties(ctx)
	if err != nil {
		return err
	}
	if properties.ModelPath != cfg.Model {
		return fmt.Errorf("port answered with a different model %q", properties.ModelPath)
	}
	if properties.Slots != cfg.EngineSlots() || properties.ContextPerSlot < cfg.ContextPerSlot {
		return fmt.Errorf("engine allocated %d slots of %d tokens, requested %d slots of %d",
			properties.Slots, properties.ContextPerSlot, cfg.EngineSlots(), cfg.ContextPerSlot)
	}
	e.properties = properties
	return nil
}

func serverArguments(cfg config.Engine, port int) []string {
	arguments := []string{
		"--model", cfg.Model,
		"--host", "127.0.0.1",
		"--port", strconv.Itoa(port),
		"--parallel", strconv.Itoa(cfg.EngineSlots()),
		"--gpu-layers", cfg.GPULayers,
		"--fit", "off",
		"--kv-unified",
		"--kv-unified-per-slot", strconv.Itoa(cfg.ContextPerSlot),
		"--cache-ram", strconv.Itoa(cfg.CacheRAMMB),
		"--cors-origins", "localhost",
		"--offline",
		"--no-ui",
		"--log-colors", "off",
	}
	if cfg.SlotDirectory != "" {
		arguments = append(arguments, "--slot-save-path", cfg.SlotDirectory)
	}
	return arguments
}

func engineEnvironment(inherited []string, key string) []string {
	environment := make([]string, 0, len(inherited)+1)
	for _, entry := range inherited {
		if !strings.HasPrefix(entry, "LLAMA_") {
			environment = append(environment, entry)
		}
	}
	return append(environment, "LLAMA_API_KEY="+key)
}

func freeLoopbackPort() (int, error) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("reserve engine port: %w", err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port, nil
}
