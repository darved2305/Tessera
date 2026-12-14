package replay

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"time"
)

type Target struct {
	Name    string `json:"name"`
	URL     string `json:"url"`
	Model   string `json:"model"`
	KeyFile string `json:"key_file,omitempty"`
	Key     string `json:"-"`

	Break []string `json:"break,omitempty"`
	Mend  []string `json:"mend,omitempty"`

	BrokenWorker string `json:"broken_worker,omitempty"`
}

type Outage struct {
	After time.Duration
	For   time.Duration
}

type Broken struct {
	Block     int     `json:"block"`
	Target    string  `json:"target"`
	Worker    string  `json:"worker"`
	BreakMS   float64 `json:"break_ms"`
	BrokenMS  float64 `json:"broken_ms"`
	MendMS    float64 `json:"mend_ms"`
	MendedMS  float64 `json:"mended_ms"`
	LastEndMS float64 `json:"last_end_ms"`
}

const (
	Completed   = "completed"
	Refused     = "refused"
	Interrupted = "interrupted"
	Unreachable = "unreachable"
)

type Record struct {
	Block           int     `json:"block"`
	Target          string  `json:"target"`
	ID              string  `json:"id"`
	End             string  `json:"end"`
	Status          int     `json:"status,omitempty"`
	Error           string  `json:"error,omitempty"`
	LateMS          float64 `json:"late_ms"`
	SentMS          float64 `json:"sent_ms"`
	FirstTextMS     float64 `json:"first_text_ms,omitempty"`
	LongestGapMS    float64 `json:"longest_gap_ms,omitempty"`
	TotalMS         float64 `json:"total_ms"`
	PromptTokens    int     `json:"prompt_tokens,omitempty"`
	CachedTokens    int     `json:"cached_tokens,omitempty"`
	GeneratedTokens int     `json:"generated_tokens,omitempty"`
	Worker          string  `json:"worker,omitempty"`
}

func Run(ctx context.Context, client *http.Client, target Target, block int, turns []Turn, record func(Record) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	number, err := rand.Int(rand.Reader, big.NewInt(1e12))
	if err != nil {
		return err
	}
	opening := fmt.Sprintf("%012d ", number)

	var order []string
	sessions := map[string][]Turn{}
	for _, turn := range turns {
		if sessions[turn.Session] == nil {
			order = append(order, turn.Session)
		}
		sessions[turn.Session] = append(sessions[turn.Session], turn)
	}
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		started = time.Now()
	)
	for _, name := range order {
		wg.Go(func() {
			due := started.Add(time.Duration(sessions[name][0].AtMS) * time.Millisecond)
			for _, turn := range sessions[name] {
				due = due.Add(time.Duration(turn.PauseMS) * time.Millisecond)
				select {
				case <-time.After(time.Until(due)):
				case <-ctx.Done():
					return
				}
				late, sent := time.Since(due), time.Since(started)
				got := ask(ctx, client, target, opening, turn)
				due = time.Now()
				if ctx.Err() != nil {
					return
				}
				got.Block, got.Target, got.ID, got.LateMS, got.SentMS = block, target.Name, turn.ID, milliseconds(late), milliseconds(sent)
				mu.Lock()
				if err := record(got); err != nil {
					cancel(err)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

func RunBroken(ctx context.Context, client *http.Client, target Target, block int, turns []Turn, outage Outage, record func(Record) error) (Broken, error) {
	if len(target.Break) == 0 || len(target.Mend) == 0 || target.BrokenWorker == "" || outage.After < 0 || outage.For <= 0 {
		return Broken{}, fmt.Errorf("%s needs a break command, a mend command, the name of the broken worker and an outage that lasts", target.Name)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	broken := Broken{Block: block, Target: target.Name, Worker: target.BrokenWorker}
	started := time.Now()
	since := func() float64 { return milliseconds(time.Since(started)) }
	var wg sync.WaitGroup
	var mendErr error
	wg.Go(func() {
		if !sleep(ctx, outage.After) {
			return
		}
		broken.BreakMS = since()
		err := command(context.WithoutCancel(ctx), target.Break)
		broken.BrokenMS = since()
		if err != nil {
			cancel(fmt.Errorf("break %s: %w", target.Name, err))
		}
		sleep(ctx, outage.For)
		broken.MendMS = since()
		if err := command(context.WithoutCancel(ctx), target.Mend); err != nil {
			mendErr = fmt.Errorf("mend %s: %w", target.Name, err)
			cancel(mendErr)
		}
		broken.MendedMS = since()
	})
	err := Run(ctx, client, target, block, turns, record)
	broken.LastEndMS = since()
	if err != nil {
		cancel(err)
	}
	wg.Wait()
	err = context.Cause(ctx)
	if mendErr != nil && !errors.Is(err, mendErr) {
		err = errors.Join(err, mendErr)
	}
	if err == nil && broken.LastEndMS <= broken.BreakMS {
		err = fmt.Errorf("%s had answered everything before it was broken", target.Name)
	}
	return broken, err
}

func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-ctx.Done():
		return false
	}
}

func command(ctx context.Context, words []string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	run := exec.CommandContext(ctx, words[0], words[1:]...)
	run.WaitDelay = time.Second
	output, err := run.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w: %s", err, bytes.TrimSpace(output))
	}
	return nil
}

func ask(ctx context.Context, client *http.Client, target Target, opening string, turn Turn) Record {
	got := Record{End: Unreachable}
	messages := append([]Message(nil), turn.Messages...)
	messages[0].Content = opening + messages[0].Content
	body, err := json.Marshal(map[string]any{
		"model": target.Model, "messages": messages, "max_tokens": turn.MaxTokens, "temperature": 0,
		"stream": true, "stream_options": map[string]any{"include_usage": true},
	})
	if err != nil {
		got.Error = err.Error()
		return got
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(target.URL, "/")+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		got.Error = err.Error()
		return got
	}
	request.Header.Set("Content-Type", "application/json")
	if target.Key != "" {
		request.Header.Set("Authorization", "Bearer "+target.Key)
	}
	sent := time.Now()
	response, err := client.Do(request)
	if err != nil {
		got.Error = err.Error()
		got.TotalMS = milliseconds(time.Since(sent))
		return got
	}
	defer response.Body.Close()
	got.Status = response.StatusCode
	got.Worker = response.Header.Get("Tessera-Worker") + response.Header.Get("X-Olla-Endpoint")
	if response.StatusCode != http.StatusOK {
		detail, _ := io.ReadAll(io.LimitReader(response.Body, 500))
		got.End, got.Error = Refused, string(detail)
	} else if err := got.read(response.Body, sent); err != nil {
		got.End, got.Error = Interrupted, err.Error()
	} else {
		got.End = Completed
	}
	got.TotalMS = milliseconds(time.Since(sent))
	return got
}

func (r *Record) read(stream io.Reader, sent time.Time) error {
	var last time.Time
	finished := false
	lines := bufio.NewReader(stream)
	for {
		line, err := lines.ReadString('\n')
		if err != nil {
			return fmt.Errorf("the stream ended early: %w", err)
		}
		data, isData := strings.CutPrefix(strings.TrimSpace(line), "data:")
		if !isData {
			continue
		}
		data = strings.TrimSpace(data)
		if data == "[DONE]" {
			if !finished {
				return errors.New("the stream was done without a finish reason")
			}
			return nil
		}
		var event struct {
			Error   json.RawMessage `json:"error"`
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
				FinishReason string `json:"finish_reason"`
			} `json:"choices"`
			Usage *struct {
				Prompt    int `json:"prompt_tokens"`
				Generated int `json:"completion_tokens"`
				Details   struct {
					Cached int `json:"cached_tokens"`
				} `json:"prompt_tokens_details"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(data), &event); err != nil {
			return fmt.Errorf("a damaged event: %w", err)
		}
		if len(event.Error) > 0 && string(event.Error) != "null" {
			return fmt.Errorf("the server reported %s", event.Error)
		}
		if event.Usage != nil {
			r.PromptTokens, r.GeneratedTokens, r.CachedTokens = event.Usage.Prompt, event.Usage.Generated, event.Usage.Details.Cached
		}
		for _, choice := range event.Choices {
			finished = finished || choice.FinishReason != ""
			if choice.Delta.Content == "" || last.IsZero() && strings.TrimSpace(choice.Delta.Content) == "" {
				continue
			}
			now := time.Now()
			if last.IsZero() {
				r.FirstTextMS = milliseconds(now.Sub(sent))
			} else {
				r.LongestGapMS = max(r.LongestGapMS, milliseconds(now.Sub(last)))
			}
			last = now
		}
	}
}

func milliseconds(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}
