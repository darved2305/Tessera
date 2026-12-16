package engine

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	maxResponseBytes = 8 << 20
	maxEventBytes    = 1 << 20
)

var ErrIncompleteStream = errors.New("inference stream ended before completion")

type Client struct {
	address string
	key     string
	timeout time.Duration
	http    *http.Client
}

type Properties struct {
	Build          string
	ModelPath      string
	Quantization   string
	Slots          int
	ContextPerSlot int
}

type StatusError struct {
	Status  int
	Message string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("inference engine returned status %d: %s", e.Status, e.Message)
}

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type ChatRequest struct {
	Reasoning   func(string) error
	Slot        *int
	Messages    []Message
	MaxTokens   int
	Temperature float64
	Background  bool
}

type CompletionRequest struct {
	Prompt      []int
	MaxTokens   int
	ReusePrefix bool
}

type Timings struct {
	CachedPromptTokens    int     `json:"cache_n"`
	ProcessedPromptTokens int     `json:"prompt_n"`
	PromptMS              float64 `json:"prompt_ms"`
	PromptPerSecond       float64 `json:"prompt_per_second"`
	GeneratedTokens       int     `json:"predicted_n"`
	GenerationMS          float64 `json:"predicted_ms"`
	GenerationPerSecond   float64 `json:"predicted_per_second"`
}

type Result struct {
	FinishReason     string
	Timings          Timings
	TextChunks       int
	MatchingTokens   *int
	FirstVisibleText *time.Duration
	Elapsed          time.Duration
}

func newClient(address, key string, timeout time.Duration) *Client {
	return &Client{
		address: address,
		key:     key,
		timeout: timeout,
		http: &http.Client{Transport: &http.Transport{
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     30 * time.Second,
		}},
	}
}

func (c *Client) Ready(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.address+"/health", nil)
	if err != nil {
		return false, err
	}
	response, err := c.http.Do(request)
	if err != nil {
		return false, nil
	}
	defer response.Body.Close()
	io.Copy(io.Discard, io.LimitReader(response.Body, maxEventBytes))
	switch response.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusServiceUnavailable:
		return false, nil
	default:
		return false, &StatusError{Status: response.StatusCode, Message: "unexpected health response"}
	}
}

func (c *Client) Properties(ctx context.Context) (Properties, error) {
	var body struct {
		Build        string `json:"build_info"`
		ModelPath    string `json:"model_path"`
		Quantization string `json:"model_ftype"`
		Slots        int    `json:"total_slots"`
		Settings     struct {
			Context int `json:"n_ctx"`
		} `json:"default_generation_settings"`
	}
	if err := c.call(ctx, http.MethodGet, "/props", nil, &body); err != nil {
		return Properties{}, fmt.Errorf("read engine properties: %w", err)
	}
	return Properties{
		Build:          body.Build,
		ModelPath:      body.ModelPath,
		Quantization:   body.Quantization,
		Slots:          body.Slots,
		ContextPerSlot: body.Settings.Context,
	}, nil
}

func (c *Client) BusySlots(ctx context.Context) (int, error) {
	var slots []struct {
		Processing bool `json:"is_processing"`
	}
	if err := c.call(ctx, http.MethodGet, "/slots", nil, &slots); err != nil {
		return 0, fmt.Errorf("read engine slots: %w", err)
	}
	busy := 0
	for _, slot := range slots {
		if slot.Processing {
			busy++
		}
	}
	return busy, nil
}

func (c *Client) Tokenize(ctx context.Context, text string) ([]int, error) {
	var body struct {
		Tokens []int `json:"tokens"`
	}
	if err := c.call(ctx, http.MethodPost, "/tokenize", map[string]any{"content": text}, &body); err != nil {
		return nil, fmt.Errorf("tokenize text: %w", err)
	}
	return body.Tokens, nil
}

func (c *Client) MatchingTokens(ctx context.Context, earlier, current map[string]any) (int, error) {
	var prompts [2][]int
	for i, body := range []map[string]any{earlier, current} {
		var rendered struct {
			Prompt string `json:"prompt"`
		}
		if err := c.call(ctx, http.MethodPost, "/apply-template", body, &rendered); err != nil {
			return 0, fmt.Errorf("render prompt: %w", err)
		}
		tokens, err := c.Tokenize(ctx, rendered.Prompt)
		if err != nil {
			return 0, err
		}
		prompts[i] = tokens
	}
	matching := 0
	for matching < min(len(prompts[0]), len(prompts[1])) && prompts[0][matching] == prompts[1][matching] {
		matching++
	}
	return matching, nil
}

func (c *Client) Chat(ctx context.Context, request ChatRequest, emit func(string) error) (Result, error) {
	body := map[string]any{
		"messages":       request.Messages,
		"max_tokens":     request.MaxTokens,
		"temperature":    request.Temperature,
		"stream":         true,
		"stream_options": map[string]any{"include_usage": true},
	}
	if request.Slot != nil {
		body["id_slot"] = *request.Slot
	}
	result, err := c.stream(ctx, "/v1/chat/completions", body, func(data []byte) (event, error) {
		decoded, err := decodeChatEvent(data)
		if err == nil && decoded.reasoning != "" && request.Reasoning != nil {
			err = request.Reasoning(decoded.reasoning)
		}
		return decoded, err
	}, emit)
	if err != nil {
		return result, fmt.Errorf("chat completion: %w", err)
	}
	return result, nil
}

func (c *Client) Complete(ctx context.Context, request CompletionRequest, emit func(string) error) (Result, error) {
	result, err := c.stream(ctx, "/completion", map[string]any{
		"prompt":       request.Prompt,
		"n_predict":    request.MaxTokens,
		"cache_prompt": request.ReusePrefix,
		"ignore_eos":   true,
		"temperature":  0,
		"stream":       true,
	}, decodeCompletionEvent, emit)
	if err != nil {
		return result, fmt.Errorf("token completion: %w", err)
	}
	return result, nil
}

func (c *Client) SaveSlot(ctx context.Context, slot int, file string) error {
	return c.transferSlot(ctx, slot, "save", file)
}

func (c *Client) RestoreSlot(ctx context.Context, slot int, file string) error {
	return c.transferSlot(ctx, slot, "restore", file)
}

func (c *Client) transferSlot(ctx context.Context, slot int, action, file string) error {
	response, err := c.send(ctx, http.MethodPost, fmt.Sprintf("/slots/%d?action=%s", slot, action), map[string]any{"filename": file})
	if err != nil {
		return fmt.Errorf("%s engine slot %d: %w", action, slot, err)
	}
	defer response.Body.Close()
	_, err = io.Copy(io.Discard, io.LimitReader(response.Body, maxResponseBytes))
	return err
}

func (c *Client) call(ctx context.Context, method, path string, input, output any) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	response, err := c.send(ctx, method, path, input)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	return json.NewDecoder(io.LimitReader(response.Body, maxResponseBytes)).Decode(output)
}

func (c *Client) send(ctx context.Context, method, path string, input any) (*http.Response, error) {
	var body io.Reader
	if input != nil {
		encoded, err := json.Marshal(input)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.address+path, body)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+c.key)
	request.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != http.StatusOK {
		defer response.Body.Close()
		return nil, decodeStatusError(response)
	}
	return response, nil
}

func decodeStatusError(response *http.Response) error {
	var body struct {
		Error engineError `json:"error"`
	}
	failure := &StatusError{Status: response.StatusCode, Message: http.StatusText(response.StatusCode)}
	decoder := json.NewDecoder(io.LimitReader(response.Body, maxEventBytes))
	if decoder.Decode(&body) == nil && body.Error.Message != "" {
		failure.Message = body.Error.Message
	}
	return failure
}

type engineError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type event struct {
	reasoning string
	finish    string
	text      string
	timings   *Timings
	last      bool
}

func (c *Client) stream(ctx context.Context, path string, input any, decode func([]byte) (event, error), emit func(string) error) (Result, error) {
	var result Result
	started := time.Now()
	response, err := c.send(ctx, http.MethodPost, path, input)
	if err != nil {
		return result, err
	}
	defer response.Body.Close()

	scanner := bufio.NewScanner(response.Body)
	scanner.Buffer(make([]byte, 0, 64<<10), maxEventBytes)
	for scanner.Scan() {
		data, isData := strings.CutPrefix(scanner.Text(), "data:")
		if !isData {
			continue
		}
		current, err := decodeEvent([]byte(strings.TrimSpace(data)), decode)
		if err != nil {
			return result, err
		}
		if current.finish != "" {
			result.FinishReason = current.finish
		}
		if current.timings != nil {
			result.Timings = *current.timings
		}
		if current.text != "" {
			if result.FirstVisibleText == nil {
				elapsed := time.Since(started)
				result.FirstVisibleText = &elapsed
			}
			result.TextChunks++
			if err := emit(current.text); err != nil {
				return result, fmt.Errorf("deliver output: %w", err)
			}
		}
		if current.last {
			result.Elapsed = time.Since(started)
			io.Copy(io.Discard, io.LimitReader(response.Body, maxEventBytes))
			return result, nil
		}
	}
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	if err := scanner.Err(); err != nil {
		return result, fmt.Errorf("%w: %w", ErrIncompleteStream, err)
	}
	return result, ErrIncompleteStream
}

func decodeEvent(data []byte, decode func([]byte) (event, error)) (event, error) {
	if string(data) == "[DONE]" {
		return event{last: true}, nil
	}
	var failure struct {
		Error *engineError `json:"error"`
	}
	if err := json.Unmarshal(data, &failure); err != nil {
		return event{}, fmt.Errorf("decode stream event: %w", err)
	}
	if failure.Error != nil {
		return event{}, &StatusError{Status: failure.Error.Code, Message: failure.Error.Message}
	}
	return decode(data)
}

func decodeChatEvent(data []byte) (event, error) {
	var body struct {
		Choices []struct {
			Delta struct {
				Content   string `json:"content"`
				Reasoning string `json:"reasoning_content"`
			} `json:"delta"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Timings *Timings `json:"timings"`
	}
	if err := json.Unmarshal(data, &body); err != nil {
		return event{}, fmt.Errorf("decode chat event: %w", err)
	}
	decoded := event{timings: body.Timings}
	if len(body.Choices) > 0 {
		decoded.text = body.Choices[0].Delta.Content
		decoded.reasoning = body.Choices[0].Delta.Reasoning
		decoded.finish = body.Choices[0].FinishReason
	}
	return decoded, nil
}

func decodeCompletionEvent(data []byte) (event, error) {
	var body struct {
		Content string   `json:"content"`
		Stop    bool     `json:"stop"`
		Timings *Timings `json:"timings"`
	}
	if err := json.Unmarshal(data, &body); err != nil {
		return event{}, fmt.Errorf("decode completion event: %w", err)
	}
	return event{text: body.Content, timings: body.Timings, last: body.Stop}, nil
}
