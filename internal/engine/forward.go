package engine

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"time"
)

const (
	ChatPath        = "/v1/chat/completions"
	MessagesPath    = "/v1/messages"
	CountTokensPath = "/v1/messages/count_tokens"
)

type ForwardRequest struct {
	Path string
	Body map[string]any
	Slot *int

	Background bool
}

type ForwardEvent struct {
	Data    []byte
	Visible bool
}

type forwardedEvent struct {
	Type    string       `json:"type"`
	Error   *engineError `json:"error"`
	Timings *Timings     `json:"timings"`
	Choices []struct {
		Delta struct {
			Content   string            `json:"content"`
			Reasoning string            `json:"reasoning_content"`
			ToolCalls []json.RawMessage `json:"tool_calls"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Delta struct {
		StopReason string `json:"stop_reason"`
	} `json:"delta"`
	ContentBlock struct {
		Type string `json:"type"`
	} `json:"content_block"`
	StopReason string `json:"stop_reason"`
}

func (e forwardedEvent) visible() bool {
	if e.Type == "content_block_delta" || e.Type == "content_block_start" && e.ContentBlock.Type == "tool_use" {
		return true
	}
	for _, choice := range e.Choices {
		if choice.Delta.Content != "" || choice.Delta.Reasoning != "" || len(choice.Delta.ToolCalls) > 0 {
			return true
		}
	}
	return false
}

func (e forwardedEvent) finish() string {
	if e.Delta.StopReason != "" {
		return e.Delta.StopReason
	}
	for _, choice := range e.Choices {
		if choice.FinishReason != "" {
			return choice.FinishReason
		}
	}
	return e.StopReason
}

func (c *Client) Forward(ctx context.Context, request ForwardRequest, emit func(ForwardEvent) error) (Result, error) {
	body := maps.Clone(request.Body)
	if request.Slot != nil {
		body["id_slot"] = *request.Slot
	}
	started := time.Now()
	response, err := c.send(ctx, http.MethodPost, request.Path, body)
	if err != nil {
		return Result{}, fmt.Errorf("forward request: %w", err)
	}
	defer response.Body.Close()
	var result Result
	if body["stream"] != true {
		err = forwardWhole(response.Body, &result, emit)
	} else {
		err = forwardStream(response.Body, started, &result, emit)
	}
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	result.Elapsed = time.Since(started)
	return result, err
}

func forwardWhole(body io.Reader, result *Result, emit func(ForwardEvent) error) error {
	data, err := io.ReadAll(io.LimitReader(body, maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("%w: %w", ErrIncompleteStream, err)
	}
	if len(data) > maxResponseBytes {
		return fmt.Errorf("engine response is larger than %d bytes", maxResponseBytes)
	}
	if _, err := result.note(data); err != nil {
		return err
	}
	return emit(ForwardEvent{Data: data, Visible: true})
}

func forwardStream(body io.Reader, started time.Time, result *Result, emit func(ForwardEvent) error) error {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64<<10), maxEventBytes)
	for scanner.Scan() {
		text, isData := strings.CutPrefix(scanner.Text(), "data:")
		if !isData {
			continue
		}
		text = strings.TrimSpace(text)
		if text == "[DONE]" {
			io.Copy(io.Discard, io.LimitReader(body, maxEventBytes))
			return nil
		}
		current, err := result.note([]byte(text))
		if err != nil {
			return err
		}
		event := ForwardEvent{Data: []byte(text), Visible: current.visible()}
		if event.Visible && result.FirstVisibleText == nil {
			elapsed := time.Since(started)
			result.FirstVisibleText = &elapsed
		}
		if err := emit(event); err != nil {
			return fmt.Errorf("deliver output: %w", err)
		}
		if current.Type == "message_stop" {
			io.Copy(io.Discard, io.LimitReader(body, maxEventBytes))
			return nil
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrIncompleteStream, err)
	}
	return ErrIncompleteStream
}

func (r *Result) note(data []byte) (forwardedEvent, error) {
	var current forwardedEvent
	if err := json.Unmarshal(data, &current); err != nil {
		return current, fmt.Errorf("decode engine event: %w", err)
	}
	if current.Error != nil {
		return current, &StatusError{Status: current.Error.Code, Message: current.Error.Message}
	}
	if current.Timings != nil {
		r.Timings = *current.Timings
	}
	if reason := current.finish(); reason != "" {
		r.FinishReason = reason
	}
	return current, nil
}
