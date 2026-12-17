package engine

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	ResponsesPath   = "/v1/responses"
)

var responseEnds = map[string]bool{"response.completed": true, "response.incomplete": true, "response.failed": true}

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
	Delta        json.RawMessage `json:"delta"`
	ContentBlock struct {
		Type string `json:"type"`
	} `json:"content_block"`
	StopReason string `json:"stop_reason"`
	Item       struct {
		Type string `json:"type"`
	} `json:"item"`
	Response struct {
		Status string `json:"status"`
		Error  *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	} `json:"response"`
}

func (e forwardedEvent) visible() bool {
	switch e.Type {
	case "content_block_delta", "response.output_text.delta", "response.reasoning_text.delta",
		"response.reasoning_summary_text.delta", "response.function_call_arguments.delta":
		return true
	case "content_block_start":
		return e.ContentBlock.Type == "tool_use"
	case "response.output_item.added":
		return e.Item.Type == "function_call"
	}
	for _, choice := range e.Choices {
		if choice.Delta.Content != "" || choice.Delta.Reasoning != "" || len(choice.Delta.ToolCalls) > 0 {
			return true
		}
	}
	return false
}

func (e forwardedEvent) finish() string {
	var delta struct {
		StopReason string `json:"stop_reason"`
	}
	if bytes.HasPrefix(e.Delta, []byte("{")) && json.Unmarshal(e.Delta, &delta) == nil && delta.StopReason != "" {
		return delta.StopReason
	}
	if responseEnds[e.Type] {
		return e.Response.Status
	}
	for _, choice := range e.Choices {
		if choice.FinishReason != "" {
			return choice.FinishReason
		}
	}
	return e.StopReason
}

func (c *Client) Answers(ctx context.Context, path string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	response, err := c.send(ctx, http.MethodPost, path, map[string]any{})
	if err == nil {
		response.Body.Close()
		return true, nil
	}
	if refused, ok := errors.AsType[*StatusError](err); ok {
		return refused.Status != http.StatusNotFound && refused.Status != http.StatusMethodNotAllowed, nil
	}
	return false, fmt.Errorf("check engine route %s: %w", path, err)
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
		if current.Type == "response.failed" {
			return responseFailure(current)
		}
		event := ForwardEvent{Data: []byte(text), Visible: current.visible()}
		if event.Visible && result.FirstVisibleText == nil {
			elapsed := time.Since(started)
			result.FirstVisibleText = &elapsed
		}
		if err := emit(event); err != nil {
			return fmt.Errorf("deliver output: %w", err)
		}
		if current.Type == "message_stop" || responseEnds[current.Type] {
			io.Copy(io.Discard, io.LimitReader(body, maxEventBytes))
			return nil
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrIncompleteStream, err)
	}
	return ErrIncompleteStream
}

func responseFailure(current forwardedEvent) error {
	message := "the engine could not finish the response"
	if current.Response.Error != nil && current.Response.Error.Message != "" {
		message = current.Response.Error.Message
	}
	return &StatusError{Status: http.StatusBadGateway, Message: message}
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
