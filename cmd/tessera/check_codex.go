package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"time"
)

const codexWanted = 24_576

type outputItem struct {
	Type      string `json:"type"`
	CallID    string `json:"call_id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type respondedAnswer struct {
	streamedAnswer
	items []json.RawMessage
	ended string
}

func (c *checker) runCodex(ctx context.Context, model servedModel) error {
	question := map[string]any{"type": "message", "role": "user", "content": []any{map[string]any{
		"type": "input_text", "text": "Use the " + checkedTool + " tool to read " + checkedPath + ". Then tell me the code word in it."}}}
	asked, err := c.respond(ctx, model, []any{question})
	if err != nil {
		return fmt.Errorf("the first Responses request: %w", err)
	}
	c.pass("the Responses API answered, first output after %s", asked.first.Round(time.Millisecond))
	if problem := wrongCall(asked.streamedAnswer); problem != "" {
		c.fail("%s through the Responses API", problem)
		return nil
	}
	word := strings.ToLower(rand.Text()[:8])
	input := []any{question}
	for _, item := range asked.items {
		input = append(input, item)
	}
	for _, call := range asked.calls {
		input = append(input, map[string]any{"type": "function_call_output", "call_id": call.ID, "output": "The code word is " + word + "."})
	}
	followed, err := c.respond(ctx, model, input)
	if err != nil {
		return fmt.Errorf("the Responses follow-up: %w", err)
	}
	if !strings.Contains(strings.ToLower(followed.text), word) {
		c.fail("through the Responses API the model did not use what the tool returned")
		return nil
	}
	c.pass("a tool call and its result made a full trip through the Responses API")
	if followed.promptTokens > 0 {
		c.note("the Responses follow-up reused %d of %d prompt tokens", followed.cachedTokens, followed.promptTokens)
	}
	return nil
}

func (c *checker) respond(ctx context.Context, model servedModel, input []any) (respondedAnswer, error) {
	started := time.Now()
	response, err := c.send(ctx, http.MethodPost, "/v1/responses", map[string]any{
		"model": model.ID, "input": input, "temperature": 0, "stream": true, "store": false,
		"tools": []any{map[string]any{"type": "function", "name": checkedTool, "description": "Read a file and return its text",
			"parameters": map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}}, "required": []string{"path"}}}},
	})
	if err != nil {
		return respondedAnswer{}, err
	}
	defer response.Body.Close()
	return readResponseEvents(response.Body, started)
}

func readResponseEvents(stream io.Reader, started time.Time) (respondedAnswer, error) {
	var answer respondedAnswer
	lines := bufio.NewReader(io.LimitReader(stream, largestReply))
	for {
		line, err := lines.ReadString('\n')
		if err != nil {
			return answer, fmt.Errorf("the answer was cut off: %w", err)
		}
		data, isData := strings.CutPrefix(strings.TrimSpace(line), "data: ")
		if !isData {
			continue
		}
		var event struct {
			Type     string          `json:"type"`
			Delta    string          `json:"delta"`
			Item     json.RawMessage `json:"item"`
			Response struct {
				Status string `json:"status"`
				Error  *struct {
					Message string `json:"message"`
				} `json:"error"`
				Usage *struct {
					Input   int `json:"input_tokens"`
					Details struct {
						Cached int `json:"cached_tokens"`
					} `json:"input_tokens_details"`
				} `json:"usage"`
			} `json:"response"`
		}
		if err := json.Unmarshal([]byte(data), &event); err != nil {
			return answer, fmt.Errorf("the answer holds a damaged event: %w", err)
		}
		switch event.Type {
		case "response.output_text.delta", "response.reasoning_text.delta", "response.function_call_arguments.delta":
			if answer.first == 0 {
				answer.first = time.Since(started)
			}
			if event.Type == "response.output_text.delta" {
				answer.text += event.Delta
			}
		case "response.output_item.done":
			var item outputItem
			if err := json.Unmarshal(event.Item, &item); err != nil {
				return answer, fmt.Errorf("the answer holds a damaged item: %w", err)
			}
			answer.items = append(answer.items, event.Item)
			if item.Type == "function_call" {
				call := toolCall{ID: item.CallID, Type: "function"}
				call.Function.Name, call.Function.Arguments = item.Name, item.Arguments
				answer.calls = append(answer.calls, call)
			}
		case "response.failed":
			if event.Response.Error != nil {
				return answer, errors.New(event.Response.Error.Message)
			}
			return answer, errors.New("the response failed")
		case "response.completed", "response.incomplete":
			answer.ended, answer.finish = event.Type, event.Response.Status
			if usage := event.Response.Usage; usage != nil {
				answer.promptTokens, answer.cachedTokens = usage.Input, usage.Details.Cached
			}
			return answer, nil
		}
	}
}

func printCodex(w io.Writer, api string, model servedModel, catalog string) error {
	if catalog != "" {
		absolute, err := filepath.Abs(catalog)
		if err != nil {
			return err
		}
		catalog = fmt.Sprintf("model_catalog_json = %q\n", absolute)
	}
	_, err := fmt.Fprintf(w, `
Add this to ~/.codex/config.toml and set TESSERA_API_KEY to the API key:

model = %q
model_provider = "tessera"
model_context_window = %d
model_auto_compact_token_limit = %d
%s
[model_providers.tessera]
name = "Tessera"
base_url = %q
env_key = "TESSERA_API_KEY"
wire_api = "responses"
`, model.ID, model.Context, model.Context*9/10, catalog, api+"/v1")
	return err
}

func flagSet(flags *flag.FlagSet, name string) bool {
	set := false
	flags.Visit(func(given *flag.Flag) { set = set || given.Name == name })
	return set
}
