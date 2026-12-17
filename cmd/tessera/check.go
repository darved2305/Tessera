package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/darved2305/Tessera/internal/config"
)

const (
	checkedTool    = "read_file"
	checkedPath    = "notes.txt"
	largestReply   = 8 << 20
	openCodeWanted = 16_384
)

type servedModel struct {
	ID                 string `json:"id"`
	SHA256             string `json:"sha256"`
	Context            int    `json:"context_length"`
	MaxOutputTokens    int    `json:"max_output_tokens"`
	Workers            int    `json:"workers"`
	SavesConversations bool   `json:"saves_conversations"`
}

type toolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type streamedAnswer struct {
	text         string
	calls        []toolCall
	finish       string
	first        time.Duration
	promptTokens int
	cachedTokens int
}

type checker struct {
	api    string
	key    string
	client *http.Client
	out    io.Writer
	failed int
}

func (c *checker) pass(format string, values ...any) { c.say("ok", format, values...) }
func (c *checker) note(format string, values ...any) { c.say("note", format, values...) }
func (c *checker) fail(format string, values ...any) {
	c.failed++
	c.say("FAIL", format, values...)
}

func (c *checker) say(kind, format string, values ...any) {
	fmt.Fprintf(c.out, "%-5s %s\n", kind, strings.TrimSuffix(printable(fmt.Sprintf(format, values...)), "\n"))
}

func checkClient(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("check", &cfg, stderr)
	model := flags.String("model", "", "`name` of the model the coding tool will use, the only one by default")
	wanted := flags.Int("context", openCodeWanted, "context `tokens` the coding tool needs for one request")
	timeout := flags.Duration("timeout", 2*time.Minute, "longest wait for each answer")
	openCode := flags.Bool("opencode", false, "print settings for OpenCode when everything passes")
	codex := flags.Bool("codex", false, "also test the Responses API that Codex uses and print its settings when everything passes")
	catalog := flags.String("codex-catalog", "", "also write a Codex model catalog to this `file`, so Codex offers the model its edit tool")
	codexBinary := flags.String("codex-binary", "codex", "Codex `executable` used to write the catalog")
	flags.StringVar(&cfg.Batch.API, "api", cfg.Batch.API, "coordinator API `URL`")
	flags.StringVar(&cfg.Batch.APIKeyFile, "api-key-file", cfg.Batch.APIKeyFile, "API key `file`, the coordinator's own by default")
	if err := parseFlags(flags, &cfg, args); err != nil {
		return err
	}
	*codex = *codex || *catalog != ""
	if *codex && !flagSet(flags, "context") {
		*wanted = codexWanted
	}
	if *wanted < 1 || *timeout <= 0 {
		return errors.New("--context and --timeout must be positive")
	}
	address, err := url.Parse(cfg.Batch.API)
	if err != nil || address.Scheme != "http" && address.Scheme != "https" || address.Host == "" {
		return fmt.Errorf("--api must be a URL such as %s", config.Default().Batch.API)
	}
	key, err := readAPIKey(cfg.Batch.APIKeyFile)
	if err != nil {
		return err
	}
	c := &checker{api: strings.TrimSuffix(cfg.Batch.API, "/"), key: key, client: &http.Client{Timeout: *timeout}, out: stdout}
	chosen, err := c.run(ctx, *model, *wanted)
	if err == nil && *codex && c.failed == 0 {
		err = c.runCodex(ctx, chosen)
	}
	if err == nil && *catalog != "" && c.failed == 0 {
		err = c.writeCodexCatalog(ctx, *codexBinary, *catalog, chosen)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		c.fail("%v", err)
	}
	if c.failed > 0 {
		return fmt.Errorf("%s, a coding tool will not work well yet", plural(c.failed, "problem"))
	}
	fmt.Fprintln(stdout, "\nReady for a coding tool. This says nothing about how well the model codes.")
	if *openCode {
		if err := printOpenCode(stdout, c.api, chosen); err != nil {
			return err
		}
	}
	if *codex {
		return printCodex(stdout, c.api, chosen, *catalog)
	}
	return nil
}

func (c *checker) run(ctx context.Context, name string, wanted int) (servedModel, error) {
	chosen, err := c.findModel(ctx, name)
	if err != nil {
		return chosen, err
	}
	c.pass("%s is served by %s, file %.12s", chosen.ID, plural(chosen.Workers, "worker"), chosen.SHA256)
	if chosen.Context < wanted {
		c.fail("one request can hold %d tokens and the tool needs %d, start the worker with --context %d or more", chosen.Context, wanted, wanted)
	} else {
		c.pass("one request can hold %d tokens", chosen.Context)
	}
	if chosen.SavesConversations {
		c.note("workers keep recent conversations on their disks, use --save-conversations=false on the worker to stop that")
	}

	question := map[string]any{"role": "user", "content": "Use the " + checkedTool + " tool to read " + checkedPath + ". Then tell me the code word in it."}
	asked, err := c.ask(ctx, chosen, []any{question})
	if err != nil {
		return chosen, fmt.Errorf("the first request: %w", err)
	}
	c.pass("the first answer began after %s", asked.first.Round(time.Millisecond))
	if problem := wrongCall(asked); problem != "" {
		c.fail("%s, choose a model made for tool use", problem)
		return chosen, nil
	}
	c.pass("the model called a tool with the right arguments")

	word := strings.ToLower(rand.Text()[:8])
	var history []any
	history = append(history, question, map[string]any{"role": "assistant", "content": asked.text, "tool_calls": asked.calls})
	for _, call := range asked.calls {
		history = append(history, map[string]any{"role": "tool", "tool_call_id": call.ID, "content": "The code word is " + word + "."})
	}
	followed, err := c.ask(ctx, chosen, history)
	if err != nil {
		return chosen, fmt.Errorf("the follow-up: %w", err)
	}
	if !strings.Contains(strings.ToLower(followed.text), word) {
		c.fail("the model did not use what the tool returned, choose a model made for tool use")
		return chosen, nil
	}
	c.pass("it used the tool's result, and the follow-up began after %s", followed.first.Round(time.Millisecond))
	if followed.promptTokens > 0 {
		c.note("the follow-up reused %d of %d prompt tokens", followed.cachedTokens, followed.promptTokens)
	}
	return chosen, nil
}

func (c *checker) findModel(ctx context.Context, name string) (servedModel, error) {
	response, err := c.send(ctx, http.MethodGet, "/v1/models", nil)
	if err != nil {
		return servedModel{}, err
	}
	defer response.Body.Close()
	var list struct {
		Data []servedModel `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, largestReply)).Decode(&list); err != nil {
		return servedModel{}, fmt.Errorf("%s is not a Tessera API: %w", c.api, err)
	}
	c.pass("%s answers and accepts the key", c.api)
	var found []servedModel
	var names []string
	for _, model := range list.Data {
		names = append(names, model.ID)
		if name == "" || model.ID == name || model.SHA256 == name {
			found = append(found, model)
		}
	}
	switch {
	case len(names) == 0:
		return servedModel{}, errors.New("no worker serves a model, start one with tessera join")
	case len(found) == 0:
		return servedModel{}, fmt.Errorf("no worker serves %s, only %s", name, strings.Join(names, ", "))
	case len(found) > 1 && name == "":
		return servedModel{}, fmt.Errorf("choose one with --model: %s", strings.Join(names, ", "))
	case len(found) > 1:
		return servedModel{}, fmt.Errorf("workers serve different files named %s, give them different names or approve only one", name)
	}
	return found[0], nil
}

func wrongCall(answer streamedAnswer) string {
	if len(answer.calls) == 0 {
		return fmt.Sprintf("the model answered in text instead of calling a tool (it stopped because of %q)", answer.finish)
	}
	for _, call := range answer.calls {
		var arguments struct {
			Path string `json:"path"`
		}
		switch {
		case call.Function.Name != checkedTool:
			return fmt.Sprintf("the model called %q, which does not exist", call.Function.Name)
		case json.Unmarshal([]byte(call.Function.Arguments), &arguments) != nil:
			return "the model wrote tool arguments that are not JSON"
		case !strings.Contains(arguments.Path, checkedPath):
			return fmt.Sprintf("the model asked for the file %q instead of %s", arguments.Path, checkedPath)
		}
	}
	return ""
}

func (c *checker) ask(ctx context.Context, model servedModel, messages []any) (streamedAnswer, error) {
	started := time.Now()
	response, err := c.send(ctx, http.MethodPost, "/v1/chat/completions", map[string]any{
		"model": model.ID, "messages": messages, "temperature": 0, "stream": true, "stream_options": map[string]any{"include_usage": true},
		"tools": []any{map[string]any{"type": "function", "function": map[string]any{
			"name": checkedTool, "description": "Read a file and return its text",
			"parameters": map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}}, "required": []string{"path"}},
		}}},
	})
	if err != nil {
		return streamedAnswer{}, err
	}
	defer response.Body.Close()
	return readAnswer(response.Body, started)
}

func readAnswer(stream io.Reader, started time.Time) (streamedAnswer, error) {
	var answer streamedAnswer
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
		if data == "[DONE]" {
			return answer, nil
		}
		var event struct {
			Error *struct {
				Message string `json:"message"`
			} `json:"error"`
			Choices []struct {
				Delta struct {
					Content   string `json:"content"`
					Reasoning string `json:"reasoning_content"`
					Calls     []struct {
						toolCall
						Index int `json:"index"`
					} `json:"tool_calls"`
				} `json:"delta"`
				Finish string `json:"finish_reason"`
			} `json:"choices"`
			Usage *struct {
				Prompt  int `json:"prompt_tokens"`
				Details struct {
					Cached int `json:"cached_tokens"`
				} `json:"prompt_tokens_details"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(data), &event); err != nil {
			return answer, fmt.Errorf("the answer holds a damaged event: %w", err)
		}
		if event.Error != nil {
			return answer, errors.New(event.Error.Message)
		}
		if event.Usage != nil {
			answer.promptTokens, answer.cachedTokens = event.Usage.Prompt, event.Usage.Details.Cached
		}
		for _, choice := range event.Choices {
			delta := choice.Delta
			if answer.first == 0 && (delta.Content != "" || delta.Reasoning != "" || len(delta.Calls) > 0) {
				answer.first = time.Since(started)
			}
			answer.text += delta.Content
			if choice.Finish != "" {
				answer.finish = choice.Finish
			}
			for _, piece := range delta.Calls {
				if piece.Index < 0 || piece.Index > len(answer.calls) {
					return answer, fmt.Errorf("tool call %d arrived out of order", piece.Index)
				}
				if piece.Index == len(answer.calls) {
					answer.calls = append(answer.calls, toolCall{Type: "function"})
				}
				call := &answer.calls[piece.Index]
				call.ID += piece.ID
				call.Function.Name += piece.Function.Name
				call.Function.Arguments += piece.Function.Arguments
			}
		}
	}
}

func (c *checker) send(ctx context.Context, method, path string, body any) (*http.Response, error) {
	var content io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		content = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.api+path, content)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+c.key)
	request.Header.Set("Content-Type", "application/json")
	response, err := c.client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("cannot reach %s: %w", c.api, err)
	}
	if response.StatusCode == http.StatusOK {
		return response, nil
	}
	defer response.Body.Close()
	var failure struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.NewDecoder(io.LimitReader(response.Body, largestReply)).Decode(&failure) != nil || failure.Error.Message == "" {
		return nil, fmt.Errorf("%s answered %s", c.api, response.Status)
	}
	return nil, errors.New(failure.Error.Message)
}

func printOpenCode(w io.Writer, api string, model servedModel) error {
	settings, err := json.MarshalIndent(map[string]any{
		"$schema": "https://opencode.ai/config.json",
		"provider": map[string]any{"tessera": map[string]any{
			"npm": "@ai-sdk/openai-compatible", "name": "Tessera",
			"options": map[string]any{"baseURL": api + "/v1", "apiKey": "{env:TESSERA_API_KEY}"},
			"models": map[string]any{model.ID: map[string]any{
				"limit": map[string]any{"context": model.Context, "output": min(model.MaxOutputTokens, model.Context/2)},
			}},
		}},
		"model": "tessera/" + model.ID, "small_model": "tessera/" + model.ID,
	}, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "\nSave this as opencode.json in your project and set TESSERA_API_KEY to the API key:\n\n%s\n", settings)
	return err
}
