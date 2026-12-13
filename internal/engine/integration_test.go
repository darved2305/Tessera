package engine

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/darved2305/Tessera/internal/config"
)

func TestRealInference(t *testing.T) {
	model := os.Getenv("TESSERA_TEST_MODEL")
	if model == "" {
		t.Skip("set TESSERA_TEST_MODEL to a GGUF file to run real inference")
	}
	cfg := config.Default().Engine
	cfg.Model = model
	e, err := Start(t.Context(), cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Stop)
	client := e.Client()

	t.Run("chat", func(t *testing.T) {
		var text strings.Builder
		result, err := client.Chat(t.Context(), ChatRequest{
			Messages:  []Message{{Role: "user", Content: "What is the capital of France? Answer in one word."}},
			MaxTokens: 16,
		}, func(chunk string) error {
			text.WriteString(chunk)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(text.String(), "Paris") || result.Timings.GeneratedTokens == 0 {
			t.Fatalf("unexpected answer %q with %+v", text.String(), result)
		}
	})

	t.Run("exact token counts", func(t *testing.T) {
		tokens, err := client.Tokenize(t.Context(), strings.Repeat("measure the prompt ", 64))
		if err != nil {
			t.Fatal(err)
		}
		result, err := client.Complete(t.Context(), CompletionRequest{Prompt: tokens[:100], MaxTokens: 8}, func(string) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if result.Timings.ProcessedPromptTokens != 100 || result.Timings.GeneratedTokens != 8 {
			t.Fatalf("unexpected token counts: %+v", result.Timings)
		}
	})

	t.Run("cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := client.Complete(ctx, CompletionRequest{Prompt: []int{9707}, MaxTokens: 4000}, func(string) error {
			cancel()
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want cancellation", err)
		}
		eventually(t, "the engine releases the slot", func() bool {
			busy, err := client.BusySlots(t.Context())
			return err == nil && busy == 0
		})
	})

	t.Run("context overflow", func(t *testing.T) {
		_, err := client.Complete(t.Context(), CompletionRequest{Prompt: make([]int, cfg.ContextPerSlot+1), MaxTokens: 1}, func(string) error { return nil })
		if failure, ok := errors.AsType[*StatusError](err); !ok || failure.Status != 400 {
			t.Fatalf("got %v, want a rejected request", err)
		}
	})

	e.Stop()
	if !processGone(e.PID()) {
		t.Fatal("the inference process survived Stop")
	}
}
