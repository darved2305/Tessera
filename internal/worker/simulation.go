package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/engine"
)

const simulatedModel = "simulated"

type Simulation struct {
	PromptTokensPerSecond     float64
	GenerationTokensPerSecond float64
}

func simulatedModelInfo() *tesserav1.Model {
	digest := sha256.Sum256([]byte(simulatedModel))
	return &tesserav1.Model{Name: simulatedModel, Sha256: hex.EncodeToString(digest[:])}
}

func (s Simulation) Chat(ctx context.Context, request engine.ChatRequest, emit func(string) error) (engine.Result, error) {
	started := time.Now()
	promptTokens := 0
	for _, message := range request.Messages {
		promptTokens += len(strings.Fields(message.Content))
	}
	if err := pause(ctx, float64(promptTokens)/s.PromptTokensPerSecond); err != nil {
		return engine.Result{}, err
	}
	result := engine.Result{FinishReason: "length"}
	result.Timings.PromptMS = milliseconds(time.Since(started))
	result.Timings.PromptPerSecond = s.PromptTokensPerSecond
	result.Timings.GenerationPerSecond = s.GenerationTokensPerSecond
	result.Timings.ProcessedPromptTokens = promptTokens
	for token := range request.MaxTokens {
		if err := pause(ctx, 1/s.GenerationTokensPerSecond); err != nil {
			return result, err
		}
		if result.FirstVisibleText == nil {
			first := time.Since(started)
			result.FirstVisibleText = &first
		}
		if err := emit(fmt.Sprintf("simulated-%d ", token+1)); err != nil {
			return result, err
		}
		result.TextChunks++
		result.Timings.GeneratedTokens++
	}
	result.Elapsed = time.Since(started)
	result.Timings.GenerationMS = milliseconds(result.Elapsed) - result.Timings.PromptMS
	return result, nil
}

func pause(ctx context.Context, seconds float64) error {
	timer := time.NewTimer(time.Duration(seconds * float64(time.Second)))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func milliseconds(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}
