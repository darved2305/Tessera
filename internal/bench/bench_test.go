package bench

import (
	"testing"
	"time"
)

func TestDistribution(t *testing.T) {
	for _, test := range []struct {
		values []float64
		want   Distribution
	}{
		{[]float64{4}, Distribution{4, 4, 4}},
		{[]float64{9, 1, 5}, Distribution{1, 5, 9}},
		{[]float64{4, 1, 2, 10}, Distribution{1, 3, 10}},
	} {
		if got := distribution(test.values); got != test.want {
			t.Errorf("distribution(%v) = %v, want %v", test.values, got, test.want)
		}
	}
}

func TestSummarizeUsesTokensAndWallTime(t *testing.T) {
	first := 10.0
	samples := []Sample{
		{FirstTextMS: &first, GeneratedTokens: 30, TextChunks: 3},
		{FirstTextMS: &first, GeneratedTokens: 50, TextChunks: 4},
	}
	cell, err := summarize(128, 2, 2*time.Second, samples)
	if err != nil {
		t.Fatal(err)
	}
	if cell.OutputTokensPerSec != 40 {
		t.Fatalf("got %v tokens per second, want 40", cell.OutputTokensPerSec)
	}
	if _, err := summarize(128, 1, time.Second, []Sample{{GeneratedTokens: 1}}); err == nil {
		t.Fatal("a missing first text measurement was accepted")
	}
}

func TestOptionsValidate(t *testing.T) {
	valid := Options{PromptTokens: []int{128, 960}, Concurrency: []int{1, 2}, OutputTokens: 64, Repetitions: 1, ColdStarts: 1}
	if err := valid.Validate(1024); err != nil {
		t.Fatal(err)
	}
	if err := valid.Validate(1023); err == nil {
		t.Fatal("a request larger than its slot was accepted")
	}
	for name, change := range map[string]func(*Options){
		"no prompts":       func(o *Options) { o.PromptTokens = nil },
		"zero concurrency": func(o *Options) { o.Concurrency = []int{0} },
		"one output token": func(o *Options) { o.OutputTokens = 1 },
		"no repetitions":   func(o *Options) { o.Repetitions = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			options := valid
			change(&options)
			if options.Validate(1024) == nil {
				t.Fatal("invalid options were accepted")
			}
		})
	}
}
