package scheduler

import "time"

const (
	maxConcurrency  = 64
	minSampleTokens = 2
)

type Speed struct {
	Concurrency         int
	PromptPerSecond     float64
	GenerationPerSecond float64
}

type Average struct {
	value   float64
	samples int
}

func (a *Average) Add(sample float64, window int) {
	a.samples = min(a.samples+1, max(window, 1))
	a.value += (sample - a.value) / float64(a.samples)
}

func (a *Average) Value() (float64, bool) { return a.value, a.samples > 0 }

type Profile struct {
	prompt     [maxConcurrency + 1]Average
	generation [maxConcurrency + 1]Average
}

func NewProfile(measured []Speed) *Profile {
	p := &Profile{}
	for _, speed := range measured {
		if speed.Concurrency < 1 || speed.Concurrency > maxConcurrency {
			continue
		}
		if speed.PromptPerSecond > 0 && speed.GenerationPerSecond > 0 {
			p.prompt[speed.Concurrency].Add(speed.PromptPerSecond, 1)
			p.generation[speed.Concurrency].Add(speed.GenerationPerSecond, 1)
		}
	}
	return p
}

func (p *Profile) Observe(concurrency, promptTokens int, promptTime time.Duration, generatedTokens int, generationTime time.Duration, window int) {
	concurrency = min(max(concurrency, 1), maxConcurrency)
	if promptTokens >= minSampleTokens && promptTime > 0 {
		p.prompt[concurrency].Add(float64(promptTokens)/promptTime.Seconds(), window)
	}
	if generatedTokens >= minSampleTokens && generationTime > 0 {
		p.generation[concurrency].Add(float64(generatedTokens-1)/generationTime.Seconds(), window)
	}
}

func (p *Profile) At(concurrency int) (Speed, bool) {
	concurrency = min(max(concurrency, 1), maxConcurrency)
	speed := Speed{
		Concurrency:         concurrency,
		PromptPerSecond:     interpolate(p.prompt[:], concurrency),
		GenerationPerSecond: interpolate(p.generation[:], concurrency),
	}
	return speed, speed.PromptPerSecond > 0 && speed.GenerationPerSecond > 0
}

func interpolate(averages []Average, concurrency int) float64 {
	rates := make([]float64, len(averages))
	for i := range averages {
		rates[i] = averages[i].value
	}
	if rates[concurrency] > 0 {
		return rates[concurrency]
	}
	below, above := concurrency-1, concurrency+1
	for below > 0 && rates[below] == 0 {
		below--
	}
	for above < len(rates) && rates[above] == 0 {
		above++
	}
	switch {
	case below > 0 && above < len(rates):
		share := float64(concurrency-below) / float64(above-below)
		return rates[below] + share*(rates[above]-rates[below])
	case below > 0:
		return rates[below]
	case above < len(rates):
		return rates[above]
	default:
		return 0
	}
}
