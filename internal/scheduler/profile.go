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

type rate struct {
	tokens  float64
	seconds float64
}

func (r *rate) add(tokens, seconds float64, window int) {
	keep := 1 - 1/float64(max(window, 1))
	r.tokens = r.tokens*keep + tokens
	r.seconds = r.seconds*keep + seconds
}

func (r rate) value() float64 {
	if r.seconds == 0 {
		return 0
	}
	return r.tokens / r.seconds
}

type Profile struct {
	prompt     [maxConcurrency + 1]rate
	generation [maxConcurrency + 1]rate
}

func NewProfile(measured []Speed) *Profile {
	p := &Profile{}
	for _, speed := range measured {
		if speed.Concurrency < 1 || speed.Concurrency > maxConcurrency {
			continue
		}
		if speed.PromptPerSecond > 0 && speed.GenerationPerSecond > 0 {
			p.prompt[speed.Concurrency] = rate{tokens: speed.PromptPerSecond, seconds: 1}
			p.generation[speed.Concurrency] = rate{tokens: speed.GenerationPerSecond, seconds: 1}
		}
	}
	return p
}

func (p *Profile) Observe(concurrency, promptTokens int, promptTime time.Duration, generatedTokens int, generationTime time.Duration, window int) {
	concurrency = min(max(concurrency, 1), maxConcurrency)
	if promptTokens >= minSampleTokens && promptTime > 0 {
		p.prompt[concurrency].add(float64(promptTokens), promptTime.Seconds(), window)
	}
	if generatedTokens >= minSampleTokens && generationTime > 0 {
		p.generation[concurrency].add(float64(generatedTokens-1), generationTime.Seconds(), window)
	}
}

func (p *Profile) Measured() []Speed {
	var speeds []Speed
	for concurrency := range p.prompt {
		if p.prompt[concurrency].value() > 0 || p.generation[concurrency].value() > 0 {
			speed, known := p.At(concurrency)
			if known {
				speeds = append(speeds, speed)
			}
		}
	}
	return speeds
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

func interpolate(measured []rate, concurrency int) float64 {
	rates := make([]float64, len(measured))
	for i := range measured {
		rates[i] = measured[i].value()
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
