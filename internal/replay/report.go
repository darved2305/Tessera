package replay

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

func Check(turns []Turn, targets []string, blocks int, records []Record) error {
	type key struct {
		block      int
		target, id string
	}
	seen := make(map[key]int)
	for _, record := range records {
		switch record.End {
		case Completed, Refused, Interrupted, Unreachable:
		default:
			return fmt.Errorf("request %s for %s in block %d has no valid ending", record.ID, record.Target, record.Block)
		}
		if record.End == Completed && (record.FirstTextMS <= 0 || record.FirstTextMS > record.TotalMS) && record.GeneratedTokens > 0 {
			return fmt.Errorf("request %s for %s in block %d has impossible times", record.ID, record.Target, record.Block)
		}
		seen[key{record.Block, record.Target, record.ID}]++
	}
	for block := range blocks {
		for _, target := range targets {
			for _, turn := range turns {
				at := key{block + 1, target, turn.ID}
				if seen[at] != 1 {
					return fmt.Errorf("request %s for %s in block %d has %d endings", turn.ID, target, block+1, seen[at])
				}
				delete(seen, at)
			}
		}
	}
	for at := range seen {
		return fmt.Errorf("request %s for %s in block %d was never offered", at.id, at.target, at.block)
	}
	return nil
}

type Summary struct {
	Target                                      string
	Offered, Completed, Refused, Interrupted    int
	Unreachable                                 int
	FirstText50, FirstText95, Total50, Total95  float64
	WorstLate                                   float64
	PromptTokens, CachedTokens, GeneratedTokens int
}

type Difference struct {
	Target                    string
	Pairs                     int
	Extra, Low, High, Extra95 float64
}

func Summarize(targets []string, records []Record) []Summary {
	var all []Summary
	for _, target := range targets {
		s := Summary{Target: target}
		var first, total []float64
		for _, r := range records {
			if r.Target != target {
				continue
			}
			s.Offered++
			s.WorstLate = max(s.WorstLate, r.LateMS)
			switch r.End {
			case Refused:
				s.Refused++
			case Interrupted:
				s.Interrupted++
			case Unreachable:
				s.Unreachable++
			case Completed:
				s.Completed++
				s.PromptTokens += r.PromptTokens
				s.CachedTokens += r.CachedTokens
				s.GeneratedTokens += r.GeneratedTokens
				first, total = append(first, r.FirstTextMS), append(total, r.TotalMS)
			}
		}
		s.FirstText50, s.FirstText95 = quantile(first, 0.5), quantile(first, 0.95)
		s.Total50, s.Total95 = quantile(total, 0.5), quantile(total, 0.95)
		all = append(all, s)
	}
	return all
}

func Compare(targets []string, blocks int, records []Record) ([]Difference, error) {
	if blocks < 2 {
		return nil, errors.New("an interval needs at least two blocks")
	}
	byTarget := map[string][]map[string]float64{}
	for _, target := range targets {
		byTarget[target] = make([]map[string]float64, blocks)
		for block := range blocks {
			byTarget[target][block] = map[string]float64{}
		}
	}
	for _, r := range records {
		if inBlock := byTarget[r.Target]; r.End == Completed && inBlock != nil {
			inBlock[r.Block-1][r.ID] = r.FirstTextMS
		}
	}
	var all []Difference
	for _, target := range targets[1:] {
		d := Difference{Target: target}
		extra := make([][]float64, blocks)
		tail, tails := 0.0, 0
		for block := range blocks {
			var base, other []float64
			for id, first := range byTarget[targets[0]][block] {
				if second, both := byTarget[target][block][id]; both {
					extra[block] = append(extra[block], second-first)
					base, other = append(base, first), append(other, second)
				}
			}
			d.Pairs += len(base)
			if len(base) > 0 {
				tail += quantile(other, 0.95) - quantile(base, 0.95)
				tails++
			}
		}
		if d.Pairs == 0 {
			return nil, fmt.Errorf("%s and %s completed no request in common", targets[0], target)
		}
		d.Extra, d.Extra95 = quantile(slices.Concat(extra...), 0.5), tail/float64(tails)
		random := rand.New(rand.NewPCG(1, 1))
		medians := make([]float64, 0, 2000)
		for range cap(medians) {
			var sample []float64
			for range blocks {
				sample = append(sample, extra[random.IntN(blocks)]...)
			}
			if len(sample) > 0 {
				medians = append(medians, quantile(sample, 0.5))
			}
		}
		d.Low, d.High = quantile(medians, 0.025), quantile(medians, 0.975)
		all = append(all, d)
	}
	return all, nil
}

func quantile(values []float64, share float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Sorted(slices.Values(values))
	index := int(share*float64(len(sorted))+0.999999) - 1
	return sorted[min(max(index, 0), len(sorted)-1)]
}
