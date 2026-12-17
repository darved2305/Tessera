package jobs

import (
	"encoding/json"
	"slices"

	"github.com/darved2305/Tessera/internal/batch"
	"github.com/darved2305/Tessera/internal/prefix"
)

const comparedBytes = 16 << 10

var sharedFields = []string{"model", "tools", "system", "instructions", "messages", "input"}

func families(items []batch.Item, minShared int) []int {
	found := make([]int, len(items))
	for i := range found {
		found[i] = -1
	}
	if minShared < 1 || len(items) < 2 {
		return found
	}
	starts := make([]string, len(items))
	for i, item := range items {
		starts[i] = sharedStart(item)
	}
	order := make([]int, len(items))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int {
		if starts[a] < starts[b] {
			return -1
		}
		if starts[a] > starts[b] {
			return 1
		}
		return 0
	})
	for first := 0; first < len(order); {
		last := first
		for last+1 < len(order) && commonLength(starts[order[last]], starts[order[last+1]]) >= minShared {
			last++
		}
		if last > first {
			group := order[first : last+1]
			for _, member := range group {
				found[member] = slices.Min(group)
			}
		}
		first = last + 1
	}
	return found
}

func sharedStart(item batch.Item) string {
	body, err := prefix.DecodeBody(item.Body)
	if err != nil {
		return ""
	}
	var start []byte
	for _, field := range sharedFields {
		if value, present := body[field]; present {
			encoded, _ := json.Marshal(value)
			start = append(append(start, field...), encoded...)
		}
		if len(start) >= comparedBytes {
			break
		}
	}
	return item.URL + "\x00" + string(start[:min(len(start), comparedBytes)])
}

func commonLength(a, b string) int {
	length := 0
	for length < min(len(a), len(b)) && a[length] == b[length] {
		length++
	}
	return length
}
