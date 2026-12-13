package prefix

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const (
	cacheMarker = "cache_control"
	maxNesting  = 100
)

func DecodeBody(encoded []byte) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var body map[string]any
	if err := decoder.Decode(&body); err != nil {
		return nil, fmt.Errorf("request body: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("request body has data after the JSON object")
	}
	if body == nil {
		return nil, errors.New("request body must be a JSON object")
	}
	if !shallow(body, maxNesting) {
		return nil, fmt.Errorf("request body is nested more than %d levels deep", maxNesting)
	}
	return body, nil
}

func shallow(value any, levels int) bool {
	if levels == 0 {
		return false
	}
	switch value := value.(type) {
	case map[string]any:
		for _, item := range value {
			if !shallow(item, levels-1) {
				return false
			}
		}
	case []any:
		for _, item := range value {
			if !shallow(item, levels-1) {
				return false
			}
		}
	}
	return true
}

func OfBody(body map[string]any) []Boundary {
	var chain Chain
	var boundaries []Boundary
	for _, part := range []string{"tools", "system"} {
		if value := body[part]; value != nil {
			boundaries = append(boundaries, chain.Add(part, canonical(value)))
		}
	}
	messages, _ := body["messages"].([]any)
	for _, message := range messages {
		boundaries = append(boundaries, chain.Add("message", canonical(message)))
	}
	return boundaries
}

func canonical(value any) string {
	encoded, err := json.Marshal(withoutMarkers(value))
	if err != nil {
		return fmt.Sprint(value)
	}
	return string(encoded)
}

func withoutMarkers(value any) any {
	switch value := value.(type) {
	case map[string]any:
		cleaned := make(map[string]any, len(value))
		for key, item := range value {
			if key != cacheMarker {
				cleaned[key] = withoutMarkers(item)
			}
		}
		return cleaned
	case []any:
		cleaned := make([]any, len(value))
		for i, item := range value {
			cleaned[i] = withoutMarkers(item)
		}
		return cleaned
	default:
		return value
	}
}
