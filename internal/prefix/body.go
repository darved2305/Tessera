package prefix

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

const (
	instructionsField = "instructions"
	inputField        = "input"
	cacheMarker       = "cache_control"
	contentField      = "content"
	maxNesting        = 100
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
	boundaries, _ := Outline(body)
	return boundaries
}

func Outline(body map[string]any) ([]Boundary, []Part) {
	var chain Chain
	var boundaries []Boundary
	var parts []Part
	for _, section := range []struct {
		name  string
		group Group
	}{{"tools", Tools}, {"system", System}, {instructionsField, System}} {
		value := simplified(body[section.name])
		if value == nil {
			continue
		}
		items, isList := value.([]any)
		if !isList {
			encoded := encode(value)
			boundaries = append(boundaries, chain.Add(section.name, encoded))
			parts = append(parts, named(section.name, NewPart(section.group, 0, "", encoded)))
			continue
		}
		encoded := make([]string, len(items))
		for i, item := range items {
			encoded[i] = encode(item)
			content := encoded[i]
			if text, isText := simplified([]any{item}).(string); isText {
				content = encode(text)
			}
			parts = append(parts, named(section.name, NewPart(section.group, i, "", content)))
		}
		boundaries = append(boundaries, chain.Add(section.name, "["+strings.Join(encoded, ",")+"]"))
	}
	section, messages := turnsOf(body)
	for i, message := range messages {
		encoded := encode(message)
		boundaries = append(boundaries, chain.Inside(encoded)...)
		boundaries = append(boundaries, chain.Add("message", encoded))
		parts = append(parts, named(section, NewPart(Messages, i, roleOf(message), encoded)))
	}
	return boundaries, append(parts, settingParts(body)...)
}

func turnsOf(body map[string]any) (string, []any) {
	if messages, isList := body["messages"].([]any); isList || body[inputField] == nil {
		return "messages", messages
	}
	if text, isText := body[inputField].(string); isText {
		return inputField, []any{map[string]any{"role": "user", "content": text}}
	}
	items, _ := body[inputField].([]any)
	return inputField, items
}

func roleOf(message any) string {
	fields, _ := message.(map[string]any)
	if role, hasRole := fields["role"].(string); hasRole {
		return role
	}
	switch fields["type"] {
	case "function_call", "reasoning":
		return "assistant"
	}
	return ""
}

func named(section string, part Part) Part {
	part.Section = section
	return part
}

func encode(value any) string {
	encoded, err := json.Marshal(cleaned(value))
	if err != nil {
		return fmt.Sprint(value)
	}
	return string(encoded)
}

func cleaned(value any) any {
	switch value := value.(type) {
	case map[string]any:
		kept := make(map[string]any, len(value))
		for key, item := range value {
			if key == contentField {
				item = simplified(item)
			}
			if key != cacheMarker {
				kept[key] = cleaned(item)
			}
		}
		return kept
	case []any:
		kept := make([]any, len(value))
		for i, item := range value {
			kept[i] = cleaned(item)
		}
		return kept
	default:
		return value
	}
}

func simplified(value any) any {
	blocks, _ := value.([]any)
	if len(blocks) != 1 {
		return value
	}
	block, _ := blocks[0].(map[string]any)
	text, isText := block["text"].(string)
	if !isText || block["type"] != "text" {
		return value
	}
	for field := range block {
		if field != "type" && field != "text" && field != cacheMarker {
			return value
		}
	}
	return text
}
