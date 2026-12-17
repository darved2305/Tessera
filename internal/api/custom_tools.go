package api

import (
	"encoding/json"
)

const customInput = "input"

func customAsFunction(tool map[string]any) map[string]any {
	description, _ := tool["description"].(string)
	format, _ := tool["format"].(map[string]any)
	if definition, _ := format["definition"].(string); definition != "" {
		syntax, _ := format["syntax"].(string)
		description += "\n\nThe input must follow this " + syntax + " grammar:\n" + definition
	}
	return map[string]any{
		"type": "function", "name": tool["name"], "description": description,
		"parameters": map[string]any{
			"type":       "object",
			"properties": map[string]any{customInput: map[string]any{"type": "string", "description": "the whole text for the tool, not JSON"}},
			"required":   []string{customInput},
		},
	}
}

func customItemsAsFunctions(items []any) []any {
	for i, item := range items {
		fields := item.(map[string]any)
		switch fields["type"] {
		case "custom_tool_call":
			input, _ := fields[customInput].(string)
			arguments, _ := json.Marshal(map[string]string{customInput: input})
			items[i] = map[string]any{"type": "function_call", "call_id": fields["call_id"], "name": fields["name"], "arguments": string(arguments)}
		case "custom_tool_call_output":
			items[i] = map[string]any{"type": "function_call_output", "call_id": fields["call_id"], "output": fields["output"]}
		}
	}
	return items
}

type customCalls struct {
	names map[string]bool
	items map[string]bool
}

func (c *customCalls) rewrite(kind string, event map[string]any) bool {
	if len(c.names) == 0 {
		return true
	}
	switch kind {
	case "response.output_item.added", "response.output_item.done":
		if item, isObject := event["item"].(map[string]any); isObject {
			event["item"] = c.asCustom(item)
		}
	case "response.function_call_arguments.delta", "response.function_call_arguments.done":
		id, _ := event["item_id"].(string)
		return !c.items[id]
	case "response.completed", "response.incomplete", "response.failed":
		if response, isObject := event["response"].(map[string]any); isObject {
			c.rewriteOutput(response)
		}
	case "":
		c.rewriteOutput(event)
	}
	return true
}

func (c *customCalls) rewriteOutput(response map[string]any) {
	output, _ := response["output"].([]any)
	for i, item := range output {
		if fields, isObject := item.(map[string]any); isObject {
			output[i] = c.asCustom(fields)
		}
	}
}

func (c *customCalls) asCustom(item map[string]any) map[string]any {
	name, _ := item["name"].(string)
	if item["type"] != "function_call" || !c.names[name] {
		return item
	}
	if id, _ := item["id"].(string); id != "" {
		c.items[id] = true
	}
	arguments, _ := item["arguments"].(string)
	custom := map[string]any{"type": "custom_tool_call", "call_id": item["call_id"], "name": name, customInput: customText(arguments)}
	for _, field := range []string{"id", "status"} {
		if value, present := item[field]; present {
			custom[field] = value
		}
	}
	return custom
}

func customText(arguments string) string {
	var wrapped map[string]any
	if json.Unmarshal([]byte(arguments), &wrapped) == nil {
		if text, isText := wrapped[customInput].(string); isText && len(wrapped) == 1 {
			return text
		}
	}
	return arguments
}
