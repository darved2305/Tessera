package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

const (
	ignoredToolsHeader = "Tessera-Ignored-Tools"
	ignoredItemsHeader = "Tessera-Ignored-Items"
)

var (
	responseFields = []string{"model", "input", "instructions", "tools", "tool_choice", "parallel_tool_calls", "max_output_tokens",
		"temperature", "top_p", "stream", "reasoning", "text"}
	hostedResponseFields = []string{"store", "include", "metadata", "client_metadata", "prompt_cache_key", "prompt_cache_retention",
		"safety_identifier", "service_tier", "user", "truncation", "stream_options"}
	storedResponseFields = []string{"previous_response_id", "conversation", "prompt"}
	inputItemTypes       = []string{"message", "function_call", "function_call_output", "reasoning", "custom_tool_call", "custom_tool_call_output"}
	messageRoles         = []string{"user", "assistant", "system", "developer"}
)

func (a *API) createResponse(w http.ResponseWriter, r *http.Request) {
	a.forward(w, r, tesserav1.API_API_RESPONSES)
}

func adaptResponse(w http.ResponseWriter, body map[string]any, maxItems int) (map[string]bool, error) {
	for _, field := range storedResponseFields {
		if value := body[field]; value != nil && value != "" {
			return nil, invalid("%s needs responses kept on the server, which Tessera does not do: send the whole conversation in input", field)
		}
		delete(body, field)
	}
	if body["background"] == true {
		return nil, invalid("background responses are not supported, send stream or wait for the answer")
	}
	delete(body, "background")
	var ignored []string
	for _, field := range hostedResponseFields {
		if _, present := body[field]; present {
			delete(body, field)
			ignored = append(ignored, field)
		}
	}
	if len(ignored) > 0 {
		w.Header().Set(ignoredHeader, strings.Join(ignored, ", "))
	}
	for field := range body {
		if !slices.Contains(responseFields, field) {
			return nil, invalid("unknown field %q", field)
		}
	}
	if err := checkInput(body["input"], maxItems); err != nil {
		return nil, err
	}
	if items, isList := body["input"].([]any); isList {
		body["input"] = customItemsAsFunctions(dropEmptyReasoning(w, items))
	}
	if instructions := body["instructions"]; instructions != nil {
		if _, isText := instructions.(string); !isText {
			return nil, invalid("instructions must be a string")
		}
	}
	kept, custom, err := keepFunctionTools(w, body["tools"])
	if err != nil {
		return nil, err
	}
	if kept == nil {
		delete(body, "tools")
	} else {
		body["tools"] = kept
	}
	return custom, adaptToolChoice(body, kept)
}

func checkInput(input any, maxItems int) error {
	if text, isText := input.(string); isText {
		if text == "" {
			return invalid("input must not be empty")
		}
		return nil
	}
	items, isList := input.([]any)
	if !isList || len(items) == 0 || len(items) > maxItems {
		return invalid("input must be text or a list of 1 to %d items", maxItems)
	}
	for i, item := range items {
		fields, isObject := item.(map[string]any)
		if !isObject {
			return invalid("input[%d] must be an object", i)
		}
		kind, _ := fields["type"].(string)
		if kind == "" && fields["role"] != nil {
			kind = "message"
		}
		if !slices.Contains(inputItemTypes, kind) {
			return invalid("input[%d] has type %q, Tessera accepts %s", i, kind, strings.Join(inputItemTypes, ", "))
		}
		if role, _ := fields["role"].(string); kind == "message" && !slices.Contains(messageRoles, role) {
			return invalid("input[%d].role must be one of %s", i, strings.Join(messageRoles, ", "))
		}
		if _, hasID := fields["call_id"].(string); strings.HasPrefix(kind, "custom_tool_call") && !hasID {
			return invalid("input[%d].call_id is required", i)
		}
		if _, isText := fields[customInput].(string); kind == "custom_tool_call" && !isText {
			return invalid("input[%d].input must be text", i)
		}
	}
	return nil
}

func dropEmptyReasoning(w http.ResponseWriter, items []any) []any {
	kept := make([]any, 0, len(items))
	var dropped []string
	for i, item := range items {
		fields := item.(map[string]any)
		if fields["type"] == "reasoning" && !hasReasoningText(fields["content"]) {
			dropped = append(dropped, fmt.Sprintf("input[%d]", i))
			continue
		}
		kept = append(kept, item)
	}
	if len(dropped) > 0 {
		w.Header().Set(ignoredItemsHeader, strings.Join(dropped, ", "))
	}
	return kept
}

func hasReasoningText(content any) bool {
	parts, _ := content.([]any)
	if len(parts) == 0 {
		return false
	}
	first, _ := parts[0].(map[string]any)
	_, isText := first["text"].(string)
	return isText
}

func markCut(response map[string]any, limit int) {
	usage, _ := response["usage"].(map[string]any)
	produced, _ := usage["output_tokens"].(json.Number)
	count, err := produced.Int64()
	if err != nil || response["status"] != "completed" || count < int64(limit) {
		return
	}
	response["status"] = "incomplete"
	response["incomplete_details"] = map[string]any{"reason": "max_output_tokens"}
	response["completed_at"] = nil
}

func keepFunctionTools(w http.ResponseWriter, tools any) ([]any, map[string]bool, error) {
	if tools == nil {
		return nil, nil, nil
	}
	list, isList := tools.([]any)
	if !isList {
		return nil, nil, invalid("tools must be a list")
	}
	var kept []any
	var ignored []string
	custom := map[string]bool{}
	for i, tool := range list {
		fields, isObject := tool.(map[string]any)
		if !isObject {
			return nil, nil, invalid("tools[%d] must be an object", i)
		}
		kind, _ := fields["type"].(string)
		name, _ := fields["name"].(string)
		if kind != "function" && kind != "custom" {
			ignored = append(ignored, strings.TrimSpace(kind+" "+name))
			continue
		}
		if name == "" {
			return nil, nil, invalid("tools[%d].name is required", i)
		}
		if kind == "custom" {
			custom[name] = true
			tool = customAsFunction(fields)
		}
		kept = append(kept, tool)
	}
	if len(ignored) > 0 {
		w.Header().Set(ignoredToolsHeader, strings.Join(ignored, ", "))
	}
	return kept, custom, nil
}

func adaptToolChoice(body map[string]any, tools []any) error {
	switch choice := body["tool_choice"].(type) {
	case nil:
		return nil
	case string:
		if !slices.Contains([]string{"auto", "none", "required"}, choice) {
			return invalid("tool_choice must be auto, none, required or a function")
		}
		if choice == "required" && len(tools) == 0 {
			return invalid("tool_choice is required but no function tools were sent")
		}
		return nil
	case map[string]any:
		name, _ := choice["name"].(string)
		if choice["type"] != "function" && choice["type"] != "custom" || name == "" {
			return invalid("tool_choice can only name a function or custom tool")
		}
		if !slices.ContainsFunc(tools, func(tool any) bool { return tool.(map[string]any)["name"] == name }) {
			return invalid("tool_choice names %q, which is not among the function tools", name)
		}
		body["tool_choice"] = map[string]any{"type": "function", "function": map[string]any{"name": name}}
		return nil
	default:
		return invalid("tool_choice must be a string or an object")
	}
}

func responseFailure(model string, failure apiError) map[string]any {
	return map[string]any{"type": "response.failed", "response": map[string]any{
		"object": "response", "status": "failed", "model": model,
		"error": map[string]any{"code": responseErrorCode(failure), "message": failure.Message},
	}}
}

func responseErrorCode(failure apiError) string {
	switch failure.status {
	case http.StatusTooManyRequests:
		return "rate_limit_exceeded"
	case http.StatusServiceUnavailable:
		return "server_is_overloaded"
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return "invalid_prompt"
	default:
		return "server_error"
	}
}
