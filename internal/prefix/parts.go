package prefix

import (
	"fmt"
	"hash/maphash"
)

type Group uint8

const (
	Tools Group = iota
	System
	Messages
	Settings
)

type Role uint8

const (
	OtherRole Role = iota
	SystemRole
	AssistantRole
)

type Part struct {
	Section string
	Group   Group
	Role    Role
	Index   int
	Bytes   int
	Mark    uint64
}

var (
	seed     = maphash.MakeSeed()
	settings = []string{"tool_choice", "parallel_tool_calls", "response_format", "reasoning_effort", "thinking", "reasoning", "text"}
)

func (p Part) Field() string {
	if p.Section == instructionsField {
		return p.Section
	}
	if p.Section != "" && p.Group != Settings {
		return fmt.Sprintf("%s[%d]", p.Section, p.Index)
	}
	switch p.Group {
	case Tools:
		return fmt.Sprintf("tools[%d]", p.Index)
	case System:
		return fmt.Sprintf("system[%d]", p.Index)
	case Messages:
		return fmt.Sprintf("messages[%d]", p.Index)
	default:
		return settings[p.Index]
	}
}

func NewPart(group Group, index int, role, content string) Part {
	part := Part{Group: group, Index: index, Bytes: len(content), Mark: maphash.String(seed, content)}
	switch role {
	case "system", "developer":
		part.Role = SystemRole
	case "assistant":
		part.Role = AssistantRole
	}
	return part
}

func settingParts(body map[string]any) []Part {
	var parts []Part
	for i, name := range settings {
		if value := body[name]; value != nil {
			parts = append(parts, NewPart(Settings, i, "", encode(value)))
		}
	}
	return parts
}
