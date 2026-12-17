package prefix

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func decode(t *testing.T, text string) map[string]any {
	t.Helper()
	body, err := DecodeBody([]byte(text))
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func lastKey(t *testing.T, text string) Key {
	t.Helper()
	boundaries := OfBody(decode(t, text))
	return boundaries[len(boundaries)-1].Key
}

func TestSameTextInAnotherFormIsTheSameConversation(t *testing.T) {
	plain := `{"system":"rules","messages":[{"role":"user","content":"hi"},{"role":"tool","content":"done"}]}`
	for _, same := range []string{
		`{"system":[{"type":"text","text":"rules"}],"messages":[{"role":"user","content":"hi"},{"role":"tool","content":"done"}]}`,
		`{"system":"rules","messages":[{"content":[{"text":"hi","type":"text","cache_control":{"type":"ephemeral"}}],"role":"user"},{"role":"tool","content":[{"type":"text","text":"done"}]}]}`,
	} {
		if lastKey(t, plain) != lastKey(t, same) {
			t.Errorf("%s is treated as another conversation", same)
		}
	}
	for _, other := range []string{
		`{"system":"rules","messages":[{"role":"user","content":"hi"},{"role":"tool","content":[{"type":"text","text":"done"},{"type":"text","text":"done"}]}]}`,
		`{"system":"rules","messages":[{"role":"user","content":"hi"},{"role":"tool","content":[{"type":"image","text":"done"}]}]}`,
		`{"system":"rules","messages":[{"role":"user","content":"hi"},{"role":"tool","content":[{"type":"text","text":"done","citations":[1]}]}]}`,
	} {
		if lastKey(t, plain) == lastKey(t, other) {
			t.Errorf("%s is treated as the same conversation", other)
		}
	}
}

func TestToolListKeyMatchesTheWholeListEncoded(t *testing.T) {
	body := decode(t, `{"tools":[{"name":"a<b>","n":12345678901234567890},{"name":"世界"},null,[1]],"messages":[]}`)
	whole, err := json.Marshal(body["tools"])
	if err != nil {
		t.Fatal(err)
	}
	var chain Chain
	if want, got := chain.Add("tools", string(whole)), OfBody(body)[0]; got != want {
		t.Fatalf("got %v, an older worker expects %v", got, want)
	}
}

func TestPartsNameTheFieldThatHoldsThem(t *testing.T) {
	_, parts := Outline(decode(t, `{"tool_choice":"auto","thinking":{"type":"enabled"},"max_tokens":5,"tools":[{"name":"a"},{"name":"b"}],
		"system":[{"type":"text","text":"x"},{"type":"text","text":"y"}],"messages":[{"role":"developer","content":"s"},{"role":"assistant","content":"z"}]}`))
	var fields []string
	for _, part := range parts {
		fields = append(fields, part.Field())
	}
	want := []string{"tools[0]", "tools[1]", "system[0]", "system[1]", "messages[0]", "messages[1]", "tool_choice", "thinking"}
	if !slices.Equal(fields, want) || parts[4].Role != SystemRole || parts[5].Role != AssistantRole {
		t.Fatalf("got %v", parts)
	}
}

func conversation(head, first string, more ...string) Conversation {
	body := map[string]any{"system": head}
	messages := []any{map[string]any{"role": "user", "content": first}}
	for i, text := range more {
		messages = append(messages, map[string]any{"role": []string{"assistant", "user"}[i%2], "content": text})
	}
	body["messages"] = messages
	return NewConversation(Outline(body))
}

func TestWhichConversationMayBeReplaced(t *testing.T) {
	head, long := strings.Repeat("rules ", 200), strings.Repeat("work ", 400)
	for name, test := range map[string]struct {
		known, wanted Conversation
		worthwhile    bool
	}{
		"a new session takes over a short one with the same rules": {conversation(head, "a"), conversation(head, "b"), true},
		"a new session leaves a long one alone":                    {conversation(head, "a", "ok", long), conversation(head, "b"), false},
		"a returning session does not push the other one back out": {conversation(head, "a"), conversation(head, "b", "ok", "more"), false},
		"a rewritten message keeps what came before it":            {conversation(head, "a", "ok", "one"), conversation(head, "a", "ok", "two"), true},
		"nothing in common": {conversation("x", "a"), conversation("y", "a"), false},
	} {
		if _, _, worthwhile := test.wanted.CanReplace(test.known.Boundaries); worthwhile != test.worthwhile {
			t.Errorf("%s: got %v", name, worthwhile)
		}
	}
}

func TestSystemMessagesBelongToTheSharedStart(t *testing.T) {
	chat := func(first string, more ...any) Conversation {
		messages := append([]any{map[string]any{"role": "system", "content": strings.Repeat("rules ", 200)}, map[string]any{"role": "user", "content": first}}, more...)
		return NewConversation(Outline(map[string]any{"messages": messages}))
	}
	returning := chat("b", map[string]any{"role": "assistant", "content": "ok"}, map[string]any{"role": "user", "content": "more"})
	if _, _, worthwhile := returning.CanReplace(chat("a").Boundaries); worthwhile {
		t.Fatal("a returning session pushed out another one that only shares its system message")
	}
}

func TestResponsesBodiesKeepTheirConversation(t *testing.T) {
	first := `{"instructions":"rules","tools":[{"type":"function","name":"run"}],"reasoning":{"effort":"low"},"input":[` +
		`{"type":"message","id":"m1","role":"developer","content":[{"type":"input_text","text":"be careful"}]},` +
		`{"type":"message","id":"m2","role":"user","content":[{"type":"input_text","text":"list"}]}]}`
	next := strings.TrimSuffix(first, "]}") + `,{"type":"function_call","call_id":"c1","name":"run","arguments":"{}"},` +
		`{"type":"function_call_output","call_id":"c1","output":"a.py"}]}`
	before, after := OfBody(decode(t, first)), OfBody(decode(t, next))
	if len(after) != len(before)+2 || !slices.Equal(after[:len(before)], before) {
		t.Fatalf("the follow-up does not continue the first turn: %v then %v", before, after)
	}
	_, parts := Outline(decode(t, next))
	var fields []string
	for _, part := range parts {
		fields = append(fields, part.Field())
	}
	want := []string{"tools[0]", "instructions", "input[0]", "input[1]", "input[2]", "input[3]", "reasoning"}
	if !slices.Equal(fields, want) || parts[1].Group != System || parts[2].Role != SystemRole || parts[4].Role != AssistantRole || parts[5].Role != OtherRole {
		t.Fatalf("got %v as %v", fields, parts)
	}
	if lastKey(t, `{"input":"list"}`) != lastKey(t, `{"input":[{"role":"user","content":"list"}]}`) {
		t.Fatal("text input is treated as another conversation than the same message as an item")
	}
	if lastKey(t, `{"input":"list"}`) == lastKey(t, `{"input":"other"}`) {
		t.Fatal("different text input is treated as the same conversation")
	}
}

func TestASharedDocumentInsideAMessageIsRecognised(t *testing.T) {
	doc := strings.Repeat("contract clause ", 600)
	first := OfBody(decode(t, `{"messages":[{"role":"system","content":"rules"},{"role":"user","content":"`+doc+` question one"}]}`))
	second := OfBody(decode(t, `{"messages":[{"role":"system","content":"rules"},{"role":"user","content":"`+doc+` another question"}]}`))
	shared, _ := Shared(first, second)
	if shared < len(doc)*2/3 || shared > len(doc)+100 {
		t.Fatalf("the requests share %d bytes of a %d-byte document", shared, len(doc))
	}
	short := OfBody(decode(t, `{"messages":[{"role":"user","content":"hi"}]}`))
	if len(short) != 1 || short[0].Inside {
		t.Fatalf("a short message got %v", short)
	}
	var chain Chain
	if inside := chain.Inside(strings.Repeat("x", 1<<20)); len(inside) > 20 || len(inside) == 0 {
		t.Fatalf("a 1 MiB message got %d inside boundaries", len(inside))
	}
	whole := 0
	for _, boundary := range first {
		if !boundary.Inside {
			whole++
		}
	}
	if whole != 2 || NewConversation(Outline(decode(t, `{"messages":[{"role":"system","content":"`+doc+`"},{"role":"user","content":"q"}]}`))).headBytes == 0 {
		t.Fatal("inside boundaries changed how whole messages are counted")
	}
}

func TestTheSharedHeadEndsAtTheLastSystemMessage(t *testing.T) {
	doc := strings.Repeat("clause ", 2000)
	conversation := NewConversation(Outline(decode(t, `{"messages":[{"role":"system","content":"rules"},{"role":"user","content":"`+doc+`"},{"role":"assistant","content":"ok"}]}`)))
	system := OfBody(decode(t, `{"messages":[{"role":"system","content":"rules"}]}`))
	if conversation.headBytes != system[0].Bytes || !conversation.Returning {
		t.Fatalf("the head ends at %d bytes, the system message at %d", conversation.headBytes, system[0].Bytes)
	}
}
