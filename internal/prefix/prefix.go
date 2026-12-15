package prefix

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
)

const KeyBytes = 16

type Key [KeyBytes]byte

type Boundary struct {
	Key   Key `json:"key"`
	Bytes int `json:"bytes"`
}

type Chain struct {
	state [sha256.Size]byte
	bytes int
}

func (c *Chain) Add(role, content string) Boundary {
	digest := sha256.New()
	digest.Write(c.state[:])
	for _, part := range []string{role, content} {
		digest.Write(binary.BigEndian.AppendUint64(nil, uint64(len(part))))
		digest.Write([]byte(part))
	}
	digest.Sum(c.state[:0])
	c.bytes += len(content)
	return Boundary{Key: Key(c.state[:KeyBytes]), Bytes: c.bytes}
}

func (k Key) MarshalText() ([]byte, error) {
	return hex.AppendEncode(nil, k[:]), nil
}

func (k *Key) UnmarshalText(text []byte) error {
	decoded, err := hex.DecodeString(string(text))
	if err != nil || len(decoded) != KeyBytes {
		return fmt.Errorf("conversation key %q is malformed", text)
	}
	*k = Key(decoded)
	return nil
}

type Conversation struct {
	Boundaries []Boundary
	Returning  bool
	headBytes  int
}

func NewConversation(boundaries []Boundary, parts []Part) Conversation {
	c := Conversation{Boundaries: boundaries}
	spoken, messages := false, 0
	for _, part := range parts {
		if part.Group != Messages {
			continue
		}
		c.Returning = c.Returning || part.Role == AssistantRole
		spoken = spoken || part.Role != SystemRole
		if spoken {
			messages++
		}
	}
	if head := len(boundaries) - messages; head > 0 {
		c.headBytes = boundaries[head-1].Bytes
	}
	return c
}

func (c Conversation) CanReplace(known []Boundary) (shared, lost int, worthwhile bool) {
	shared, lost = Shared(known, c.Boundaries)
	pushedOut := c.Returning && shared <= c.headBytes
	return shared, lost, shared > lost && !pushedOut
}

func Shared(known, wanted []Boundary) (shared, rest int) {
	if len(known) == 0 {
		return 0, 0
	}
	for i := range min(len(known), len(wanted)) {
		if known[i].Key != wanted[i].Key {
			break
		}
		shared = known[i].Bytes
	}
	return shared, known[len(known)-1].Bytes - shared
}
