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
