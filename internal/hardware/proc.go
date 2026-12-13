package hardware

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
)

func procBytes(content []byte, label string) (uint64, error) {
	for line := range bytes.Lines(content) {
		fields := strings.Fields(string(line))
		if len(fields) != 3 || fields[0] != label || fields[2] != "kB" {
			continue
		}
		kibibytes, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0, fmt.Errorf("decode %s %w", label, err)
		}
		return kibibytes * 1024, nil
	}
	return 0, fmt.Errorf("%s not reported by the kernel", strings.TrimSuffix(label, ":"))
}
