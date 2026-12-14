package tesserav1

import "regexp"

const (
	ProtocolVersion = 1
	MaxMessageBytes = 64 << 10
	MaxPromptBytes  = 1 << 20
	MaxAnswerBytes  = 1 << 20
	MaxStartBytes   = MaxPromptBytes + MaxMessageBytes
	MaxRemembered   = 1024
)

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

func ValidIdentifier(text string) bool { return identifier.MatchString(text) }
