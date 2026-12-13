package tesserav1

const (
	ProtocolVersion = 1
	MaxMessageBytes = 64 << 10
	MaxPromptBytes  = 1 << 20
	MaxStartBytes   = MaxPromptBytes + MaxMessageBytes
)
