package access

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

const (
	tokenPrefix   = "tessera1"
	authorization = "authorization"
	bearer        = "Bearer "
)

var (
	errWrongCoordinator = errors.New("coordinator key does not match the token")
	secretPattern       = regexp.MustCompile(`^[A-Z2-7]{26,128}$`)
)

type Token struct {
	fingerprint [sha256.Size]byte
	secret      string
	worker      string
}

func ParseToken(text string) (Token, error) {
	parts := strings.Split(strings.TrimSpace(text), ".")
	if len(parts) < 3 || len(parts) > 4 || parts[0] != tokenPrefix || !secretPattern.MatchString(parts[2]) {
		return Token{}, errors.New("token is malformed")
	}
	worker := ""
	if len(parts) == 4 {
		worker = parts[3]
	}
	if len(parts) == 4 && !tesserav1.ValidIdentifier(worker) {
		return Token{}, errors.New("token is malformed")
	}
	fingerprint, err := hex.DecodeString(parts[1])
	if err != nil || len(fingerprint) != sha256.Size {
		return Token{}, errors.New("token is malformed")
	}
	return Token{fingerprint: [sha256.Size]byte(fingerprint), secret: parts[2], worker: worker}, nil
}

func ReadTokenFile(path string) (Token, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return Token{}, fmt.Errorf("read token: %w", err)
	}
	token, err := ParseToken(string(content))
	if err != nil {
		return Token{}, fmt.Errorf("read token %s: %w", path, err)
	}
	return token, nil
}

func (t Token) encode() string {
	parts := []string{tokenPrefix, hex.EncodeToString(t.fingerprint[:]), t.secret}
	if t.worker != "" {
		parts = append(parts, t.worker)
	}
	return strings.Join(parts, ".")
}

func (t Token) Encode() string { return t.encode() }

func (t Token) Worker() string { return t.worker }

func (t Token) String() string { return "[redacted token]" }

func (t Token) DialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			MinVersion:         tls.VersionTLS13,
			InsecureSkipVerify: true,
			VerifyConnection:   t.verifyCoordinator,
		})),
		grpc.WithPerRPCCredentials(bearerCredentials(t.secret)),
	}
}

func (t Token) verifyCoordinator(state tls.ConnectionState) error {
	if len(state.PeerCertificates) == 0 || fingerprintOf(state.PeerCertificates[0]) != t.fingerprint {
		return errWrongCoordinator
	}
	return nil
}

func fingerprintOf(certificate *x509.Certificate) [sha256.Size]byte {
	return sha256.Sum256(certificate.RawSubjectPublicKeyInfo)
}

type bearerCredentials string

func (b bearerCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{authorization: bearer + string(b)}, nil
}

func (bearerCredentials) RequireTransportSecurity() bool { return true }
