package access

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

const (
	keyFile         = "coordinator.key"
	WorkerTokenFile = "worker.token"
	AdminTokenFile  = "admin.token"
	APIKeyFile      = "api.key"
)

type Coordinator struct {
	certificate tls.Certificate
	worker      Token
	admin       Token
	apiKey      string
}

func LoadOrCreate(directory string) (*Coordinator, error) {
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, fmt.Errorf("create coordinator state directory: %w", err)
	}
	key, err := loadOrCreateKey(filepath.Join(directory, keyFile))
	if err != nil {
		return nil, err
	}
	certificate, leaf, err := selfSign(key)
	if err != nil {
		return nil, err
	}
	c := &Coordinator{certificate: certificate}
	for name, target := range map[string]*Token{WorkerTokenFile: &c.worker, AdminTokenFile: &c.admin} {
		if *target, err = loadOrCreateToken(filepath.Join(directory, name), fingerprintOf(leaf)); err != nil {
			return nil, err
		}
	}
	if c.apiKey, err = loadOrCreateAPIKey(filepath.Join(directory, APIKeyFile)); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Coordinator) AuthorizeAPI(header string) bool {
	key, found := strings.CutPrefix(header, bearer)
	return found && subtle.ConstantTimeCompare([]byte(key), []byte(c.apiKey)) == 1
}

func (c *Coordinator) ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.Creds(credentials.NewTLS(&tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{c.certificate},
		})),
		grpc.UnaryInterceptor(func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if err := c.authorize(ctx, info.FullMethod); err != nil {
				return nil, err
			}
			return handler(ctx, request)
		}),
		grpc.StreamInterceptor(func(server any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if err := c.authorize(stream.Context(), info.FullMethod); err != nil {
				return err
			}
			return handler(server, stream)
		}),
	}
}

func (c *Coordinator) authorize(ctx context.Context, method string) error {
	var required Token
	switch method {
	case grpc_health_v1.Health_Check_FullMethodName:
		return nil
	case tesserav1.WorkerService_Connect_FullMethodName, tesserav1.WorkerService_Run_FullMethodName:
		required = c.worker
	case tesserav1.ClusterService_ListWorkers_FullMethodName:
		required = c.admin
	default:
		return status.Error(codes.PermissionDenied, "method is not available")
	}
	values := metadata.ValueFromIncomingContext(ctx, authorization)
	if len(values) != 1 {
		return status.Error(codes.Unauthenticated, "a token is required")
	}
	secret, found := strings.CutPrefix(values[0], bearer)
	if !found || subtle.ConstantTimeCompare([]byte(secret), []byte(required.secret)) != 1 {
		return status.Error(codes.Unauthenticated, "token is not valid for this request")
	}
	return nil
}

func loadOrCreateKey(path string) (*ecdsa.PrivateKey, error) {
	content, err := readPrivate(path)
	if errors.Is(err, fs.ErrNotExist) {
		return createKey(path)
	}
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(content)
	if block == nil {
		return nil, fmt.Errorf("decode coordinator key %s: no PEM data", path)
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("decode coordinator key %s: %w", path, err)
	}
	ecdsaKey, ok := key.(*ecdsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("decode coordinator key %s: unexpected key type %T", path, key)
	}
	return ecdsaKey, nil
}

func createKey(path string) (*ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate coordinator key: %w", err)
	}
	encoded, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("encode coordinator key: %w", err)
	}
	content := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encoded})
	return key, writePrivate(path, content)
}

func selfSign(key *ecdsa.PrivateKey) (tls.Certificate, *x509.Certificate, error) {
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "tessera coordinator"},
		NotBefore:    time.Unix(0, 0),
		NotAfter:     time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	encoded, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("create coordinator certificate: %w", err)
	}
	leaf, err := x509.ParseCertificate(encoded)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("read coordinator certificate: %w", err)
	}
	return tls.Certificate{Certificate: [][]byte{encoded}, PrivateKey: key, Leaf: leaf}, leaf, nil
}

func loadOrCreateToken(path string, fingerprint [sha256.Size]byte) (Token, error) {
	content, err := readPrivate(path)
	if errors.Is(err, fs.ErrNotExist) {
		token := Token{fingerprint: fingerprint, secret: rand.Text() + rand.Text()}
		return token, writePrivate(path, []byte(token.encode()+"\n"))
	}
	if err != nil {
		return Token{}, err
	}
	token, err := ParseToken(string(content))
	if err != nil {
		return Token{}, fmt.Errorf("read token %s: %w", path, err)
	}
	if token.fingerprint != fingerprint {
		return Token{}, fmt.Errorf("token %s belongs to a different coordinator key, remove it to create a new one", path)
	}
	return token, nil
}

func loadOrCreateAPIKey(path string) (string, error) {
	content, err := readPrivate(path)
	if errors.Is(err, fs.ErrNotExist) {
		key := rand.Text() + rand.Text()
		return key, writePrivate(path, []byte(key+"\n"))
	}
	if err != nil {
		return "", err
	}
	key := strings.TrimSpace(string(content))
	if !secretPattern.MatchString(key) {
		return "", fmt.Errorf("API key %s is malformed", path)
	}
	return key, nil
}

func readPrivate(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("read coordinator state: %w", err)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%s can be read by other users, run chmod 600 on it", path)
	}
	return os.ReadFile(path)
}

func writePrivate(path string, content []byte) error {
	temporary, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+"-*")
	if err != nil {
		return fmt.Errorf("save coordinator state: %w", err)
	}
	defer os.Remove(temporary.Name())
	_, writeErr := temporary.Write(content)
	if err := errors.Join(writeErr, temporary.Sync(), temporary.Close()); err != nil {
		return fmt.Errorf("save coordinator state: %w", err)
	}
	if err := os.Link(temporary.Name(), path); err != nil {
		return fmt.Errorf("save coordinator state: %w", err)
	}
	return nil
}
