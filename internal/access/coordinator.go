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
	"encoding/hex"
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
	workersFolder   = "workers"
)

type Coordinator struct {
	directory   string
	shared      bool
	certificate tls.Certificate
	worker      Token
	admin       Token
	apiKey      string
}

func LoadOrCreate(directory string, allowSharedWorkerToken bool) (*Coordinator, error) {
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
	c := &Coordinator{directory: directory, shared: allowSharedWorkerToken, certificate: certificate}
	if c.admin, err = loadOrCreateToken(filepath.Join(directory, AdminTokenFile), fingerprintOf(leaf)); err != nil {
		return nil, err
	}
	if allowSharedWorkerToken {
		if c.worker, err = loadOrCreateToken(filepath.Join(directory, WorkerTokenFile), fingerprintOf(leaf)); err != nil {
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
			ctx, err := c.authorize(ctx, info.FullMethod)
			if err != nil {
				return nil, err
			}
			return handler(ctx, request)
		}),
		grpc.StreamInterceptor(func(server any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			ctx, err := c.authorize(stream.Context(), info.FullMethod)
			if err != nil {
				return err
			}
			return handler(server, &authorizedStream{ServerStream: stream, ctx: ctx})
		}),
	}
}

type authorizedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *authorizedStream) Context() context.Context { return s.ctx }

type grantKey struct{}

type grant struct {
	worker    string
	hash      [sha256.Size]byte
	directory string
}

func WorkerID(ctx context.Context) (string, bool) {
	held, found := ctx.Value(grantKey{}).(grant)
	return held.worker, found
}

func StillValid(ctx context.Context) bool {
	held, found := ctx.Value(grantKey{}).(grant)
	if !found {
		return true
	}
	stored, err := readWorkerHash(held.directory, held.worker)
	return err == nil && subtle.ConstantTimeCompare(stored[:], held.hash[:]) == 1
}

func (c *Coordinator) authorize(ctx context.Context, method string) (context.Context, error) {
	worker := false
	switch method {
	case grpc_health_v1.Health_Check_FullMethodName:
		return ctx, nil
	case tesserav1.WorkerService_Connect_FullMethodName, tesserav1.WorkerService_Run_FullMethodName:
		worker = true
	case tesserav1.ClusterService_ListWorkers_FullMethodName, tesserav1.ClusterService_ListTurns_FullMethodName:
	default:
		return ctx, status.Error(codes.PermissionDenied, "method is not available")
	}
	values := metadata.ValueFromIncomingContext(ctx, authorization)
	if len(values) != 1 {
		return ctx, status.Error(codes.Unauthenticated, "a token is required")
	}
	secret, found := strings.CutPrefix(values[0], bearer)
	denied := status.Error(codes.Unauthenticated, "token is not valid for this request")
	if !found {
		return ctx, denied
	}
	if !worker {
		if subtle.ConstantTimeCompare([]byte(secret), []byte(c.admin.secret)) != 1 {
			return ctx, denied
		}
		return ctx, nil
	}
	if c.shared && subtle.ConstantTimeCompare([]byte(secret), []byte(c.worker.secret)) == 1 {
		return ctx, nil
	}
	held, found := c.findWorker(secret)
	if !found {
		return ctx, denied
	}
	return context.WithValue(ctx, grantKey{}, held), nil
}

func (c *Coordinator) findWorker(secret string) (grant, bool) {
	hash := sha256.Sum256([]byte(secret))
	names, err := ListWorkerTokens(c.directory)
	if err != nil {
		return grant{}, false
	}
	for _, name := range names {
		stored, err := readWorkerHash(c.directory, name)
		if err == nil && subtle.ConstantTimeCompare(stored[:], hash[:]) == 1 {
			return grant{worker: name, hash: hash, directory: c.directory}, true
		}
	}
	return grant{}, false
}

func CreateWorkerToken(directory, worker string) (Token, error) {
	if !tesserav1.ValidIdentifier(worker) {
		return Token{}, fmt.Errorf("worker identity %q must be 1 to 64 letters, digits, dots, dashes or underscores", worker)
	}
	if err := os.MkdirAll(filepath.Join(directory, workersFolder), 0o700); err != nil {
		return Token{}, fmt.Errorf("create worker token directory: %w", err)
	}
	key, err := loadOrCreateKey(filepath.Join(directory, keyFile))
	if err != nil {
		return Token{}, err
	}
	_, leaf, err := selfSign(key)
	if err != nil {
		return Token{}, err
	}
	token := Token{fingerprint: fingerprintOf(leaf), secret: rand.Text() + rand.Text(), worker: worker}
	hash := sha256.Sum256([]byte(token.secret))
	path := filepath.Join(directory, workersFolder, worker)
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return Token{}, fmt.Errorf("replace worker token: %w", err)
	}
	return token, writePrivate(path, []byte(hex.EncodeToString(hash[:])+"\n"))
}

func RevokeWorkerToken(directory, worker string) error {
	if !tesserav1.ValidIdentifier(worker) {
		return fmt.Errorf("worker identity %q is not valid", worker)
	}
	if err := os.Remove(filepath.Join(directory, workersFolder, worker)); err != nil {
		return fmt.Errorf("revoke worker token: %w", err)
	}
	return nil
}

func ListWorkerTokens(directory string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(directory, workersFolder))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list worker tokens: %w", err)
	}
	var names []string
	for _, entry := range entries {
		if entry.Type().IsRegular() && tesserav1.ValidIdentifier(entry.Name()) {
			names = append(names, entry.Name())
		}
	}
	return names, nil
}

func readWorkerHash(directory, worker string) ([sha256.Size]byte, error) {
	var hash [sha256.Size]byte
	content, err := readPrivate(filepath.Join(directory, workersFolder, worker))
	if err != nil {
		return hash, err
	}
	decoded, err := hex.DecodeString(strings.TrimSpace(string(content)))
	if err != nil || len(decoded) != sha256.Size {
		return hash, fmt.Errorf("worker token record for %s is damaged", worker)
	}
	return [sha256.Size]byte(decoded), nil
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
