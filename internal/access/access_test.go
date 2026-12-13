package access

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

type openCluster struct {
	tesserav1.UnimplementedClusterServiceServer
	tesserav1.UnimplementedWorkerServiceServer
}

func (openCluster) ListWorkers(context.Context, *tesserav1.ListWorkersRequest) (*tesserav1.ListWorkersResponse, error) {
	return &tesserav1.ListWorkersResponse{}, nil
}

func (openCluster) Connect(grpc.BidiStreamingServer[tesserav1.ConnectRequest, tesserav1.ConnectResponse]) error {
	return nil
}

func create(t *testing.T) (*Coordinator, string) {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "state")
	c, err := LoadOrCreate(directory)
	if err != nil {
		t.Fatal(err)
	}
	return c, directory
}

func serve(t *testing.T, c *Coordinator) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(c.ServerOptions()...)
	tesserav1.RegisterClusterServiceServer(server, openCluster{})
	tesserav1.RegisterWorkerServiceServer(server, openCluster{})
	grpc_health_v1.RegisterHealthServer(server, health.NewServer())
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

func call(t *testing.T, address string, options ...grpc.DialOption) (list, connect, healthy codes.Code) {
	t.Helper()
	connection, err := grpc.NewClient(address, options...)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	_, listErr := tesserav1.NewClusterServiceClient(connection).ListWorkers(t.Context(), &tesserav1.ListWorkersRequest{})
	stream, connectErr := tesserav1.NewWorkerServiceClient(connection).Connect(t.Context())
	if connectErr == nil {
		_, connectErr = stream.Recv()
		if connectErr != nil && connectErr.Error() == "EOF" {
			connectErr = nil
		}
	}
	_, healthErr := grpc_health_v1.NewHealthClient(connection).Check(t.Context(), &grpc_health_v1.HealthCheckRequest{})
	return status.Code(listErr), status.Code(connectErr), status.Code(healthErr)
}

func TestEachTokenOpensOnlyItsOwnMethods(t *testing.T) {
	c, _ := create(t)
	stranger, _ := create(t)
	address := serve(t, c)
	guessed := Token{fingerprint: c.worker.fingerprint, secret: strings.Repeat("A", 52)}
	for name, test := range map[string]struct {
		options                []grpc.DialOption
		list, connect, healthy codes.Code
	}{
		"admin":       {c.admin.DialOptions(), codes.OK, codes.Unauthenticated, codes.OK},
		"worker":      {c.worker.DialOptions(), codes.Unauthenticated, codes.OK, codes.OK},
		"guessed":     {guessed.DialOptions(), codes.Unauthenticated, codes.Unauthenticated, codes.OK},
		"no token":    {c.admin.DialOptions()[:1], codes.Unauthenticated, codes.Unauthenticated, codes.OK},
		"wrong key":   {stranger.admin.DialOptions(), codes.Unavailable, codes.Unavailable, codes.Unavailable},
		"unencrypted": {[]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, codes.Unavailable, codes.Unavailable, codes.Unavailable},
	} {
		t.Run(name, func(t *testing.T) {
			list, connect, healthy := call(t, address, test.options...)
			if list != test.list || connect != test.connect || healthy != test.healthy {
				t.Fatalf("got list=%v connect=%v health=%v", list, connect, healthy)
			}
		})
	}
}

func TestCredentialsSurviveRestart(t *testing.T) {
	first, directory := create(t)
	second, err := LoadOrCreate(directory)
	if err != nil {
		t.Fatal(err)
	}
	if first.worker != second.worker || first.admin != second.admin || first.worker == first.admin {
		t.Fatal("tokens changed after a restart or are shared")
	}
	if list, _, _ := call(t, serve(t, second), first.admin.DialOptions()...); list != codes.OK {
		t.Fatalf("a token from before the restart got %v", list)
	}
}

func TestUnsafeStateIsRefused(t *testing.T) {
	for name, damage := range map[string]func(directory string) error{
		"readable key":   func(d string) error { return os.Chmod(filepath.Join(d, keyFile), 0o644) },
		"readable token": func(d string) error { return os.Chmod(filepath.Join(d, WorkerTokenFile), 0o640) },
		"empty token":    func(d string) error { return os.WriteFile(filepath.Join(d, AdminTokenFile), nil, 0o600) },
		"damaged key":    func(d string) error { return os.WriteFile(filepath.Join(d, keyFile), []byte("x"), 0o600) },
		"replaced key":   func(d string) error { return os.Remove(filepath.Join(d, keyFile)) },
	} {
		t.Run(name, func(t *testing.T) {
			_, directory := create(t)
			if err := damage(directory); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadOrCreate(directory); err == nil {
				t.Fatal("unsafe state was accepted")
			}
		})
	}
}

func TestTokenIsNotPrinted(t *testing.T) {
	c, _ := create(t)
	for _, format := range []string{"%v", "%+v", "%s"} {
		if text := fmt.Sprintf(format, c.admin); strings.Contains(text, c.admin.secret) {
			t.Fatalf("%s exposes the secret", format)
		}
	}
}

func FuzzParseToken(f *testing.F) {
	f.Add("tessera1." + strings.Repeat("ab", 32) + "." + strings.Repeat("A", 52))
	f.Add("tessera1..")
	f.Fuzz(func(t *testing.T, text string) {
		token, err := ParseToken(text)
		if err != nil {
			return
		}
		if again, err := ParseToken(token.encode()); err != nil || again != token {
			t.Fatalf("token does not survive encoding: %v", err)
		}
	})
}
