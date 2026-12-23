package client

import (
	"crypto/tls"
	"crypto/x509"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

func TestMutualTLSUnarySelfLoop(t *testing.T) {
	serverConfig, clientConfig := loadTestTLSConfigs(t)
	srv := startTLSEchoServer(t, serverConfig)

	cli, err := DialWithConfig(srv.Addr(), Config{TLSConfig: clientConfig})
	if err != nil {
		t.Fatalf("TLS dial: %v", err)
	}
	defer cli.Close()

	resp := callEcho(t, cli, "tls")
	if resp.GetMessage() != "tls" || resp.GetFrom() != "go-tls-server" {
		t.Fatalf("unexpected response: %+v", resp)
	}
}

func TestMutualTLSReconnectReusesTLSConfig(t *testing.T) {
	serverConfig, clientConfig := loadTestTLSConfigs(t)
	srv := startTLSEchoServer(t, serverConfig)

	cli, err := DialWithConfig(srv.Addr(), Config{
		AutoReconnect:      true,
		ReconnectInitial:   20 * time.Millisecond,
		ReconnectMax:       200 * time.Millisecond,
		DefaultCallTimeout: 2 * time.Second,
		TLSConfig:          clientConfig,
	})
	if err != nil {
		t.Fatalf("TLS dial: %v", err)
	}
	defer cli.Close()
	_ = callEcho(t, cli, "before")

	srv.DisconnectAll()
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		var resp pb.EchoResp
		lastErr = cli.Call("default/demo.EchoService:1.0.0", "echo",
			[]proto.Message{&pb.EchoReq{Message: "after"}}, &resp)
		if lastErr == nil && resp.GetMessage() == "after" {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("TLS reconnect did not recover within 3s, lastErr=%v", lastErr)
}

func startTLSEchoServer(t *testing.T, serverConfig *tls.Config) *server.Server {
	t.Helper()
	srv := server.New("127.0.0.1:0")
	srv.SetTLSConfig(serverConfig)
	srv.Register("default/demo.EchoService:1.0.0", "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			var req pb.EchoReq
			if err := proto.Unmarshal(paramBytes[0], &req); err != nil {
				return nil, err
			}
			return &pb.EchoResp{Message: req.GetMessage(), From: "go-tls-server"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}
	t.Cleanup(srv.Stop)
	return srv
}

func callEcho(t *testing.T, cli *Client, message string) *pb.EchoResp {
	t.Helper()
	var resp pb.EchoResp
	if err := cli.Call("default/demo.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: message}}, &resp); err != nil {
		t.Fatalf("TLS call: %v", err)
	}
	return &resp
}

func loadTestTLSConfigs(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	base := filepath.Join("..", "..", "testdata", "tls")
	caPEM, err := os.ReadFile(filepath.Join(base, "ca.crt"))
	if err != nil {
		t.Fatalf("read CA: %v", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("parse test CA")
	}
	serverCert, err := tls.LoadX509KeyPair(
		filepath.Join(base, "server.crt"), filepath.Join(base, "server.key"))
	if err != nil {
		t.Fatalf("load server certificate: %v", err)
	}
	clientCert, err := tls.LoadX509KeyPair(
		filepath.Join(base, "client.crt"), filepath.Join(base, "client.key"))
	if err != nil {
		t.Fatalf("load client certificate: %v", err)
	}

	serverConfig := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCert},
		ClientCAs:    roots,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	clientConfig := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		RootCAs:      roots,
		Certificates: []tls.Certificate{clientCert},
		ServerName:   "localhost",
	}
	return serverConfig, clientConfig
}
