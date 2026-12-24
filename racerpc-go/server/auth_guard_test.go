package server

import (
	"context"
	"strings"
	"testing"
)

// 未配置认证时的启动兜底：require-auth 打开必须启动失败，默认放行。
func TestStartFailsWhenAuthenticationIsRequired(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetRequireAuthentication(true)
	err := srv.Start()
	if err == nil {
		_ = srv.Shutdown(context.Background())
		t.Fatal("expected Start to fail when authentication is required but no authenticator is set")
	}
	if !strings.Contains(err.Error(), "authentication is required") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestStartSucceedsWithoutAuthenticationByDefault(t *testing.T) {
	srv := New("127.0.0.1:0")
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
}

func TestRequireAuthenticationIsSatisfiedByAuthenticator(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetRequireAuthentication(true)
	srv.SetAuthenticator(StaticTokenAuthenticator(map[string]string{"token-a": "alice"}))
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
}
