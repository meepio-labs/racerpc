package server

import (
	"crypto/subtle"
	"errors"

	"github.com/meepio-labs/racerpc/racerpc-go/errcode"
	"github.com/meepio-labs/racerpc/racerpc-go/frame"
)

// AuthRequest 是一次入站调用的只读快照。Caller/Token 来自 attachments，
// 在认证通过前只是调用方声明，不能作为授权依据。
type AuthRequest struct {
	ServiceKey string
	MethodName string
	Protocol   string
	Caller     string
	Token      string
	Metadata   map[string]string
}

// Authenticator 校验调用方身份并返回可信主体名。error 非空时回 UNAUTHORIZED。
// 实现必须快速、无阻塞；需要远程校验时请在实现内部缓存结果。
type Authenticator func(AuthRequest) (string, error)

// AccessPolicy 对已认证主体做服务/方法级授权。返回 false 时回 FORBIDDEN。
// nil 表示允许任意已认证调用方。
type AccessPolicy func(principal string, req AuthRequest) bool

// SetAuthenticator 启用调用方认证；传 nil 关闭认证（默认）。
// 覆盖 unary、server-streaming 与 bidi 入站。
func (s *Server) SetAuthenticator(a Authenticator) {
	s.mu.Lock()
	s.authenticator = a
	s.mu.Unlock()
}

// SetAccessPolicy 设置认证通过后的授权策略；nil 表示允许任意已认证调用方。
func (s *Server) SetAccessPolicy(p AccessPolicy) {
	s.mu.Lock()
	s.accessPolicy = p
	s.mu.Unlock()
}

// AuthenticationEnabled 报告是否启用了认证。
func (s *Server) AuthenticationEnabled() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.authenticator != nil
}

// SetRequireAuthentication 要求 Start 前必须配置 Authenticator。
// 打开后未配置认证时 Start 返回错误，避免无认证实例静默对外提供服务。
func (s *Server) SetRequireAuthentication(require bool) {
	s.mu.Lock()
	s.requireAuth = require
	s.mu.Unlock()
}

// SetWarnOnDisabledAuthentication 控制未配置认证时是否在启动阶段打告警，默认开启。
func (s *Server) SetWarnOnDisabledAuthentication(warn bool) {
	s.mu.Lock()
	s.warnOnDisabledAuth = warn
	s.mu.Unlock()
}

// checkAuthentication 在监听之前执行一次准入兜底。
func (s *Server) checkAuthentication() error {
	s.mu.RLock()
	auth := s.authenticator
	require := s.requireAuth
	warn := s.warnOnDisabledAuth
	s.mu.RUnlock()
	if auth != nil {
		return nil
	}
	if require {
		return errors.New("authentication is required but no Authenticator is set;" +
			" call SetAuthenticator or turn require-auth off")
	}
	if warn {
		s.log().Warn("rpc server starts without authentication",
			"addr", s.addr,
			"hint", "call SetAuthenticator or enable require-auth to enforce it")
	}
	return nil
}

// StaticTokenAuthenticator 返回本地 token -> principal 映射认证器。
// 适合接入初期与测试；生产可替换为 JWT/OAuth 校验实现。
func StaticTokenAuthenticator(principalsByToken map[string]string) Authenticator {
	return func(req AuthRequest) (string, error) {
		if req.Token == "" {
			return "", errors.New("missing authToken")
		}
		for token, principal := range principalsByToken {
			if subtle.ConstantTimeCompare([]byte(req.Token), []byte(token)) == 1 {
				return principal, nil
			}
		}
		return "", errors.New("invalid authToken")
	}
}

// authorize 执行认证与授权。返回 (principal, errorCode, message)；code 为空表示通过。
// 认证器 panic 也收敛为 UNAUTHORIZED，避免坏插件拖垮连接。
func (s *Server) authorize(f *frame.Frame, service, method string) (principal, code, message string) {
	s.mu.RLock()
	auth := s.authenticator
	policy := s.accessPolicy
	s.mu.RUnlock()
	if auth == nil {
		return "", "", ""
	}
	defer func() {
		if r := recover(); r != nil {
			principal, code, message = "", errcode.UNAUTHORIZED, "authentication failed"
		}
	}()
	metadata := f.Attachments
	if metadata == nil {
		metadata = map[string]string{}
	}
	req := AuthRequest{
		ServiceKey: service,
		MethodName: method,
		Protocol:   "native",
		Caller:     metadata["caller"],
		Token:      metadata["authToken"],
		Metadata:   metadata,
	}
	principal, err := auth(req)
	if err != nil {
		return "", errcode.UNAUTHORIZED, err.Error()
	}
	if principal == "" {
		return "", errcode.UNAUTHORIZED, "authentication rejected"
	}
	if policy != nil && !policy(principal, req) {
		return "", errcode.FORBIDDEN,
			"caller " + principal + " cannot invoke " + service + "#" + method
	}
	return principal, "", ""
}
