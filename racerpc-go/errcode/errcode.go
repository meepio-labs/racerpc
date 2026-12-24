// Package errcode 定义跨语言 RPC 错误码。
//
// 错误码在线路层 RpcResponseWire.errorCode 以大写下划线字符串传输，
// 四语言（Java/Go/Python/Node）必须保持一致。Java RpcErrorCode enum 为权威来源，
// 本表与之逐字对齐。新增码须同时改四端 + docs/error-codes.md 黄金清单。
package errcode

const (
	// TIMEOUT 调用级超时（consumer 侧等待响应超时）。对齐 Java RpcErrorCode.TIMEOUT。
	TIMEOUT = "TIMEOUT"
	// NO_PROVIDER 注册中心无可用 Provider。对齐 Java RpcErrorCode.NO_PROVIDER。
	NO_PROVIDER = "NO_PROVIDER"
	// SERIALIZE 序列化/反序列化失败。对齐 Java RpcErrorCode.SERIALIZE。
	SERIALIZE = "SERIALIZE"
	// NETWORK 网络层错误（连接断开、draining 摘流）。对齐 Java RpcErrorCode.NETWORK。
	NETWORK = "NETWORK"
	// LIMIT 限流/背压命中（Provider 端 inflight 满或令牌桶耗尽）。对齐 Java RpcErrorCode.LIMIT。
	LIMIT = "LIMIT"
	// CIRCUIT consumer 端熔断开路短路。对齐 Java RpcErrorCode.CIRCUIT。
	CIRCUIT = "CIRCUIT"
	// BAD_REQUEST 请求非法（方法不存在、参数解析失败）。对齐 Java RpcErrorCode.BAD_REQUEST。
	BAD_REQUEST = "BAD_REQUEST"
	// UNAUTHORIZED 调用方未通过身份认证（缺失或非法 token）。对齐 Java RpcErrorCode.UNAUTHORIZED。
	UNAUTHORIZED = "UNAUTHORIZED"
	// FORBIDDEN 调用方已认证但无权访问该服务/方法。对齐 Java RpcErrorCode.FORBIDDEN。
	FORBIDDEN = "FORBIDDEN"
	// UNKNOWN 业务异常或未归类错误。对齐 Java RpcErrorCode.UNKNOWN。
	UNKNOWN = "UNKNOWN"
)

// All 返回全部合法错误码（与 docs/error-codes.md 黄金清单逐字一致）。
// 跨语言一致性测试以此为基准导出比对。
var All = []string{
	TIMEOUT, NO_PROVIDER, SERIALIZE, NETWORK, LIMIT, CIRCUIT, BAD_REQUEST, UNAUTHORIZED, FORBIDDEN, UNKNOWN,
}

// IsValid 报告 code 是否为合法错误码。
func IsValid(code string) bool {
	for _, c := range All {
		if c == code {
			return true
		}
	}
	return false
}

// Normalize 校验 code；非法时返回 UNKNOWN（防漂移：未知码不应上线）。
func Normalize(code string) string {
	if IsValid(code) {
		return code
	}
	return UNKNOWN
}
