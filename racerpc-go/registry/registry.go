// Package registry 提供服务注册中心 SPI，与 Java racerpc-registry-api 语义对齐。
//
// 接口：Registry / RegistryFactory
// 实现：StaticRegistry（进程内，联调用）、NacosRegistry（build tag: nacos）、
// ConsulRegistry、ZooKeeperRegistry
package registry

// ConsistencyLevel 一致性级别，与 Java ConsistencyLevel 对齐。
type ConsistencyLevel int

const (
	AP ConsistencyLevel = 1 // 可用性优先，临时实例
	CP ConsistencyLevel = 2 // 强一致，持久实例
)

// InstanceInfo 注册实例信息。
type InstanceInfo struct {
	ServiceKey    string // group/interface:version
	Host          string
	Port          int
	TransportType string  // native | grpc
	Weight        float64 // 默认 1，支持小数
	Metadata      map[string]string
}

// Address 唯一标识 host:port
func (i InstanceInfo) Address() string {
	return i.Host + ":" + itoa(i.Port)
}

// RegisterOptions 注册选项。
type RegisterOptions struct {
	ConsistencyLevel ConsistencyLevel
	Ephemeral        bool // AP=临时(true)，CP=持久(false)
}

// DefaultRegisterOptions AP + 临时实例。
func DefaultRegisterOptions() RegisterOptions {
	return RegisterOptions{ConsistencyLevel: AP, Ephemeral: true}
}

// SubscribeOptions 订阅选项。
type SubscribeOptions struct {
	ConsistencyLevel ConsistencyLevel
}

// NotifyListener 服务实例变更监听器。
type NotifyListener func(serviceKey string, instances []InstanceInfo)

// RegistryConfig 注册中心配置。
type RegistryConfig struct {
	Type      string // nacos | zk | etcd | consul
	Address   string // 注册中心地址
	Namespace string
	Username  string
	Password  string
	Extra     map[string]string
}

// Registry 注册中心 SPI。所有实现必须支持本地缓存兜底：注册中心全挂时用缓存继续发现。
type Registry interface {
	Register(instance InstanceInfo, opts RegisterOptions) error
	Unregister(instance InstanceInfo) error
	Subscribe(serviceKey string, opts SubscribeOptions, listener NotifyListener) error
	Unsubscribe(serviceKey string)
	// List 当前实例列表（含本地缓存兜底）
	List(serviceKey string) []InstanceInfo
	Close()
}

// Subscription 表示一次订阅。Unsubscribe 只移除本次订阅，同一服务键上的
// 其他监听器与底层注册中心订阅不受影响。
type Subscription interface {
	Unsubscribe()
}

// SubscriptionRegistry 是 Registry 的可选扩展：订阅返回句柄，支持同一服务键
// 挂多个监听器并按句柄精确退订。未实现该接口的注册中心仍可使用
// Registry.Subscribe，退化为 Unsubscribe(serviceKey) 整键退订。
type SubscriptionRegistry interface {
	SubscribeWithHandle(serviceKey string, opts SubscribeOptions, listener NotifyListener) (Subscription, error)
}

type registrySubscription struct {
	unsubscribe func()
}

func (s *registrySubscription) Unsubscribe() {
	if s != nil && s.unsubscribe != nil {
		s.unsubscribe()
	}
}

func newSubscription(unsubscribe func()) Subscription {
	return &registrySubscription{unsubscribe: unsubscribe}
}

// RegistryFactory Registry SPI 工厂。
type RegistryFactory interface {
	Create(config RegistryConfig) (Registry, error)
	Type() string // nacos | zk | etcd | consul
}

// itoa 简易整数转字符串，避免引入 strconv 到接口文件（strconv 在具体实现里用）。
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := false
	if n < 0 {
		neg = true
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
