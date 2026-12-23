//go:build nacos

package registry

import (
	"testing"

	"github.com/nacos-group/nacos-sdk-go/v2/model"
)

func TestConvertNacosKeepsFractionalWeight(t *testing.T) {
	insts := []model.Instance{{Ip: "127.0.0.1", Port: 8080, Weight: 0.5,
		Metadata: map[string]string{"transportType": "native"}}}
	infos := convertNacos(insts, "svc")
	if len(infos) != 1 {
		t.Fatalf("expect 1 instance, got %d", len(infos))
	}
	if infos[0].Weight != 0.5 {
		t.Fatalf("expect weight 0.5, got %v", infos[0].Weight)
	}
	if infos[0].TransportType != "native" {
		t.Fatalf("expect transportType native, got %q", infos[0].TransportType)
	}
}
