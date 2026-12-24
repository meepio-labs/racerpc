#!/usr/bin/env python3
"""真实 Nacos 跨语言验收使用的 Python runner。

配置全部从环境变量读取，避免把账号密码放进子进程命令行。
"""
import os
import sys


ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from racerpc.registry import (  # noqa: E402
    AP, InstanceInfo, RegisterOptions, RegistryConfig, StaticRegistry,
)
from racerpc.registry.nacos import NacosRegistryFactory  # noqa: E402


def env_or(key, fallback):
    value = (os.environ.get(key) or "").strip()
    return value or fallback


def registry_config():
    return RegistryConfig(
        type="nacos",
        address=os.environ.get("RACERPC_NACOS_ADDR", ""),
        namespace=os.environ.get("RACERPC_NACOS_NAMESPACE", ""),
        username=os.environ.get("RACERPC_NACOS_USERNAME", ""),
        password=os.environ.get("RACERPC_NACOS_PASSWORD", ""),
        extra={
            "group": env_or("RACERPC_NACOS_GROUP", "DEFAULT_GROUP"),
            "cluster": env_or("RACERPC_NACOS_CLUSTER", "DEFAULT"),
            "log_level": os.environ.get("RACERPC_NACOS_LOG_LEVEL", ""),
        },
    )


def fail(message):
    sys.stderr.write("NACOS_SMOKE_FAILED python: %s\n" % message)
    raise SystemExit(1)


def register_hold(args):
    if len(args) != 4:
        usage()
    service_key, host, port_text, weight_text = args
    try:
        port = int(port_text)
        weight = float(weight_text)
    except ValueError:
        fail("invalid port or weight")
    if port <= 0 or port > 65535 or weight <= 0:
        fail("invalid port or weight")

    instance = InstanceInfo(
        service_key=service_key,
        host=host,
        port=port,
        transport_type=env_or("RACERPC_NACOS_TRANSPORT", "native"),
        weight=weight,
        metadata={"sdk": "python", "run": os.environ.get("RACERPC_NACOS_RUN_ID", "")},
    )
    registry = NacosRegistryFactory().create(registry_config())
    try:
        registry.register(instance, RegisterOptions(consistency_level=AP, ephemeral=True))
        print("READY python %s" % instance.address(), flush=True)
        sys.stdin.read()
        registry.unregister(instance)
        print("UNREGISTERED python %s" % instance.address(), flush=True)
    finally:
        registry.close()


def discover(args):
    if len(args) != 1:
        usage()
    service_key = args[0]
    registry = NacosRegistryFactory().create(registry_config())
    try:
        instances = registry.list(service_key)
        verify_instances(instances)
        print("DISCOVERY_OK python count=%d" % len(instances))
    finally:
        registry.close()


def verify_instances(instances):
    expected_count = None
    raw_count = (os.environ.get("RACERPC_NACOS_EXPECT_INSTANCES") or "").strip()
    if raw_count:
        try:
            expected_count = int(raw_count)
        except ValueError:
            fail("invalid RACERPC_NACOS_EXPECT_INSTANCES %r" % raw_count)
    if expected_count is not None and len(instances) != expected_count:
        fail("instance count %d, want %d: %s" % (
            len(instances), expected_count, summarize(instances)))

    expected_sdks = {item.strip() for item in
                     (os.environ.get("RACERPC_NACOS_EXPECT_SDKS") or "").split(",")
                     if item.strip()}
    run_id = os.environ.get("RACERPC_NACOS_RUN_ID", "")
    seen = set()
    for instance in instances:
        if instance.weight <= 0:
            fail("non-positive weight for %s" % instance.address())
        if not instance.transport_type:
            fail("missing transportType for %s" % instance.address())
        sdk = instance.metadata.get("sdk", "")
        seen.add(sdk)
        if run_id and instance.metadata.get("run") != run_id:
            fail("run id %r for %s, want %r" % (
                instance.metadata.get("run"), instance.address(), run_id))
    missing = expected_sdks - seen
    if missing:
        fail("sdk %s missing from %s" % (sorted(missing), summarize(instances)))


def summarize(instances):
    return "[%s]" % ", ".join(sorted(
        "%s(sdk=%s,w=%s,t=%s)" % (
            item.address(), item.metadata.get("sdk", ""), item.weight, item.transport_type)
        for item in instances))


def static_check():
    registry = StaticRegistry()
    try:
        registry.register(InstanceInfo(service_key="static-check", host="127.0.0.1",
                                       port=18081, weight=0.5))
        registry.register(InstanceInfo(service_key="static-check", host="127.0.0.1",
                                       port=18082, weight=1.5))
        assert_count(registry.list("static-check"), 2)
        registry.unregister(InstanceInfo(service_key="static-check", host="127.0.0.1", port=18081))
        assert_count(registry.list("static-check"), 1)
        registry.unregister(InstanceInfo(service_key="static-check", host="127.0.0.1", port=18082))
        assert_count(registry.list("static-check"), 0)
        print("STATIC_OK python")
    finally:
        registry.close()


def assert_count(instances, want):
    if len(instances) != want:
        fail("static registry count %d, want %d" % (len(instances), want))


def usage():
    sys.stderr.write(
        "usage: nacos_smoke.py static-check | register-hold <serviceKey> <host> <port> <weight> "
        "| discover <serviceKey>\n")
    raise SystemExit(2)


def main():
    if len(sys.argv) < 2:
        usage()
    command = sys.argv[1]
    if command == "static-check":
        static_check()
    elif command == "register-hold":
        register_hold(sys.argv[2:])
    elif command == "discover":
        discover(sys.argv[2:])
    else:
        usage()


if __name__ == "__main__":
    main()
