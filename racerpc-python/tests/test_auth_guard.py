"""未配置认证时的启动兜底：require_auth 打开必须启动失败，默认放行。"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from racerpc import server as srv_mod


class AuthenticationGuardTest(unittest.TestCase):
    def test_require_auth_without_authenticator_fails_start(self):
        srv = srv_mod.Server(("127.0.0.1", 0), require_auth=True)
        with self.assertRaises(RuntimeError) as ctx:
            srv.start()
        self.assertIn("authentication is required", str(ctx.exception))

    def test_setter_enables_the_guard(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.set_require_auth(True)
        with self.assertRaises(RuntimeError):
            srv.start()

    def test_default_starts_without_authenticator(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.start()
        self.addCleanup(srv.stop)
        self.assertFalse(srv.is_authentication_enabled())

    def test_require_auth_is_satisfied_by_authenticator(self):
        srv = srv_mod.Server(("127.0.0.1", 0), require_auth=True)
        srv.set_authenticator(lambda req: "caller")
        srv.start()
        self.addCleanup(srv.stop)
        self.assertTrue(srv.is_authentication_enabled())


if __name__ == "__main__":
    unittest.main()
