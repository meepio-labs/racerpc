# Test-only certificates

The PEM files in this directory exist only for the `NativeTlsTest` cases that
drive a real TLS handshake over loopback. They are self-signed by a throwaway
CA and must never be deployed.

| File | Purpose |
| --- | --- |
| `ca.crt` / `ca.key` | Throwaway CA used to sign both leaf certificates |
| `server.crt` / `server.key` | Server certificate, SAN `DNS:localhost, IP:127.0.0.1` |
| `client.crt` / `client.key` | Client certificate for mutual TLS cases |

The CA and leaf certificates carry SKI/AKI identifiers, CA/server key usage,
extended key usage, and SAN extensions so strict OpenSSL implementations accept
the chain without weakening verification.

Regenerate with `openssl` (RSA 2048, 3650 days) whenever the fixtures expire.
