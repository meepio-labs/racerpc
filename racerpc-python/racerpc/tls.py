"""Native transport TLS configuration aligned with Java NativeTlsConfig."""
import ssl


class TlsConfig:
    """PEM-based TLS settings shared by the native client and server.

    Configure cert_chain and private_key on the server. Clients normally only
    need trust_cert. Mutual TLS additionally configures a client certificate.
    Any configured value enables TLS; an empty configuration keeps plaintext.
    """

    def __init__(self, cert_chain=None, private_key=None, trust_cert=None,
                 require_client_auth=False, insecure_skip_verify=False,
                 server_name=None):
        self.cert_chain = _trim(cert_chain)
        self.private_key = _trim(private_key)
        self.trust_cert = _trim(trust_cert)
        self.require_client_auth = bool(require_client_auth)
        self.insecure_skip_verify = bool(insecure_skip_verify)
        self.server_name = _trim(server_name)
        if (self.cert_chain is None) != (self.private_key is None):
            raise ValueError("tls cert_chain and private_key must be configured together")
        if self.require_client_auth and self.trust_cert is None:
            raise ValueError("tls require_client_auth needs trust_cert")
        if self.insecure_skip_verify and self.trust_cert is not None:
            raise ValueError("tls trust_cert and insecure_skip_verify are mutually exclusive")

    @property
    def enabled(self):
        return (self.cert_chain is not None or self.trust_cert is not None
                or self.insecure_skip_verify)

    @property
    def has_certificate(self):
        return self.cert_chain is not None and self.private_key is not None

    def create_server_context(self):
        if not self.has_certificate:
            raise ValueError("tls server needs cert_chain and private_key")
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(self.cert_chain, self.private_key)
        if self.trust_cert is not None:
            context.load_verify_locations(cafile=self.trust_cert)
        context.verify_mode = (ssl.CERT_REQUIRED if self.require_client_auth
                               else ssl.CERT_NONE)
        return context

    def create_client_context(self):
        context = ssl.create_default_context(cafile=self.trust_cert)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        if self.insecure_skip_verify:
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        if self.has_certificate:
            context.load_cert_chain(self.cert_chain, self.private_key)
        return context


def _trim(value):
    if value is None:
        return None
    value = value.strip()
    return value or None
