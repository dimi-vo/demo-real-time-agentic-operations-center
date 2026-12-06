"""Optional extra CA bundle for networks that inspect TLS (e.g. Zscaler).

Set AIOPS_CA_BUNDLE (or SSL_CERT_FILE) to a PEM file holding the corporate root/intermediate CAs.
librdkafka does not read the OS trust store, and the Schema Registry client uses its own bundle,
so both get `ssl.ca.location` from here. Unset: no change.
"""

from __future__ import annotations

import os


def tls_conf() -> dict[str, str]:
    path = os.environ.get("AIOPS_CA_BUNDLE") or os.environ.get("SSL_CERT_FILE")
    return {"ssl.ca.location": os.path.expanduser(path)} if path else {}
