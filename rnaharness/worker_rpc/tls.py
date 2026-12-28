"""mTLS credentials and a short-lived, loopback-only demonstration PKI."""

from __future__ import annotations

import ipaddress
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import grpc
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

PEM = serialization.Encoding.PEM


def client_identity(pem: bytes) -> tuple[str, bytes]:
    """The transport validates trust. Check the leaf again for long-lived channels."""
    cert = x509.load_pem_x509_certificate(pem)
    now = datetime.now(timezone.utc)
    if not cert.not_valid_before_utc <= now < cert.not_valid_after_utc:
        raise ValueError("client certificate is not current")
    try:
        usage = cert.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
        names = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    except (x509.ExtensionNotFound, x509.DuplicateExtension, x509.UnsupportedGeneralNameType) as exc:
        raise ValueError("client certificate needs an explicit usage and node URI") from exc
    uris = names.get_values_for_type(x509.UniformResourceIdentifier)
    match = re.fullmatch(r"urn:rnaharness:node:([A-Za-z0-9_-]{1,64})", uris[0]) if len(uris) == 1 else None
    if not match or ExtendedKeyUsageOID.CLIENT_AUTH not in usage:
        raise ValueError("expected a client certificate for one node")
    return match.group(1), cert.fingerprint(hashes.SHA256())


def server_credentials(directory: Path) -> grpc.ServerCredentials:
    return grpc.ssl_server_credentials(
        [((directory / "key.pem").read_bytes(), (directory / "cert.pem").read_bytes())],
        root_certificates=(directory / "ca.pem").read_bytes(),
        require_client_auth=True,
    )


def client_credentials(directory: Path) -> grpc.ChannelCredentials:
    return grpc.ssl_channel_credentials(
        root_certificates=(directory / "ca.pem").read_bytes(),
        private_key=(directory / "key.pem").read_bytes(),
        certificate_chain=(directory / "cert.pem").read_bytes(),
    )


def demo_tls(directory: Path, nodes: list[str]) -> None:
    """Issue disposable credentials. The demo CA private key is never written to disk."""
    if not nodes or any(not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", node) for node in nodes):
        raise ValueError("specify at least one valid node")
    if len(set(nodes)) != len(nodes):
        raise ValueError("duplicate node")
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    now = datetime.now(timezone.utc)
    issuer = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "RNAHarness local demo CA")])
    signer = ec.generate_private_key(ec.SECP256R1())

    def certificate(name, public_key):
        return (
            x509.CertificateBuilder()
            .subject_name(name)
            .issuer_name(issuer)
            .public_key(public_key)
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=1))
            .not_valid_after(now + timedelta(days=7))
        )

    ca = (
        certificate(issuer, signer.public_key())
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .sign(signer, hashes.SHA256())
    )
    for node in [None, *nodes]:
        subdir = directory / ("server" if node is None else f"node-{node}")
        subdir.mkdir(mode=0o700)
        key = ec.generate_private_key(ec.SECP256R1())
        subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, node or "localhost")])
        if node is None:
            san = [x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
            usage = ExtendedKeyUsageOID.SERVER_AUTH
        else:
            san = [x509.UniformResourceIdentifier(f"urn:rnaharness:node:{node}")]
            usage = ExtendedKeyUsageOID.CLIENT_AUTH
        leaf = (
            certificate(subject, key.public_key())
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(x509.SubjectAlternativeName(san), critical=False)
            .add_extension(x509.ExtendedKeyUsage([usage]), critical=False)
            .sign(signer, hashes.SHA256())
        )
        (subdir / "ca.pem").write_bytes(ca.public_bytes(PEM))
        (subdir / "cert.pem").write_bytes(leaf.public_bytes(PEM))
        path = subdir / "key.pem"
        path.touch(mode=0o600, exist_ok=False)
        path.write_bytes(key.private_bytes(PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
