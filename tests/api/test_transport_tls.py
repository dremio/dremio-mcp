#
#  Copyright (C) 2017-2026 Dremio Corporation
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
#

import asyncio
import hashlib
import os
import shutil
import sys
import importlib.util
import ssl
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import pytest_asyncio
from aiohttp import ClientConnectorCertificateError, web
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from dremioai.api.transport import AsyncHttpClient, build_ssl

verify_trust_store_path = (
    Path(__file__).resolve().parents[2] / "scripts" / "verify_trust_store.py"
)
verify_trust_store_spec = importlib.util.spec_from_file_location(
    "verify_trust_store", verify_trust_store_path
)
verify_trust_store = importlib.util.module_from_spec(verify_trust_store_spec)
verify_trust_store_spec.loader.exec_module(verify_trust_store)


COMPROMISED_SPKI_SHA256 = {
    "bd153ed7b0434f6886b17bce8bbe84ed340c7132d702a8f4fa318f756ecbd6f3",
    "c619e4780ed8e0abeda24ad732567de4383a7ea941338f6d1a7d1b49ac792fe9",
    "8d417db2dd8bf5e3084d1e3f196d583849d81bdd4c00c70b9d39369e96b8c782",
}


def create_certificate(tmp_path: Path) -> tuple[Path, Path, str]:
    private_key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    certificate = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(datetime.now(timezone.utc) - timedelta(minutes=1))
        .not_valid_after(datetime.now(timezone.utc) + timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False
        )
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(private_key, hashes.SHA256())
    )
    cert_path = tmp_path / "localhost.crt"
    key_path = tmp_path / "localhost.key"
    cert_path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        private_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.TraditionalOpenSSL,
            serialization.NoEncryption(),
        )
    )
    spki = certificate.public_key().public_bytes(
        serialization.Encoding.DER,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    return cert_path, key_path, hashlib.sha256(spki).hexdigest()


@pytest_asyncio.fixture
async def https_server(tmp_path):
    cert_path, key_path, _ = create_certificate(tmp_path)
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ssl_context.load_cert_chain(cert_path, key_path)

    async def handle(_request):
        return web.json_response({"ok": True})

    app = web.Application()
    app.router.add_route("*", "/value", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0, ssl_context=ssl_context)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        yield f"https://localhost:{port}/", cert_path
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["get", "post"])
async def test_async_http_client_rejects_untrusted_https_certificate(
    https_server, method, monkeypatch
):
    uri, _ = https_server
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)
    client = AsyncHttpClient(uri, "test-token")

    with pytest.raises(ClientConnectorCertificateError):
        await getattr(client, method)(
            "value", ssl=True, **({"body": {}} if method == "post" else {})
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["get", "post"])
async def test_async_http_client_accepts_certificate_in_validated_trust_context(
    https_server, method
):
    uri, cert_path = https_server
    trusted_context = ssl.create_default_context(cafile=str(cert_path))
    client = AsyncHttpClient(uri, "test-token")

    result = await getattr(client, method)(
        "value",
        ssl=trusted_context,
        **({"body": {}} if method == "post" else {}),
    )

    assert result == {"ok": True}


def _kwargs(method):
    return {"body": {}} if method == "post" else {}


@pytest.fixture
def clean_trust_env(monkeypatch):
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["get", "post"])
async def test_async_http_client_verifies_certificates_by_default(
    https_server, method, clean_trust_env
):
    uri, _ = https_server
    client = AsyncHttpClient(uri, "test-token")

    with pytest.raises(ClientConnectorCertificateError):
        await getattr(client, method)("value", **_kwargs(method))


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["get", "post"])
async def test_async_http_client_explicit_opt_out(https_server, method):
    uri, _ = https_server
    result = await getattr(AsyncHttpClient(uri, "t", ssl=False), method)(
        "value", **_kwargs(method)
    )
    assert result == {"ok": True}
    # a per-call value overrides the client-level one
    with pytest.raises(ClientConnectorCertificateError):
        await getattr(AsyncHttpClient(uri, "t", ssl=False), method)(
            "value", ssl=True, **_kwargs(method)
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["get", "post"])
async def test_async_http_client_trusts_client_level_context(
    https_server, method, clean_trust_env
):
    uri, cert_path = https_server
    client = AsyncHttpClient(uri, "t", ssl=build_ssl(True, cert_path))
    assert await getattr(client, method)("value", **_kwargs(method)) == {"ok": True}


@pytest.mark.asyncio
async def test_async_http_client_honors_ssl_cert_file_at_startup(https_server):
    # aiohttp builds its default SSL context once per process, so the variable
    # has to be present when the process starts (as in a real deployment).
    uri, cert_path = https_server
    code = (
        "import asyncio, sys\n"
        "from dremioai.api.transport import AsyncHttpClient\n"
        "print(asyncio.run(AsyncHttpClient(sys.argv[1], 't').get('value')))\n"
    )
    env = {k: v for k, v in os.environ.items() if k != "SSL_CERT_DIR"}
    env["SSL_CERT_FILE"] = str(cert_path)
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        code,
        uri,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
    assert proc.returncode == 0, err.decode()
    assert "{'ok': True}" in out.decode()


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["get", "post"])
async def test_async_http_client_plain_http(method):
    async def handle(_request):
        return web.json_response({"ok": True})

    app = web.Application()
    app.router.add_route("*", "/value", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        client = AsyncHttpClient(f"http://127.0.0.1:{port}/", "t")
        assert await getattr(client, method)("value", **_kwargs(method)) == {"ok": True}
    finally:
        await runner.cleanup()


def test_build_ssl(tmp_path, caplog):
    assert build_ssl() is None
    assert build_ssl(True, None) is None
    cert_path, _, _ = create_certificate(tmp_path)
    ctx = build_ssl(True, str(cert_path))
    assert isinstance(ctx, ssl.SSLContext)
    assert build_ssl(True, str(cert_path)) is ctx  # cached
    assert build_ssl(False, str(cert_path)) is False


def test_build_ssl_picks_up_rotated_bundle(tmp_path):
    cert_a, _, _ = create_certificate(
        tmp_path / "a" if (tmp_path / "a").mkdir() is None else tmp_path
    )
    bundle = tmp_path / "bundle.pem"
    bundle.write_bytes(cert_a.read_bytes())
    first = build_ssl(True, bundle)
    assert build_ssl(True, bundle) is first

    cert_b, _, _ = create_certificate(
        tmp_path / "b" if (tmp_path / "b").mkdir() is None else tmp_path
    )
    bundle.write_bytes(cert_b.read_bytes())
    os.utime(bundle, ns=(1, bundle.stat().st_mtime_ns + 1_000_000))
    assert build_ssl(True, bundle) is not first


def _render_helm(*sets):
    import subprocess

    chart = Path(__file__).resolve().parents[2] / "helm" / "dremio-mcp"
    args = ["helm", "template", "t", str(chart), "--set", "dremio.uri=https://x"]
    for s in sets:
        args += ["--set", s]
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout


@pytest.mark.skipif(shutil.which("helm") is None, reason="helm not installed")
def test_helm_rolls_pods_when_tls_settings_change():
    import re

    def checksum(*sets):
        m = re.search(r"checksum/config: (\w+)", _render_helm(*sets))
        assert m
        return m.group(1)

    base = checksum()
    assert checksum() == base
    assert checksum("dremio.sslVerify=false") != base
    assert checksum("dremio.caBundle=/etc/ca.pem") != base


def test_build_ssl_warns_when_verification_disabled():
    from structlog.testing import capture_logs

    with capture_logs() as logs:
        assert build_ssl(False) is False
    assert any(l["log_level"] == "warning" and "DISABLED" in l["event"] for l in logs)


def test_settings_tls_from_yaml(tmp_path):
    import yaml
    from dremioai.config import settings

    cfg = yaml.safe_load("""
dremio: {uri: "https://x.example.com", pat: p, ca_bundle: /etc/ca.pem, ssl_verify: false}
prometheus: {uri: "https://p.example.com", token: t, ca_bundle: /etc/p.pem}
tools: {server_mode: FOR_SELF}
""")
    s = settings.Settings.model_validate(cfg)
    assert s.dremio.ca_bundle == "/etc/ca.pem" and s.dremio.ssl_verify is False
    assert s.prometheus.ca_bundle == "/etc/p.pem" and s.prometheus.ssl_verify is True


def test_settings_tls_defaults():
    from dremioai.config import settings

    d = settings.Dremio.model_validate({"uri": "https://x.example.com", "pat": "p"})
    assert d.ssl_verify is True and d.ca_bundle is None
    p = settings.Prometheus.model_validate(
        {"uri": "https://p.example.com", "token": "t"}
    )
    assert p.ssl_verify is True and p.ca_bundle is None


def test_trust_store_guard_uses_all_compromised_spkis():
    assert verify_trust_store.COMPROMISED_SPKI_SHA256 == COMPROMISED_SPKI_SHA256


def test_trust_store_guard_rejects_a_denied_spki(tmp_path, monkeypatch):
    cert_path, _, spki = create_certificate(tmp_path)
    monkeypatch.setattr(verify_trust_store, "COMPROMISED_SPKI_SHA256", {spki})
    with pytest.raises(SystemExit, match="compromised SPKI"):
        verify_trust_store.verify_bundle(cert_path)


def test_trust_store_guard_rejects_empty_malformed_and_clean_bundles(
    tmp_path, monkeypatch
):
    path = tmp_path / "bundle.pem"
    monkeypatch.setattr(verify_trust_store, "COMPROMISED_SPKI_SHA256", set())

    path.write_bytes(b"")
    with pytest.raises(SystemExit, match="no certificates"):
        verify_trust_store.verify_bundle(path)

    path.write_bytes(b"-----BEGIN CERTIFICATE-----\ninvalid\n-----END CERTIFICATE-----")
    with pytest.raises(ValueError):
        verify_trust_store.verify_bundle(path)

    path.write_bytes(b"-----BEGIN CERTIFICATE-----\nmissing end")
    with pytest.raises(SystemExit, match="unmatched certificate markers"):
        verify_trust_store.verify_bundle(path)

    cert_path, _, _ = create_certificate(tmp_path)
    verify_trust_store.verify_bundle(cert_path)
