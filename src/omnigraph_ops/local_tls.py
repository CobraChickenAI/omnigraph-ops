"""Loopback HTTPS TLS gateway for local bearer-authenticated `omnigraph-server` clusters."""

from __future__ import annotations

import argparse
import asyncio
import os
import ssl
import subprocess
import sys
from pathlib import Path

from omnigraph_ops.errors import EXIT_PREFLIGHT, OmniOpsError


def _strictly_valid(ca: Path, cert: Path) -> bool:
    result = subprocess.run(
        ["openssl", "verify", "-x509_strict", "-CAfile", str(ca), str(cert)],
        capture_output=True,
    )
    return result.returncode == 0


def ensure_certificates(directory: Path) -> tuple[Path, Path, Path]:
    """Ensure strict X.509 EC P-256 CA + localhost cert exist with mode-0600 private keys."""
    directory.mkdir(parents=True, exist_ok=True)
    ca, ca_key = directory / "ca.pem", directory / "ca.key"
    cert, key = directory / "localhost.pem", directory / "localhost.key"
    if all(p.exists() for p in (ca, cert, key)) and _strictly_valid(ca, cert):
        return ca, cert, key

    def run(*args: str) -> None:
        proc = subprocess.run(["openssl", *args], capture_output=True, text=True)
        if proc.returncode != 0:
            raise OmniOpsError(f"openssl {' '.join(args[:2])} failed: {proc.stderr}", EXIT_PREFLIGHT)

    run(
        "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
        "-keyout", str(ca_key), "-out", str(ca), "-days", "365", "-subj", "/CN=omnigraph-ops local CA",
        "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign",
    )
    csr = directory / "localhost.csr"
    run(
        "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
        "-keyout", str(key), "-out", str(csr), "-subj", "/CN=localhost",
    )
    ext = directory / "localhost.ext"
    ext.write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature\n"
        "extendedKeyUsage=serverAuth\n"
        "subjectKeyIdentifier=hash\n"
        "authorityKeyIdentifier=keyid:always\n"
        "subjectAltName=DNS:localhost,IP:127.0.0.1\n",
        encoding="utf-8",
    )
    run(
        "x509", "-req", "-in", str(csr), "-CA", str(ca), "-CAkey", str(ca_key), "-CAcreateserial",
        "-out", str(cert), "-days", "365", "-extfile", str(ext),
    )
    os.chmod(ca_key, 0o600)
    os.chmod(key, 0o600)
    csr.unlink(missing_ok=True)
    return ca, cert, key


async def _relay(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except (ConnectionError, ssl.SSLError):
        pass
    finally:
        writer.close()


async def serve_gateway(listen: tuple[str, int], upstream: tuple[str, int], context: ssl.SSLContext) -> None:
    async def handle(client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter) -> None:
        try:
            up_reader, up_writer = await asyncio.open_connection(*upstream)
        except OSError:
            client_writer.close()
            return
        await asyncio.gather(_relay(client_reader, up_writer), _relay(up_reader, client_writer))

    server = await asyncio.start_server(handle, *listen, ssl=context)
    async with server:
        await server.serve_forever()


def parse_loopback_address(value: str) -> tuple[str, int]:
    host, _, port = value.rpartition(":")
    if host not in ("127.0.0.1", "localhost", "::1", "[::1]"):
        raise argparse.ArgumentTypeError(f"{value}: only loopback addresses are allowed")
    return host.strip("[]"), int(port)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Loopback HTTPS TLS terminator for local omnigraph-server.")
    parser.add_argument("--listen", type=parse_loopback_address, default=("127.0.0.1", 8443))
    parser.add_argument("--upstream", type=parse_loopback_address, default=("127.0.0.1", 8080))
    home = Path(os.environ.get("OMNIGRAPH_HOME") or Path.home() / ".omnigraph")
    parser.add_argument("--certs", type=Path, default=home / "local-tls")
    args = parser.parse_args(argv)

    ca, cert, key = ensure_certificates(args.certs)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(certfile=str(cert), keyfile=str(key))
    print(f"listening=https://{args.listen[0]}:{args.listen[1]} upstream=http://{args.upstream[0]}:{args.upstream[1]} ca={ca}", flush=True)
    try:
        asyncio.run(serve_gateway(args.listen, args.upstream, ctx))
    except KeyboardInterrupt:
        return 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
