"""Bounded public-Internet fetches with per-hop validation and pinned DNS answers.

LAN integrations deliberately use their own clients. These helpers are for tools
that already prohibit private/local destinations.
"""
from __future__ import annotations

import hashlib
import http.client
import ipaddress
import os
from pathlib import Path
import socket
import ssl
import tempfile
import time
from urllib.parse import urljoin, urlsplit, urlunsplit

DEFAULT_MAX_BYTES = 256 * 1024 * 1024
MAX_REDIRECTS = 5


def _destination(url: str):
    if not isinstance(url, str) or any(ord(char) < 32 or ord(char) == 127 for char in url):
        raise ValueError("Invalid public URL.")
    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("Only public http/https URLs are allowed.")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("Credentials in a public URL are not allowed.")
    host = parsed.hostname.encode("idna").decode("ascii")
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    if not 1 <= port <= 65535:
        raise ValueError("Invalid URL port.")
    answers = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    if not answers:
        raise ValueError("Unable to resolve public host.")
    addresses = []
    for family, kind, proto, _name, address in answers:
        ip = ipaddress.ip_address(address[0])
        if not ip.is_global or ip.is_multicast:
            raise ValueError("Private or local network hosts are not allowed.")
        if family not in {socket.AF_INET, socket.AF_INET6}:
            raise ValueError("Unsupported address family.")
        addresses.append((family, kind, proto, address))
    # Reject HTTPS downgrades separately when processing Location headers.
    normalized = urlunsplit((parsed.scheme, parsed.netloc, parsed.path or "/", parsed.query, ""))
    return normalized, parsed.scheme, host, port, addresses


class _PinnedConnection(http.client.HTTPConnection):
    def __init__(self, host, port, addresses, *, secure, timeout):
        super().__init__(host, port=port, timeout=timeout)
        self.addresses, self.secure = addresses, secure
        self.transport_socket = None

    def connect(self):
        last = None
        for family, kind, proto, address in self.addresses:
            sock = socket.socket(family, kind, proto)
            try:
                sock.settimeout(self.timeout)
                # address comes from the validated getaddrinfo result. Never
                # resolve the hostname again while opening this connection.
                sock.connect(address)
                if self.secure:
                    sock = ssl.create_default_context().wrap_socket(sock, server_hostname=self.host)
                self.sock = self.transport_socket = sock
                return
            except (OSError, ssl.SSLError) as exc:
                sock.close()
                last = exc
        raise OSError("Could not connect to the public host.") from last


class PublicResponse:
    def __init__(self, connection, response, url, *, deadline, max_bytes):
        self._connection, self._response = connection, response
        self.url, self.headers, self.status_code = url, response.headers, response.status
        self.encoding = response.headers.get_content_charset() or ""
        self._deadline, self._max_bytes, self._total = deadline, max_bytes, 0

    def iter_content(self, chunk_size=65536):
        while True:
            remaining = self._deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Public download timed out.")
            if self._connection.transport_socket is not None:
                self._connection.transport_socket.settimeout(remaining)
            chunk = self._response.read1(min(int(chunk_size), self._max_bytes - self._total + 1))
            if not chunk:
                return
            self._total += len(chunk)
            if self._total > self._max_bytes:
                raise ValueError(f"Public download exceeds the {self._max_bytes} byte limit.")
            yield chunk

    def raise_for_status(self):
        if self.status_code >= 400:
            raise ValueError(f"Public download returned HTTP {self.status_code}.")

    def close(self):
        self._response.close()
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self.close()


def public_get(url, *, headers=None, timeout=30, max_bytes=DEFAULT_MAX_BYTES, check_content_length=True):
    limit = int(max_bytes)
    if limit <= 0:
        raise ValueError("Download size limit must be positive.")
    deadline = time.monotonic() + max(1.0, min(float(timeout), 120.0))
    request_headers = {key: value for key, value in (headers or {}).items()
                       if key.lower() not in {"host", "authorization", "cookie", "proxy-authorization", "accept-encoding"}}
    request_headers["Accept-Encoding"] = "identity"
    request_headers.setdefault("User-Agent", "Tater/1.0")
    for hop in range(MAX_REDIRECTS + 1):
        normalized, scheme, host, port, addresses = _destination(url)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Public download timed out.")
        connection = _PinnedConnection(host, port, addresses, secure=scheme == "https", timeout=remaining)
        response = None
        try:
            parsed = urlsplit(normalized)
            path = urlunsplit(("", "", parsed.path, parsed.query, ""))
            connection.request("GET", path, headers=request_headers)
            response = connection.getresponse()
            if response.status in {301, 302, 303, 307, 308}:
                location = response.headers.get("Location")
                if not location or hop == MAX_REDIRECTS:
                    raise ValueError("Public download has an invalid or excessive redirect chain.")
                target = urljoin(normalized, location)
                if scheme == "https" and urlsplit(target).scheme != "https":
                    raise ValueError("A secure public download cannot redirect to insecure HTTP.")
                response.close()
                connection.close()
                url = target
                continue
            encoding = response.headers.get("Content-Encoding", "identity").strip().lower()
            if encoding not in {"", "identity"}:
                raise ValueError("The public server ignored the uncompressed download request.")
            length = response.headers.get("Content-Length")
            if check_content_length and length is not None and int(length) > limit:
                raise ValueError(f"Public download exceeds the {limit} byte limit.")
            return PublicResponse(connection, response, normalized, deadline=deadline, max_bytes=limit)
        except BaseException:
            if response is not None:
                response.close()
            connection.close()
            raise
    raise ValueError("Too many public redirects.")


def download_public_file(url, destination: Path, *, timeout=30, max_bytes=None):
    policy_limit = int(os.environ.get("TATER_DOWNLOAD_MAX_BYTES", DEFAULT_MAX_BYTES))
    limit = min(policy_limit, int(max_bytes)) if max_bytes is not None else policy_limit
    temporary = None
    try:
        with public_get(url, timeout=timeout, max_bytes=limit) as response:
            response.raise_for_status()
            digest, total = hashlib.sha256(), 0
            fd, temporary = tempfile.mkstemp(prefix=".tater-download-", dir=destination.parent)
            with os.fdopen(fd, "wb") as stream:
                for chunk in response.iter_content():
                    total += len(chunk)
                    stream.write(chunk)
                    digest.update(chunk)
            os.replace(temporary, destination)
            temporary = None
            return {"url": response.url, "bytes": total, "sha256": digest.hexdigest(),
                    "content_type": response.headers.get("Content-Type", "") or ""}
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)
