#!/usr/bin/env python3
"""Prepare private runtime files from an already-expanded local Clash YAML."""
from __future__ import annotations

import argparse
import copy
import hashlib
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import secrets
import sys

import yaml

CONTROL_PORT = 21999
DEFAULT_LISTENER_START = 22001
DEFAULT_DNS = ("223.5.5.5", "119.29.29.29")
FACTOR_RE = re.compile(r"\[(?:[A-Za-z]+-)?([0-9]+(?:\.[0-9]+)?)\]")
TROJAN_KEYS = set("""name type server port password udp sni alpn client-fingerprint
fingerprint skip-cert-verify name-cert-verify network grpc-opts ws-opts ss-opts
reality-opts smux ip-version tfo mptcp interface-name tls""".split())
CHAIN_KEYS = {"dialer-proxy", "dialer-proxy-name", "detour", "relay", "proxy", "routing-mark"}


class InvalidConfiguration(ValueError):
    pass


def fail(message):
    raise InvalidConfiguration(message)


def private_path(path):
    lexical = Path(os.path.abspath(Path(path).expanduser()))
    resolved = lexical.resolve()
    source_tree = Path(__file__).resolve().parent
    for candidate in (lexical, resolved):
        if candidate == source_tree or source_tree in candidate.parents:
            fail("Real input and runtime state must be outside the source tree.")
        if any((parent / ".git").exists() for parent in (candidate, *candidate.parents)):
            fail("Real input and runtime state must be outside Git work trees.")
    return resolved


class UniqueSafeLoader(yaml.SafeLoader):
    """Reject ambiguous duplicate YAML keys while keeping SafeLoader semantics."""


def unique_mapping(loader, node, deep=False):
    loader.flatten_mapping(node)
    result = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        try:
            duplicate = key in result
        except TypeError as exc:
            raise yaml.YAMLError("Invalid mapping key") from exc
        if duplicate:
            raise yaml.YAMLError("Duplicate mapping key")
        result[key] = loader.construct_object(value_node, deep=deep)
    return result


UniqueSafeLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, unique_mapping)


def multiplier(name, fallback):
    match = FACTOR_RE.search(name)
    value = float(match.group(1)) if match else fallback
    if not math.isfinite(value) or not 0 < value <= 1000:
        fail("A node has an invalid traffic multiplier.")
    return value


def build_config(document, interface="wlo1", dns=DEFAULT_DNS,
                 first_port=DEFAULT_LISTENER_START, unknown_factor=10.0):
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,15}", interface) or interface == "lo":
        fail("Invalid Wi-Fi interface name.")
    try:
        dns = [str(ipaddress.IPv4Address(ip)) for ip in dns]
    except (ValueError, TypeError):
        fail("DNS resolvers must be IPv4 addresses.")
    if not dns or any(ipaddress.ip_address(ip).is_loopback or
                      ipaddress.ip_address(ip).is_unspecified or
                      ipaddress.ip_address(ip).is_multicast for ip in dns):
        fail("Provide reachable, non-loopback DNS resolver IPs.")
    if not isinstance(document, dict) or not isinstance(document.get("proxies"), list):
        fail("Input must contain an expanded top-level proxies list; remote providers are not fetched.")
    if not 1024 <= first_port <= 65535 or not math.isfinite(unknown_factor) or not 0 < unknown_factor <= 1000:
        fail("Invalid listener range or traffic multiplier.")
    proxies, nodes, listeners, seen = [], [], [], set()
    skipped = 0
    for index, original in enumerate(document["proxies"], 1):
        if not isinstance(original, dict):
            fail(f"Proxy item #{index} is not a mapping.")
        if original.get("type") != "trojan":
            skipped += 1
            continue
        if CHAIN_KEYS.intersection(original):
            fail(f"Trojan item #{index} contains a chained proxy or custom routing mark.")
        if set(original) - TROJAN_KEYS:
            fail(f"Trojan item #{index} uses unsupported fields; inspect the local configuration.")
        name, server, password = (original.get(k) for k in ("name", "server", "password"))
        remote_port = original.get("port")
        if not all(isinstance(v, str) and v.strip() for v in (name, server, password)):
            fail(f"Trojan item #{index} is missing required fields.")
        if not isinstance(remote_port, int) or isinstance(remote_port, bool) or not 1 <= remote_port <= 65535:
            fail(f"Trojan item #{index} has an invalid remote port.")
        if any(ord(c) < 32 or ord(c) == 127 for c in name) or name.lstrip().startswith(("=", "+", "-", "@")):
            fail(f"Trojan item #{index} has an unsafe display label.")
        if name in seen:
            fail(f"Trojan item #{index} has a duplicate display label.")
        seen.add(name)
        if original.get("network", "tcp") not in ("tcp", "ws", "grpc", ""):
            fail(f"Trojan item #{index} has an unsupported transport.")
        if original.get("ip-version", "ipv4") not in ("ipv4", "ipv4-prefer", "dual"):
            fail(f"Trojan item #{index} requires an unsupported address family.")
        local_port = first_port + len(nodes)
        if local_port > 65535 or local_port == CONTROL_PORT:
            fail("Listener ports overlap the reserved controller or exceed 65535.")
        identity = "n-" + hashlib.sha256(name.encode("utf-8")).hexdigest()[:20]
        if any(n["id"] == identity for n in nodes):
            fail("Duplicate generated node identity.")
        proxy = copy.deepcopy(original)
        proxy["name"] = identity
        proxy["interface-name"] = interface
        proxy["ip-version"] = "ipv4"
        nodes.append(dict(id=identity, name=name, port=local_port,
                          factor=multiplier(name, unknown_factor)))
        proxies.append(proxy)
        listeners.append(dict(name="in-" + identity, type="http",
                              listen="127.0.0.1", port=local_port, proxy=identity))
    if not nodes:
        fail("No supported direct Trojan nodes were found.")
    resolver = [f"{ip}#{interface}" for ip in dns]
    config = {
        "allow-lan": False, "bind-address": "127.0.0.1",
        "mode": "rule", "log-level": "warning", "ipv6": False,
        "interface-name": interface,
        "external-controller": f"127.0.0.1:{CONTROL_PORT}",
        "secret": secrets.token_urlsafe(32),
        "tun": {"enable": False},
        "profile": {"store-selected": False, "store-fake-ip": False},
        "dns": {
            "enable": True, "ipv6": False, "enhanced-mode": "redir-host",
            "use-hosts": False, "use-system-hosts": False, "respect-rules": False,
            "default-nameserver": resolver, "nameserver": resolver,
            "proxy-server-nameserver": resolver,
        },
        "proxies": proxies, "listeners": listeners, "rules": ["MATCH,REJECT"],
    }
    return config, nodes, skipped


def secure_directory(path):
    if path.is_symlink():
        fail("Runtime state must use ordinary private directories.")
    if not path.exists():
        path.mkdir(mode=0o700, parents=True)
    if not path.is_dir():
        fail("Runtime state must use ordinary private directories.")
    info = path.stat()
    if info.st_uid != os.getuid() or info.st_mode & 0o077:
        fail("Runtime state directory must be owned by the current user with mode 0700.")


def exclusive_write(path, content):
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    with os.fdopen(os.open(path, flags, 0o600), "w", encoding="utf-8") as stream:
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())


def prepare(source, state, **options):
    source, state = private_path(source), private_path(state)
    if source == state or state in source.parents:
        fail("The input YAML must be outside the fresh runtime directory.")
    try:
        with source.open(encoding="utf-8-sig") as stream:
            document = yaml.load(stream, Loader=UniqueSafeLoader)
    except yaml.YAMLError:
        # A parser traceback may contain credentials.
        fail("Invalid expanded Clash YAML; inspect it locally.")
    config, nodes, skipped = build_config(document, **options)
    secure_directory(state)
    if any(entry.name not in {"core", "bin"} for entry in state.iterdir()):
        fail("Use a fresh state directory; existing campaigns are never overwritten.")
    core = state / "core"
    secure_directory(core)
    if any(core.iterdir()):
        fail("Use a fresh empty core directory; existing configurations are never overwritten.")
    if (state / "bin").exists():
        secure_directory(state / "bin")
    exclusive_write(core / "config.yaml", yaml.safe_dump(config, allow_unicode=True, sort_keys=False))
    exclusive_write(state / "nodes.json", json.dumps(nodes, ensure_ascii=False, indent=2) + "\n")
    return len(nodes), skipped


def main():
    os.umask(0o077)
    default_state = Path(os.environ.get("XDG_STATE_HOME", "~/.local/state")).expanduser() / "independent-node-monitor"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("expanded_yaml", type=Path, help="Local, expanded Clash YAML, not a URL")
    parser.add_argument("--state", type=Path, default=Path(os.environ.get("NODE_MONITOR_STATE", default_state)))
    parser.add_argument("--interface", default=os.environ.get("NODE_MONITOR_INTERFACE", "wlo1"))
    parser.add_argument("--dns", action="append", help="Explicit Wi-Fi DNS resolver IPv4; repeat as needed")
    parser.add_argument("--first-port", type=int, default=DEFAULT_LISTENER_START)
    parser.add_argument("--unknown-factor", type=float, default=10.0)
    args = parser.parse_args()
    try:
        count, skipped = prepare(args.expanded_yaml, args.state, interface=args.interface,
                                 dns=args.dns or DEFAULT_DNS, first_port=args.first_port,
                                 unknown_factor=args.unknown_factor)
    except (InvalidConfiguration, OSError, UnicodeError) as exc:
        message = str(exc) if isinstance(exc, InvalidConfiguration) else type(exc).__name__
        print(f"Preparation refused: {message}", file=sys.stderr)
        return 1
    print(f"Prepared {count} direct Trojan nodes; skipped {skipped} unsupported/non-Trojan entries.")
    print("State is private. Validate the generated configuration with the installed Mihomo before starting.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
