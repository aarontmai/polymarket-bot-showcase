"""
netutil.py — Network environment hygiene for this VM.

Problem (observed 2026-10-17 on the operator's VM): the sandbox exports a
NO_PROXY / no_proxy list containing bracketed and bare IPv6 entries
(e.g. `[::1]`, `fd8b:4f84:7d32:99::1`). httpx parses every no_proxy
entry as a URL pattern, and those entries make it raise

    Invalid port: ':1]'

for EVERY request — including requests that must go through the working
HTTP(S)_PROXY egress (plain `curl https://gamma-api.polymarket.com`
succeeds, because curl tolerates the list).

Fix: sanitize the proxy-bypass list **in-process** before any httpx
client is constructed: drop entries httpx cannot parse (anything
containing ':' or brackets — i.e. IPv6 literals) from NO_PROXY /
no_proxy. The proxy variables themselves (HTTP_PROXY / HTTPS_PROXY /
ALL_PROXY) are left untouched, so egress keeps working exactly as
before; the dropped bypass entries are loopback/private addresses this
bot never connects to directly anyway.

Imported for its side effect by every module that builds an HTTP
client (discovery, feed REST fallback, book REST fallback, execution).

Second problem (root-caused 2026-10-21, reports/incidents.md
Class 7): TLS blindness under the systemd supervisor. The sandbox
egress proxy MITMs TLS with its own CA, published as a bundle at
/run/hatch/egress-tls/ca-bundle.pem and exported to INTERACTIVE
shells via SSL_CERT_FILE (curl honors CURL_CA_BUNDLE). But the bot
runs under systemd with EnvironmentFile=proxy.env, which carries
ONLY the proxy addresses — no CA variables. Inside that process,
httpx falls back to the certifi bundle, which does not contain the
egress CA, so EVERY HTTPS call through the proxy fails with

    [SSL: CERTIFICATE_VERIFY_FAILED] self-signed certificate in
    certificate chain

— Gamma discovery included (fetch_window swallows the exception
into a None that looks exactly like "window not published yet").
Whether a given bot process was blind depended on how it happened
to be launched, which is why the failure looked intermittent and
instance-dependent ("some VM instances fail TLS entirely").

Fix: resolve the egress CA bundle IN-PROCESS (below) — pin it into
SSL_CERT_FILE at import when unset, and hand it to httpx clients
explicitly via httpx_verify(). Verification is never disabled;
the trust store is corrected, not bypassed.
"""

from __future__ import annotations

import logging
import os

log = logging.getLogger("netutil")

_done = False

# Where the sandbox publishes its egress-proxy CA bundle (the same
# file NODE_EXTRA_CA_CERTS / GIT_SSL_CAINFO / CURL_CA_BUNDLE point
# at in interactive shells).
_EGRESS_CA_CANDIDATES = ("/run/hatch/egress-tls/ca-bundle.pem",)


def ca_bundle_path() -> str | None:
    """The CA bundle that trusts this sandbox's egress proxy:
    $SSL_CERT_FILE when it names a real file, else the known
    egress bundle location, else None (platform default applies —
    correct on hosts whose proxy does not MITM, or that already
    trust the CA system-wide)."""
    env = os.environ.get("SSL_CERT_FILE")
    if env and os.path.exists(env):
        return env
    for cand in _EGRESS_CA_CANDIDATES:
        if os.path.exists(cand):
            return cand
    return None


def httpx_verify():
    """The `verify=` argument for httpx clients in this codebase:
    the egress CA bundle when one is resolvable, else httpx's
    default (True). Never False — TLS verification stays ON."""
    return ca_bundle_path() or True


def ensure_ca_env() -> None:
    """Pin SSL_CERT_FILE to the egress bundle when it is unset, so
    every TLS consumer in the process that honors the variable
    (httpx's default context, the websockets library, the US SDK's
    HTTP layer) trusts the egress CA even when the process was
    launched by systemd without the interactive shell's env."""
    if os.environ.get("SSL_CERT_FILE"):
        return
    bundle = ca_bundle_path()
    if bundle:
        os.environ["SSL_CERT_FILE"] = bundle
        log.info("netutil: SSL_CERT_FILE was unset; pinned to the "
                 "egress CA bundle %s (systemd launches lack it — "
                 "without it every proxied HTTPS call fails "
                 "CERTIFICATE_VERIFY_FAILED)", bundle)


def sanitize_proxy_env() -> None:
    """Remove un-parseable (IPv6) entries from NO_PROXY/no_proxy once."""
    global _done
    if _done:
        return
    _done = True
    for key in ("NO_PROXY", "no_proxy"):
        raw = os.environ.get(key)
        if not raw:
            continue
        entries = [e.strip() for e in raw.split(",")]
        keep = [e for e in entries if e and ":" not in e and "[" not in e and "]" not in e]
        dropped = [e for e in entries if e and e not in keep]
        if dropped:
            os.environ[key] = ",".join(keep)
            log.info("netutil: sanitized %s (dropped %d IPv6 entries httpx "
                     "cannot parse: %s)", key, len(dropped), ", ".join(dropped))


# Importing this module sanitizes the environment immediately, so any
# httpx client constructed afterwards in this process is safe.
sanitize_proxy_env()
ensure_ca_env()
