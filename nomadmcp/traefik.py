"""Traefik's API, read only: GET /api/http/routers and /api/http/services at
NOMAD_MCP_TRAEFIK_URL, where the bluegreen switchboard reads them. Only GETs, no
credential, and the helpers keep no header value, basic-auth user or TLS setting.
"""

import json
import re
import urllib.error
import urllib.parse
import urllib.request


TIMEOUT = 5.0
# Traefik lives on the LAN: it is reached directly, never through a proxy.
_DIRECT = urllib.request.build_opener(urllib.request.ProxyHandler({}))
_HOST = re.compile(r"\bHost\(([^)]*)\)")
_QUOTED = re.compile(r"[`\"]([^`\"]+)[`\"]")
_STICKY = ("name", "secure", "httpOnly", "sameSite", "maxAge", "path")
_HEALTH = ("scheme", "mode", "path", "method", "status", "port", "interval", "timeout",
           "hostname", "followRedirects")


class TraefikError(Exception):
    def __init__(self, reason, url=None, status=None):
        Exception.__init__(self, reason)
        self.reason, self.url, self.status = reason, url, status


def fetch(base, path, timeout=TIMEOUT):
    """Every item of one list endpoint, in one page."""
    url = "%s%s?per_page=10000" % (base.rstrip("/"), path)
    try:
        request = urllib.request.Request(url, method="GET", headers={"Accept": "application/json"})
        with _DIRECT.open(request, timeout=timeout) as response:
            body = json.loads(response.read().decode("utf-8") or "[]")
    except urllib.error.HTTPError as err:
        raise TraefikError("Traefik answered HTTP %s" % err.code, url, err.code)
    except (OSError, ValueError) as err:
        raise TraefikError("Traefik could not be read: %s" % type(err).__name__, url)
    if not isinstance(body, list):
        raise TraefikError("Traefik's answer is not a list", url)
    return [item for item in body if isinstance(item, dict)]


def hosts_of(rule):
    """The host names a router rule's Host() matchers name, lowercased."""
    return [h.strip().lower() for args in _HOST.findall(rule or "") for h in _QUOTED.findall(args)]


def qualify(name, provider):
    """A service name as Traefik's API lists it: with @provider."""
    return name if not name or "@" in name or not provider else "%s@%s" % (name, provider)


def address(url):
    """host:port of a server url, the port filled from the scheme."""
    try:
        parts = urllib.parse.urlsplit(url or "")
        port = parts.port or (443 if parts.scheme == "https" else 80)
    except ValueError:
        return None
    return "%s:%s" % (parts.hostname, port) if parts.hostname else None


def sticky(settings):
    """The sticky cookie's settings, which carry no secret."""
    cookie = (settings or {}).get("cookie")
    if not isinstance(cookie, dict):
        return {"enabled": bool(settings)}
    return {"cookie": {k: cookie[k] for k in _STICKY if k in cookie}}


def health_check(settings):
    """The health check without its headers."""
    return {k: settings[k] for k in _HEALTH if k in (settings or {})}
