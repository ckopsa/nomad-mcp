"""traefik_host and traefik_overview, against a recorded Traefik API answer."""

import json
import os
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

from nomadmcp import tools


A, B = "http://192.168.1.40:25001", "http://192.168.1.41:25002"
ROUTERS = [
    {"name": "workqueue10@file", "provider": "file", "status": "enabled", "rule": "Host(`work.kopsa.info`)",
     "entryPoints": ["websecure"], "middlewares": ["auth@file"], "service": "workqueue10",
     "tls": {"certResolver": "le"}},
    {"name": "other@nomad", "provider": "nomad", "status": "disabled", "rule": "Host(`other.kopsa.info`)",
     "entryPoints": ["web"], "service": "gone", "error": ["the service \"gone@nomad\" does not exist"]},
]
SERVICES = [
    {"name": "workqueue10@file", "provider": "file", "status": "enabled", "type": "loadbalancer",
     "loadBalancer": {"servers": [{"url": A}, {"url": B}], "passHostHeader": True,
                      "healthCheck": {"path": "/health", "interval": "5s", "headers": {"X-Key": "hunter2"}}},
     "serverStatus": {A: "UP", B: "DOWN"}},
]
ALLOCS = [
    {"ID": "aaaaaaaa-0000-0000-0000-000000000001", "JobID": "workqueue10", "Namespace": "default",
     "NodeName": "orangepi5plus", "ClientStatus": "running",
     "AllocatedResources": {"Shared": {"Ports": [{"Label": "http", "Value": 25001, "HostIP": "192.168.1.40"}]}}},
    {"ID": "bbbbbbbb-0000-0000-0000-000000000002", "JobID": "workqueue10-green", "Namespace": "default",
     "NodeName": "big-colt", "ClientStatus": "running", "AllocatedResources": {"Tasks": {"web": {
         "Networks": [{"IP": "192.168.1.41", "DynamicPorts": [{"Label": "http", "Value": 25002}]}]}}}},
]


class _Traefik(BaseHTTPRequestHandler):

    def log_message(self, *args):
        pass

    def do_GET(self):
        body = {"/api/http/routers": ROUTERS, "/api/http/services": SERVICES}.get(self.path.split("?")[0])
        data = json.dumps(body).encode()
        self.send_response(200 if body is not None else 404)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class _Nomad:
    def get(self, path, params=None):
        return {"/v1/allocations": ALLOCS}[path]


class TraefikCase(unittest.TestCase):

    def setUp(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), _Traefik)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        url = "http://127.0.0.1:%s" % server.server_address[1]
        patch = mock.patch.dict(os.environ, {"NOMAD_MCP_TRAEFIK_URL": url})
        patch.start()
        self.addCleanup(patch.stop)

    def call(self, tool, **args):
        answer, refused = tools.call(_Nomad(), tool, args)
        self.assertFalse(refused, answer)
        return answer

    def test_a_host_answers_each_server_with_its_health_and_allocation(self):
        answer = self.call("traefik_host", host="Work.Kopsa.Info")
        self.assertEqual(answer["count"], 1)
        router = answer["routers"][0]
        self.assertEqual((router["name"], router["middlewares"], router["tls"]), ("workqueue10@file", ["auth@file"], True))
        service = router["service"]
        self.assertEqual((service["name"], service["kind"]), ("workqueue10@file", "loadBalancer"))
        servers = {s["url"]: s for s in service["servers"]}
        self.assertEqual((servers[A]["health"], servers[B]["health"]), ("UP", "DOWN"))
        self.assertEqual([(h["job"], h["node"]) for h in servers[A]["held_by"]], [("workqueue10", "orangepi5plus")])
        self.assertEqual([(h["job"], h["alloc"]) for h in servers[B]["held_by"]], [("workqueue10-green", "bbbbbbbb")])
        self.assertEqual(service["health_check"], {"path": "/health", "interval": "5s"})
        self.assertNotIn("hunter2", json.dumps(answer))

    def test_a_host_with_no_router_answers_an_empty_list_with_a_sentence(self):
        answer = self.call("traefik_host", host="nowhere.kopsa.info")
        self.assertEqual(answer["routers"], [])
        self.assertIn("No Traefik router", answer["note"])

    def test_overview_counts_and_names_the_errors(self):
        answer = self.call("traefik_overview")
        self.assertEqual(answer["routers"]["by_provider"], {"file": {"enabled": 1}, "nomad": {"disabled": 1}})
        self.assertEqual(answer["services"]["total"], 1)
        self.assertEqual([(p["name"], p["messages"]) for p in answer["problems"]],
                         [("other@nomad", ['the service "gone@nomad" does not exist'])])

    def test_without_an_address_it_refuses(self):
        with mock.patch.dict(os.environ, {"NOMAD_MCP_TRAEFIK_URL": ""}):
            answer, refused = tools.call(_Nomad(), "traefik_host", {"host": "work.kopsa.info"})
        self.assertTrue(refused)
        self.assertEqual(answer["refused"], "traefik_unreachable")


if __name__ == "__main__":
    unittest.main()
