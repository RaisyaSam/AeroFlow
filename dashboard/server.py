"""Loopback-only dashboard. Spark jobs are fixed commands, never shell input."""

import json
import os
import secrets
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from mimetypes import guess_type
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import data

STATIC = Path(__file__).resolve().parent / "static"


class Conflict(Exception):
    pass


class Jobs:
    def __init__(self):
        self.lock = threading.Lock()
        self.last = {}
        self.current = None

    def state(self, name):
        with self.lock:
            return {
                "job": self.last.get(name),
                "busy": self.current or ("sbt" if (data.VAR / "sbt.lock").exists() else None),
            }

    def start(self, name, action, run):
        if name not in data.CASES or action not in {"simulate", "recover"}:
            raise ValueError("Unknown drill")
        with self.lock:
            if self.current or (data.VAR / "sbt.lock").exists():
                raise Conflict("Another Spark job is running. Try again after it finishes.")
            if action == "recover" and (not run or data.incident(name).get("run") != run):
                raise Conflict("Select the latest simulation before replaying.")
            self.current = name
            self.last[name] = {"action": action, "status": "running"}
            threading.Thread(target=self.execute, args=(name, action), daemon=False).start()

    def execute(self, name, action):
        log = data.VAR / "dashboard" / f"{name}-{action}.log"
        state = {
            "action": action,
            "status": "failed",
            "log": str(log.relative_to(data.ROOT)),
        }
        try:
            log.parent.mkdir(parents=True, exist_ok=True)
            env = {
                k: os.environ[k]
                for k in ("PATH", "HOME", "TMPDIR", "USER", "JAVA_HOME")
                if k in os.environ
            }
            with log.open("w") as output:
                subprocess.run(
                    ["make", action, f"INCIDENT={name}"],
                    check=True,
                    cwd=data.ROOT,
                    env=env,
                    stdout=output,
                    stderr=subprocess.STDOUT,
                )
            state.update(status="completed", run=data.incident(name)["run"])
        except subprocess.CalledProcessError as error:
            state["exit_code"] = error.returncode
        except (OSError, KeyError, ValueError, data.duckdb.Error) as error:
            state["error"] = type(error).__name__
        finally:
            with self.lock:
                self.current = None
                self.last[name] = state


class Handler(BaseHTTPRequestHandler):
    def respond(self, body, status=200, mime="application/json"):
        if not isinstance(body, bytes):
            body = json.dumps(body, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store" if mime == "application/json" else "no-cache")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; object-src 'none'",
        )
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def valid_host(self):
        return self.headers.get("Host") in {
            f"{host}:{self.server.server_port}" for host in ("127.0.0.1", "localhost")
        }

    def do_GET(self):
        if not self.valid_host():
            return self.respond({"error": "Local access only"}, 403)
        url = urlsplit(self.path)
        args = parse_qs(url.query)
        batch = args.get("id", [""])[0]
        name = args.get("name", [""])[0]
        try:
            if url.path == "/api/catalog":
                return self.respond({"batches": data.catalog(), "token": self.server.token})
            if url.path == "/api/operations":
                return self.respond(data.operations(batch, args.get("month", [""])[0]))
            if url.path == "/api/quality":
                return self.respond(data.quality(data.select_batch(batch, ready=False)))
            if url.path == "/api/lineage":
                return self.respond(data.lineage(batch))
            if url.path == "/api/performance":
                return self.respond(data.benchmarks())
            if url.path == "/api/incident":
                return self.respond(dict(**data.incident(name), **self.server.jobs.state(name)))
            asset = url.path[1:] or "index.html"
            if asset.startswith(".") or "/" in asset or not (STATIC / asset).is_file():
                return self.respond({"error": "Not found"}, 404)
            self.respond(
                (STATIC / asset).read_bytes(),
                mime=guess_type(asset)[0] or "application/octet-stream",
            )
        except ValueError as error:
            self.respond({"error": str(error)}, 400)
        except (OSError, data.duckdb.Error, KeyError, IndexError) as error:
            self.log_error("%s", error)
            self.respond(
                {"error": "Output unavailable. Check the local pipeline files and refresh."},
                503,
            )

    def do_POST(self):
        if (
            not self.valid_host()
            or self.path != "/api/incident"
            or self.headers.get("Origin") != "http://" + self.headers["Host"]
            or self.headers.get("X-AeroFlow") != self.server.token
        ):
            return self.respond({"error": "Refresh the local dashboard to start a drill."}, 403)
        try:
            size = int(self.headers.get("Content-Length", 0))
            if not 0 < size <= 512:
                raise ValueError("Invalid request size")
            body = json.loads(self.rfile.read(size))
            if not isinstance(body, dict) or not all(isinstance(v, str) for v in body.values()):
                raise ValueError("Expected a drill selection")
            self.server.jobs.start(body.get("name"), body.get("action"), body.get("run"))
            self.respond({"queued": True}, 202)
        except (Conflict, ValueError) as error:
            self.respond({"error": str(error)}, 409 if isinstance(error, Conflict) else 400)


def create(port):
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.token = secrets.token_hex(24)
    server.jobs = Jobs()
    return server


if __name__ == "__main__":
    with create(int(os.environ.get("DASHBOARD_PORT", "8765"))) as app:
        print(f"AeroFlow · http://127.0.0.1:{app.server_port}", flush=True)
        app.serve_forever()
