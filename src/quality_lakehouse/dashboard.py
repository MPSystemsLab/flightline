"""Serve the local Flightline review desk and one isolated verification job at a time."""

import argparse
import json
import os
import subprocess
import sys
import threading
import time
import webbrowser
from datetime import UTC, datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ASSETS = Path(__file__).with_name("flightline")
FILES = {
    "/": ("index.html", "text/html"),
    "/style.css": ("style.css", "text/css"),
    "/app.js": ("app.js", "text/javascript"),
    "/mark.svg": ("mark.svg", "image/svg+xml"),
}
SAMPLES = ("fleet", "toy", "fd001")
STAGES = ("Starting local Spark", "Publishing corrected sample", "Repeating the same run ID")
ERROR = "Check Java 21, local data and the terminal log. Saved results are unchanged."


def available(name):
    return name != "fd001" or all(
        (Path("data/fd001-clean") / f).is_file() for f in ("manifest.csv", "test.txt", "train.txt")
    )


class Replays:
    """In-memory history only. No request-supplied paths, SQL or commands."""

    def __init__(self):
        self.lock = threading.Lock()
        self.jobs = []

    def history(self):
        with self.lock:
            return [dict(job) for job in self.jobs]

    def start(self, name):
        if name not in SAMPLES or not available(name):
            raise ValueError("Sample unavailable")
        with self.lock:
            if self.jobs and self.jobs[0]["status"] == "running":
                return False
            job = dict(
                name=name, started=datetime.now(UTC).isoformat(), status="running", stage=STAGES[0]
            )
            self.jobs = [job, *self.jobs[:9]]
            threading.Thread(target=self._verify, args=(job,), daemon=True).start()
            return True

    def _verify(self, job):
        start = time.monotonic()
        name = job["name"]
        try:
            cmd = [sys.executable, "-u", "-m", "quality_lakehouse.snapshots", "--verify", name]
            with subprocess.Popen(cmd, text=True, stdout=subprocess.PIPE) as proc:
                timer = threading.Timer(900, proc.kill)
                timer.start()
                try:
                    proof = None
                    for raw in proc.stdout:
                        line = raw.strip()
                        if line in STAGES:
                            with self.lock:
                                job["stage"] = line
                        if line.startswith("{"):
                            proof = json.loads(line)
                    saved = (ASSETS / "snapshots" / f"{name}.json").read_text()
                    if proc.wait() or proof != json.loads(saved)["replay"]:
                        raise ValueError("Replay did not match recorded evidence")
                finally:
                    timer.cancel()
            result = {"status": "verified", "proof": proof, "stage": "Verified"}
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            print(f"Replay failed for {name}: {exc}", file=sys.stderr)
            result = {"status": "failed", "stage": ERROR}
        with self.lock:
            job.update(result, seconds=round(time.monotonic() - start, 1))


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, value, code=HTTPStatus.OK, mime="application/json"):
        data = value if isinstance(value, bytes) else json.dumps(value).encode()
        self.send_response(code)
        self.send_header("Content-Type", mime + "; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; object-src 'none'; base-uri 'none'; "
            "frame-ancestors 'none'; form-action 'none'",
        )
        self.end_headers()
        self.wfile.write(data)

    def local(self):
        return self.headers.get("Host") in {
            f"{host}:{self.server.server_port}" for host in ("localhost", "127.0.0.1")
        }

    def do_GET(self):
        if not self.local():
            return self.reply({"error": "Local only"}, 403)
        if self.path in FILES:
            file, mime = FILES[self.path]
            return self.reply((ASSETS / file).read_bytes(), mime=mime)
        if self.path == "/api/replays":
            return self.reply(self.server.replays.history())
        for name in SAMPLES:
            if self.path == f"/api/batches/{name}":
                report = json.loads((ASSETS / "snapshots" / f"{name}.json").read_text())
                return self.reply({**report, "available": available(name)})
        self.reply({"error": "Unknown resource"}, 404)

    def do_POST(self):
        if (
            not self.local()
            or self.headers.get("Origin") != "http://" + self.headers["Host"]
            or self.headers.get("X-Flightline") != "verify"
            or self.headers.get("Content-Length", "0") != "0"
            or self.headers.get("Transfer-Encoding")
        ):
            return self.reply({"error": "Use the local replay control"}, 403)
        for name in SAMPLES:
            if self.path == f"/api/replays/{name}":
                try:
                    started = self.server.replays.start(name)
                except ValueError:
                    return self.reply({"error": "Local sample files unavailable"}, 422)
                if not started:
                    return self.reply({"error": "A replay is already running"}, 409)
                return self.reply({"status": "running"}, 202)
        self.reply({"error": "Unknown sample"}, 404)


def serve(port):
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.replays = Replays()
    return server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8772)
    parser.add_argument("--open", action="store_true")
    args = parser.parse_args()
    with serve(args.port) as server:
        url = f"http://127.0.0.1:{server.server_port}/"
        print(f"Flightline is ready at {url}  (Ctrl+C to stop)", flush=True)
        if args.open:
            if "WSL_DISTRO_NAME" in os.environ:
                subprocess.Popen(["explorer.exe", url])
            else:
                webbrowser.open(url)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print("Stopped.")


if __name__ == "__main__":
    main()
