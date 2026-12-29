"""Helpers shared by chaos_test.py and drain_benchmark.py.

DockerCluster -> drives `docker compose` (the real deliverable).
LocalCluster  -> spawns api/reconciler/workers as subprocesses (no Docker needed).
Both expose the same tiny interface.
"""
from __future__ import annotations

import os
import random
import signal
import subprocess
import sys
import time
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent


class Api:
    def __init__(self, base: str):
        self.base = base.rstrip("/")
        self.s = requests.Session()

    def wait_healthy(self, timeout=60):
        end = time.time() + timeout
        while time.time() < end:
            try:
                if self.s.get(f"{self.base}/healthz", timeout=2).status_code == 200:
                    return
            except requests.RequestException:
                pass
            time.sleep(0.5)
        raise SystemExit(f"API at {self.base} not healthy after {timeout}s")

    def submit_batch(self, jobs: list[dict]) -> dict:
        r = self.s.post(f"{self.base}/jobs/batch", json={"jobs": jobs}, timeout=60)
        r.raise_for_status()
        return r.json()

    def stats(self, prefix: str | None = None) -> dict:
        r = self.s.get(f"{self.base}/stats", params={"key_prefix": prefix} if prefix else None, timeout=30)
        r.raise_for_status()
        return r.json()


def _run(cmd, **kw):
    return subprocess.run(cmd, cwd=ROOT, check=True, capture_output=True, text=True, **kw)


class DockerCluster:
    name = "docker"

    def start_services(self):
        pass  # `make up` already did this

    def start_workers(self, n: int):
        _run(["docker", "compose", "up", "-d", "--no-build", "--scale", f"worker={n}", "worker"])

    ensure_workers = start_workers

    def stop_workers(self):
        _run(["docker", "compose", "stop", "-t", "30", "worker"])

    def kill_random_worker(self) -> str:
        ids = _run(["docker", "compose", "ps", "-q", "worker"]).stdout.split()
        if not ids:
            return "none"
        victim = random.choice(ids)
        _run(["docker", "kill", "--signal=SIGKILL", victim])       # hard crash, no cleanup
        return victim[:12]

    def restart_redis(self):
        _run(["docker", "compose", "kill", "redis"])
        time.sleep(2)
        _run(["docker", "compose", "up", "-d", "redis"])

    def close(self):
        pass


class LocalCluster:
    name = "local"

    def __init__(self, api_port: int = 8000, env: dict | None = None):
        self.api_port = api_port
        self.env = {**os.environ, **(env or {})}
        self.procs: dict[str, subprocess.Popen] = {}
        self.workers: list[subprocess.Popen] = []
        self._n = 0
        self.logdir = ROOT / "chaos" / "results" / "local-logs"
        self.logdir.mkdir(parents=True, exist_ok=True)

    def _spawn(self, args: list[str], name: str, extra_env: dict | None = None) -> subprocess.Popen:
        log = open(self.logdir / f"{name}.log", "ab")
        return subprocess.Popen(
            [sys.executable, *args], cwd=ROOT, env={**self.env, **(extra_env or {})},
            stdout=log, stderr=log)

    def start_services(self):
        self.procs["api"] = self._spawn(
            ["-m", "uvicorn", "relayd.api:app_factory", "--factory", "--port", str(self.api_port),
             "--workers", self.env.get("API_WORKERS", "1"), "--log-level", "warning"], "api")
        self.procs["reconciler"] = self._spawn(
            ["-m", "relayd.reconciler"], "reconciler", {"METRICS_PORT": "9199"})

    def _spawn_worker(self):
        self._n += 1
        p = self._spawn(["-m", "relayd.worker"], f"worker-{self._n}", {"METRICS_PORT": str(9200 + self._n)})
        self.workers.append(p)

    def start_workers(self, n: int):
        self.workers = [w for w in self.workers if w.poll() is None]
        while len(self.workers) < n:
            self._spawn_worker()

    ensure_workers = start_workers

    def stop_workers(self):
        for w in self.workers:
            if w.poll() is None:
                w.send_signal(signal.SIGTERM)
        for w in self.workers:
            try:
                w.wait(35)
            except subprocess.TimeoutExpired:
                w.kill()
        self.workers = []

    def kill_random_worker(self) -> str:
        alive = [w for w in self.workers if w.poll() is None]
        if not alive:
            return "none"
        v = random.choice(alive)
        v.send_signal(signal.SIGKILL)
        v.wait()
        return f"pid{v.pid}"

    def restart_redis(self):
        raise SystemExit("--redis-restart is only supported in docker mode")

    def close(self):
        for p in [*self.workers, *self.procs.values()]:
            if p.poll() is None:
                p.kill()


def make_cluster(mode: str, api_port: int, env: dict | None = None):
    return DockerCluster() if mode == "docker" else LocalCluster(api_port, env)
