"""Minimal Python (aiohttp) equivalent of Huginn. For benchmark comparison only."""

import argparse
import asyncio
import hmac
import multiprocessing
import os
import re
import signal
import sys
import time
import tomllib
from urllib.parse import unquote_to_bytes

import aiohttp
from aiohttp import web
from google.protobuf.message import DecodeError
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
    ExportLogsServiceResponse,
)
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
    ExportTraceServiceResponse,
)

STATE = web.AppKey("state", object)
PROTOBUF = "application/x-protobuf"
PROJECT_KEY = "huginn.project"
EMAIL = re.compile(r"[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}", re.IGNORECASE)
MAX_ATTEMPTS, INITIAL_BACKOFF, MAX_BACKOFF = 5, 0.1, 5.0
DRAIN_SECONDS = 5.0
READY_BELOW = 0.9

SIGNALS = {
    "logs": (ExportLogsServiceRequest, ExportLogsServiceResponse),
    "traces": (ExportTraceServiceRequest, ExportTraceServiceResponse),
}


# ---------------------------------------------------------------- config


def load_config(path):
    with open(path, "rb") as f:
        raw = tomllib.load(f)
    exp = raw["exporter"]
    # Same key, default and validation as Huginn's config::parse.
    timeout_ms = exp.get("request_timeout_ms", 10000)
    if timeout_ms <= 0:
        raise SystemExit("exporter.request_timeout_ms must be above 0")
    return {
        "listen": raw["listen"],
        "max_body_bytes": raw["max_body_bytes"],
        "queue_capacity": max(raw["queue_capacity"], 1),
        "queue_max_bytes": max(raw.get("queue_max_bytes", 64 * 1024 * 1024), 1),
        "max_in_flight": max(raw.get("max_in_flight", 256), 1),
        "endpoint": exp["endpoint"].rstrip("/"),
        "headers_env": exp.get("headers_env"),
        "batch_max_requests": max(exp["batch_max_requests"], 1),
        "batch_max_wait": exp["batch_max_wait_ms"] / 1000.0,
        "batch_max_bytes": max(exp.get("batch_max_bytes", 4 * 1024 * 1024), 1),
        "request_timeout": timeout_ms / 1000.0,
        "tenants": raw.get("tenant", []),
    }


def resolve_tokens(cfg, env=os.environ):
    """Return [(name, token bytes)]. Errors name the variable, never the value."""
    out, names, tokens = [], set(), set()
    for t in cfg["tenants"]:
        token = env.get(t["token_env"], "")
        if not token:
            raise SystemExit(
                f"environment variable {t['token_env']} for tenant {t['name']} is missing or empty"
            )
        if t["name"] in names:
            raise SystemExit(f"duplicate tenant name {t['name']}")
        if token in tokens:
            raise SystemExit(
                f"tenant {t['name']} shares a token with another tenant (variable {t['token_env']})"
            )
        names.add(t["name"])
        tokens.add(token)
        out.append((t["name"], token.encode()))
    return out


def exporter_headers(cfg, env=os.environ):
    var = cfg["headers_env"]
    raw = env.get(var) if var else None
    out = {}
    for pair in (p.strip() for p in (raw or "").split(",")):
        if not pair:
            continue
        k, sep, v = pair.partition("=")
        if not sep or not k.strip():
            raise SystemExit(f"invalid header entry in environment variable {var}")
        try:
            out[k.strip()] = unquote_to_bytes(v.strip()).decode()
        except UnicodeDecodeError:
            raise SystemExit(
                f"invalid percent-encoding in a header value in environment variable {var}"
            ) from None
    return out


# ---------------------------------------------------------------- pipeline


def _str(s):
    return EMAIL.sub("<email>", s) if "@" in s else s


def _value(v):
    kind = v.WhichOneof("value")
    if kind == "string_value":
        if "@" in v.string_value:
            v.string_value = _str(v.string_value)
    elif kind == "array_value":
        for item in v.array_value.values:
            _value(item)
    elif kind == "kvlist_value":
        _attrs(v.kvlist_value.values)


def _attrs(attrs):
    for kv in attrs:
        if kv.HasField("value"):
            _value(kv.value)


def _set_project(res, project):
    attrs = res.attributes
    for i in reversed(range(len(attrs))):
        if attrs[i].key == PROJECT_KEY:
            del attrs[i]
    kv = attrs.add()
    kv.key = PROJECT_KEY
    kv.value.string_value = project


def count_records(signal, msg):
    if signal == "logs":
        return sum(len(s.log_records) for r in msg.resource_logs for s in r.scope_logs)
    return sum(len(s.spans) for r in msg.resource_spans for s in r.scope_spans)


def process_logs(req, project):
    for rl in req.resource_logs:
        _attrs(rl.resource.attributes)
        _set_project(rl.resource, project)
        for sl in rl.scope_logs:
            _attrs(sl.scope.attributes)
            for rec in sl.log_records:
                if rec.HasField("body"):
                    _value(rec.body)
                _attrs(rec.attributes)
                if "@" in rec.event_name:
                    rec.event_name = _str(rec.event_name)


def process_traces(req, project):
    for rs in req.resource_spans:
        _attrs(rs.resource.attributes)
        _set_project(rs.resource, project)
        for ss in rs.scope_spans:
            _attrs(ss.scope.attributes)
            for span in ss.spans:
                if "@" in span.name:
                    span.name = _str(span.name)
                if "@" in span.status.message:
                    span.status.message = _str(span.status.message)
                _attrs(span.attributes)
                for ev in span.events:
                    if "@" in ev.name:
                        ev.name = _str(ev.name)
                    _attrs(ev.attributes)
                for link in span.links:
                    _attrs(link.attributes)


PROCESS = {"logs": process_logs, "traces": process_traces}


# ---------------------------------------------------------------- admission


class Bucket:
    """Token bucket. An oversized request is admitted only when the bucket is full."""

    def __init__(self, rate, burst):
        self.rate, self.burst, self.tokens, self.last = (
            float(rate),
            float(burst),
            float(burst),
            None,
        )

    def try_acquire(self, n, now):
        if self.last is not None:
            self.tokens = min(self.tokens + (now - self.last) * self.rate, self.burst)
        self.last = now
        if n > self.burst:
            if self.tokens >= self.burst:
                self.tokens = 0.0
                return True
            return False
        if self.tokens >= n:
            self.tokens -= n
            return True
        return False


# ---------------------------------------------------------------- exporter


class Exporter:
    def __init__(self, cfg, headers):
        self.cfg = cfg
        self.headers = {**headers, "Content-Type": PROTOBUF}
        self.queue = asyncio.Queue(maxsize=cfg["queue_capacity"])
        self.max_bytes = cfg["queue_max_bytes"]
        self.held_bytes = 0  # queue plus the batch in flight
        self.dropped = 0
        self.session = None
        self.task = None

    def start(self):
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=self.cfg["request_timeout"])
        )
        self.task = asyncio.create_task(self._run())

    def try_enqueue(self, signal, body):
        # One item larger than the whole budget takes the whole budget.
        n = min(len(body), self.max_bytes)
        if self.held_bytes + n > self.max_bytes or self.queue.full():
            return False
        self.held_bytes += n
        self.queue.put_nowait((signal, body, n))
        return True

    def depth_ratio(self):
        return max(
            self.queue.qsize() / self.queue.maxsize, self.held_bytes / self.max_bytes
        )

    async def shutdown(self):
        try:
            await asyncio.wait_for(self.queue.join(), DRAIN_SECONDS)
        except TimeoutError:
            print(
                "export drain deadline reached; dropping remaining batches",
                file=sys.stderr,
            )
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        await self.session.close()

    async def _run(self):
        carry = None
        while True:
            first = carry or await self.queue.get()
            carry = None
            items = [first]
            size = len(first[1])
            deadline = time.monotonic() + self.cfg["batch_max_wait"]
            while len(items) < self.cfg["batch_max_requests"]:
                try:
                    nxt = self.queue.get_nowait()
                except asyncio.QueueEmpty:
                    try:
                        nxt = await asyncio.wait_for(
                            self.queue.get(), max(deadline - time.monotonic(), 0)
                        )
                    except TimeoutError:
                        break
                if (
                    nxt[0] != first[0]
                    or size + len(nxt[1]) > self.cfg["batch_max_bytes"]
                ):
                    carry = nxt
                    break
                items.append(nxt)
                size += len(nxt[1])
            # Concatenated encoded requests form one valid message (repeated resource list).
            body = items[0][1] if len(items) == 1 else b"".join(i[1] for i in items)
            try:
                await self._send(first[0], body)
            finally:
                self.held_bytes -= sum(i[2] for i in items)
                for _ in items:
                    self.queue.task_done()

    async def _send(self, signal, body):
        url = f"{self.cfg['endpoint']}/v1/{signal}"
        delay = INITIAL_BACKOFF
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                async with self.session.post(
                    url, data=body, headers=self.headers
                ) as resp:
                    if resp.status < 300:
                        return
                    if resp.status not in (429, 502, 503, 504):
                        print(
                            f"export rejected with status {resp.status}; dropping",
                            file=sys.stderr,
                        )
                        self.dropped += 1
                        return
            except (aiohttp.ClientError, TimeoutError):
                pass
            if attempt < MAX_ATTEMPTS:
                await asyncio.sleep(delay)
                delay = min(delay * 2, MAX_BACKOFF)
        print("export retries exhausted; dropping batch", file=sys.stderr)
        self.dropped += 1


# ---------------------------------------------------------------- server


class App:
    def __init__(self, cfg, tokens, exporter):
        self.cfg = cfg
        self.tokens = tokens
        self.buckets = [
            Bucket(t["records_per_second"], t["burst"]) for t in cfg["tenants"]
        ]
        self.exporter = exporter
        self.in_flight = 0
        self.requests = {}  # (tenant, signal, code) -> count
        self.records = {}  # (tenant, signal) -> count

    def resolve(self, token):
        """Compare against every token. No early return."""
        found = None
        for i, (_, tok) in enumerate(self.tokens):
            if hmac.compare_digest(token, tok):
                found = i
        return found

    async def ingest(self, request, signal):
        tenant = "unknown"
        status = 500
        try:
            token = request.headers.get("x-huginn-token")
            idx = self.resolve(token.encode()) if token is not None else None
            if idx is not None:
                tenant = self.tokens[idx][0]
            status, body = await self._handle(request, signal, idx)
        finally:
            key = (tenant, signal, status)
            self.requests[key] = self.requests.get(key, 0) + 1
        if status == 200:
            return web.Response(body=body, content_type=PROTOBUF)
        headers = {"Retry-After": "5"} if status == 429 else None
        return web.Response(status=status, headers=headers)

    async def _handle(self, request, signal, idx):
        """Order: 415, 401, in-flight 429, 413, 400, quota 429, queue 429. Returns (status, body)."""
        if (
            request.headers.get("Content-Type", "").split(";")[0].strip().lower()
            != PROTOBUF
        ):
            return 415, None
        if idx is None:
            return 401, None
        if self.in_flight >= self.cfg["max_in_flight"]:
            return 429, None
        self.in_flight += 1
        try:
            try:
                data = await request.read()
            except web.HTTPRequestEntityTooLarge:
                return 413, None
            req_cls, resp_cls = SIGNALS[signal]
            msg = req_cls()
            try:
                msg.ParseFromString(data)
            except DecodeError:
                return 400, None
            records = count_records(signal, msg)
            if not self.buckets[idx].try_acquire(records, time.monotonic()):
                return 429, None
            name = self.tokens[idx][0]
            PROCESS[signal](msg, name)
            if not self.exporter.try_enqueue(signal, msg.SerializeToString()):
                return 429, None
            key = (name, signal)
            self.records[key] = self.records.get(key, 0) + records
            return 200, resp_cls().SerializeToString()
        finally:
            self.in_flight -= 1

    async def metrics(self, request):
        out = [
            "# TYPE huginn_requests counter",
            "# HELP huginn_requests Ingest requests by tenant, signal and response code.",
        ]
        out += [
            f'huginn_requests_total{{tenant="{t}",signal="{s}",code="{c}"}} {n}'
            for (t, s, c), n in self.requests.items()
        ]
        out += [
            "# TYPE huginn_records counter",
            "# HELP huginn_records Records accepted by tenant and signal.",
        ]
        out += [
            f'huginn_records_total{{tenant="{t}",signal="{s}"}} {n}'
            for (t, s), n in self.records.items()
        ]
        out += [
            "# TYPE huginn_export_dropped counter",
            "# HELP huginn_export_dropped Batches dropped after export failed.",
            f"huginn_export_dropped_total {self.exporter.dropped}",
            "# TYPE huginn_queue_depth gauge",
            "# HELP huginn_queue_depth Batches waiting in the export queue.",
            f"huginn_queue_depth {self.exporter.queue.qsize()}",
            "# EOF",
            "",
        ]
        return web.Response(
            text="\n".join(out),
            headers={
                "Content-Type": "application/openmetrics-text; version=1.0.0; charset=utf-8"
            },
        )

    async def readyz(self, request):
        return web.Response(
            status=200 if self.exporter.depth_ratio() < READY_BELOW else 503
        )


def make_app(cfg, tokens, headers):
    exporter = Exporter(cfg, headers)
    state = App(cfg, tokens, exporter)
    app = web.Application(client_max_size=cfg["max_body_bytes"])

    async def logs(r):
        return await state.ingest(r, "logs")

    async def traces(r):
        return await state.ingest(r, "traces")

    async def healthz(_):
        return web.Response()

    app.add_routes(
        [
            web.post("/v1/logs", logs),
            web.post("/v1/traces", traces),
            web.get("/metrics", state.metrics),
            web.get("/healthz", healthz),
            web.get("/readyz", state.readyz),
        ]
    )

    async def on_start(_):
        exporter.start()

    async def on_cleanup(_):
        await exporter.shutdown()

    app.on_startup.append(on_start)
    app.on_cleanup.append(on_cleanup)
    app[STATE] = state
    return app


async def serve(cfg, tokens, headers, reuse_port):
    host, _, port = cfg["listen"].rpartition(":")
    runner = web.AppRunner(make_app(cfg, tokens, headers), access_log=None)
    await runner.setup()
    await web.TCPSite(
        runner, host.strip("[]") or None, int(port), reuse_port=reuse_port
    ).start()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    await runner.cleanup()  # stops accepting, then drains the queue for at most 5 s


def worker_main(path, reuse_port):
    cfg = load_config(path)
    asyncio.run(serve(cfg, resolve_tokens(cfg), exporter_headers(cfg), reuse_port))


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--workers", type=int, default=1)
    args = ap.parse_args()
    path = os.environ.get("HUGINN_CONFIG", "./huginn.toml")
    if args.workers <= 1:
        worker_main(path, False)
        return
    cfg = load_config(path)
    resolve_tokens(cfg), exporter_headers(cfg)  # fail fast in the parent
    procs = [
        multiprocessing.Process(target=worker_main, args=(path, True))
        for _ in range(args.workers)
    ]
    for p in procs:
        p.start()
    try:
        for p in procs:
            p.join()
    except KeyboardInterrupt:
        pass
    for p in procs:
        if p.is_alive():
            p.terminate()
        p.join()


if __name__ == "__main__":
    main()
