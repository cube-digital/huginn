from pathlib import Path

import pytest
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
)

import huginn_baseline as hb

TOKEN = "tok-a"
HEADERS = {"x-huginn-token": TOKEN, "Content-Type": "application/x-protobuf"}


def make_cfg(queue_capacity=4):
    return {
        "listen": "127.0.0.1:0",
        "max_body_bytes": 1024,
        "queue_capacity": queue_capacity,
        "queue_max_bytes": 1 << 20,
        "max_in_flight": 8,
        "endpoint": "http://127.0.0.1:1",
        "headers_env": None,
        "batch_max_requests": 1,
        "batch_max_wait": 0.01,
        "batch_max_bytes": 1 << 20,
        "request_timeout": 10.0,
        "tenants": [
            {"name": "a", "token_env": "T", "records_per_second": 100, "burst": 100}
        ],
    }


@pytest.fixture
async def make_client(aiohttp_client):
    async def make(**kw):
        app = hb.make_app(make_cfg(**kw), [("a", TOKEN.encode())], {})
        # No exporter task: the test reads the queue.
        app.on_startup.clear()
        app.on_cleanup.clear()
        return await aiohttp_client(app), app[hb.STATE].exporter.queue

    return make


def logs_body():
    req = ExportLogsServiceRequest()
    rl = req.resource_logs.add()
    kv = rl.resource.attributes.add()
    kv.key = hb.PROJECT_KEY
    kv.value.string_value = "client-value"
    rec = rl.scope_logs.add().log_records.add()
    rec.body.string_value = "user alice@example.com logged in"
    return req.SerializeToString()


async def test_valid_request_is_redacted_and_queued(make_client):
    client, queue = await make_client()
    resp = await client.post("/v1/logs", data=logs_body(), headers=HEADERS)
    assert resp.status == 200
    assert await resp.read() == b""
    _, payload, _ = queue.get_nowait()
    out = ExportLogsServiceRequest.FromString(payload)
    rl = out.resource_logs[0]
    assert rl.scope_logs[0].log_records[0].body.string_value == "user <email> logged in"
    assert [(a.key, a.value.string_value) for a in rl.resource.attributes] == [
        (hb.PROJECT_KEY, "a")
    ]


async def test_unknown_token_gets_401_before_the_body_is_read(make_client):
    client, queue = await make_client()
    # The body is above max_body_bytes. A body read first would give 413.
    resp = await client.post(
        "/v1/logs", data=b"x" * 4096, headers={**HEADERS, "x-huginn-token": "wrong"}
    )
    assert resp.status == 401
    assert queue.empty()


async def test_wrong_content_type_gets_415(make_client):
    client, _ = await make_client()
    resp = await client.post(
        "/v1/logs",
        data=logs_body(),
        headers={**HEADERS, "Content-Type": "application/json"},
    )
    assert resp.status == 415


async def test_full_queue_gets_429_with_retry_after(make_client):
    client, queue = await make_client(queue_capacity=1)
    assert (
        await client.post("/v1/logs", data=logs_body(), headers=HEADERS)
    ).status == 200
    resp = await client.post("/v1/logs", data=logs_body(), headers=HEADERS)
    assert resp.status == 429
    assert resp.headers["Retry-After"] == "5"
    assert queue.qsize() == 1


async def test_upper_and_mixed_case_emails_are_redacted(make_client):
    client, queue = await make_client()
    req = ExportLogsServiceRequest()
    rec = req.resource_logs.add().scope_logs.add().log_records.add()
    rec.body.string_value = "mail ALICE@EXAMPLE.COM and Bob.Smith@Corp.Io now"
    resp = await client.post("/v1/logs", data=req.SerializeToString(), headers=HEADERS)
    assert resp.status == 200
    _, payload, _ = queue.get_nowait()
    out = ExportLogsServiceRequest.FromString(payload)
    body = out.resource_logs[0].scope_logs[0].log_records[0].body.string_value
    assert body == "mail <email> and <email> now"


def _example_config(tmp_path, replace=None):
    text = (Path(__file__).resolve().parents[3] / "huginn.example.toml").read_text()
    if replace:
        assert replace[0] in text, "example config changed shape"
        text = text.replace(*replace)
    path = tmp_path / "huginn.toml"
    path.write_text(text)
    return path


def test_request_timeout_is_read_from_the_shared_config(tmp_path):
    cfg = hb.load_config(
        _example_config(
            tmp_path, ("request_timeout_ms = 10000", "request_timeout_ms = 250")
        )
    )
    assert cfg["request_timeout"] == 0.25
    assert hb.load_config(_example_config(tmp_path))["request_timeout"] == 10.0


def test_zero_request_timeout_is_rejected_naming_the_key(tmp_path):
    with pytest.raises(SystemExit, match="exporter.request_timeout_ms"):
        hb.load_config(
            _example_config(
                tmp_path, ("request_timeout_ms = 10000", "request_timeout_ms = 0")
            )
        )


def test_request_timeout_defaults_to_10_seconds_when_the_key_is_absent(tmp_path):
    path = _example_config(tmp_path)
    lines = [
        ln
        for ln in path.read_text().splitlines()
        if not ln.startswith("request_timeout_ms")
    ]
    path.write_text("\n".join(lines) + "\n")
    assert "request_timeout_ms" not in path.read_text()
    assert hb.load_config(path)["request_timeout"] == 10.0
