"""Real-network validation of the proposed fresh_connection ACTS grammar.

Network tests require a2a-sdk[http-server] and uvicorn; the fixture stays outside
scenarios/acts because that directory mirrors the upstream corpus verbatim.
"""

from __future__ import annotations
import asyncio
import json
import socket
import time
from pathlib import Path
import httpx
import pytest
from pydantic import ValidationError
import yaml
from test_suite.acts import load_suite
from test_suite.acts.dispatcher import JsonRpcDispatcher, RestDispatcher
from test_suite.acts.dispatcher.base import Dispatcher, WireResponse
from test_suite.acts.loader import ActsFileError
from test_suite.acts.runner import Outcome, Runner
from test_suite.acts.schema import Test as ActsTest, RunnerRequirement, TransportBinding

FIXTURE = Path(__file__).parent / "fixtures/h09/auth-security.acts.yaml"


def candidate():
    return load_suite(FIXTURE).by_id("SEC-AUTH-007").test


@pytest.mark.parametrize(
    "change", ["requirement", "transport", "grpc", "stream", "repeat", "raw"]
)
def test_invalid_contract(change):
    data = candidate().model_dump(exclude_none=True, mode="json")
    if change == "requirement":
        data["runner_requirements"] = []
    elif change == "transport":
        data.pop("transport")
    elif change == "grpc":
        data["transport"] = ["grpc"]
    elif change == "stream":
        data["steps"][1]["operation"] = "subscribe_to_task"
    elif change == "repeat":
        data["steps"][1]["repeat"] = {"until": "status.state == X", "max_attempts": 2}
    else:
        data["steps"][1].pop("operation")
        data["steps"][1].pop("params")
        data["steps"][1]["raw"] = {"method": "GET", "path": "/tasks/x"}
    with pytest.raises(ValidationError):
        ActsTest.model_validate(data)


# ---------------------------------------------------------------------------
# Explicit `false`: §4.5 scopes every requirement to steps that set the field
# `true`. A generator that emits default booleans must not make a runnable
# test skip, fail to load, or acquire a transport restriction.
# ---------------------------------------------------------------------------


def _candidate_with_fresh(value, *, declare):
    data = candidate().model_dump(exclude_none=True, mode="json")
    data["steps"][1]["fresh_connection"] = value
    if not declare:
        data.pop("runner_requirements")
    return data


def _load(tmp_path, data):
    document = {
        "acts_version": "1.0",
        "spec_version": "1.0",
        "suites": [{"id": "auth-security", "name": "Auth", "tests": [data]}],
    }
    path = tmp_path / "auth-security.acts.yaml"
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    return load_suite(path)


def test_explicit_false_loads_without_the_declaration(tmp_path):
    loaded = _load(tmp_path, _candidate_with_fresh(False, declare=False))
    test = loaded.by_id("SEC-AUTH-007").test
    assert test.steps[1].fresh_connection is False
    assert not test.runner_requirements


class _PlainDispatcher(Dispatcher):
    """No fresh-connection capability (the base-class default); records
    whether the runner ever reached for the fresh dispatch path."""

    binding = TransportBinding.JSONRPC

    def __init__(self):
        self.calls = []
        self.fresh_calls = []

    async def dispatch(self, operation, params=None, headers=None):
        self.calls.append(operation)
        return WireResponse(status=200, payload={})

    async def dispatch_fresh(self, operation, params=None, headers=None):
        self.fresh_calls.append(operation)
        return WireResponse(status=200, payload={})

    async def dispatch_raw(self, raw, headers=None):
        return WireResponse(status=200, payload={})

    async def stream(self, operation, params=None, headers=None):
        yield

    async def stream_raw(self, raw, headers=None):
        yield


def test_explicit_false_runs_on_a_runner_without_the_capability():
    test = ActsTest.model_validate(
        {
            "id": "FC-FALSE-001",
            "name": "Explicit false needs no capability",
            "level": "must",
            "steps": [
                {
                    "id": "get",
                    "operation": "get_task",
                    "params": {"id": "T1"},
                    "fresh_connection": False,
                    "expect": {"status": 200},
                }
            ],
        }
    )
    dispatcher = _PlainDispatcher()
    assert dispatcher.supports_fresh_connection is False
    result = asyncio.run(Runner(dispatcher, capabilities=[]).run_test(test))
    assert result.result is Outcome.PASS
    assert len(dispatcher.calls) == 1 and not dispatcher.fresh_calls


def test_true_without_the_declaration_fails_to_load(tmp_path):
    with pytest.raises(ActsFileError):
        _load(tmp_path, _candidate_with_fresh(True, declare=False))


@pytest.mark.parametrize("shape", ["streaming", "repeat"])
def test_explicit_false_loads_on_streaming_and_repeat_steps(shape):
    data = _candidate_with_fresh(False, declare=False)
    if shape == "streaming":
        data["steps"][1]["operation"] = "subscribe_to_task"
    else:
        data["steps"][1]["repeat"] = {
            "until": "status.state == X",
            "max_attempts": 2,
        }
    assert ActsTest.model_validate(data).steps[1].fresh_connection is False


@pytest.mark.parametrize("advertise", [False, True])
def test_injected_client_skips(advertise):
    async def go():
        calls = []
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda request: calls.append(request) or httpx.Response(500)
            )
        ) as client:
            dispatcher = JsonRpcDispatcher("http://sut.test", client=client)
            result = await Runner(
                dispatcher,
                capabilities=[RunnerRequirement.FRESH_CONNECTION] if advertise else [],
            ).run_test(candidate())
        assert result.result is Outcome.SKIP
        assert not result.steps and not calls

    asyncio.run(go())


@pytest.fixture
def sdk_server(tmp_path, request):
    # The ITK and SDK generate different a2a.proto descriptors. A real process
    # boundary prevents descriptor-pool collisions, as in deployed services.
    import subprocess
    import sys

    pytest.importorskip("uvicorn")
    pytest.importorskip("a2a")
    mutation = request.node.callspec.params["mutation"]
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with (tmp_path / "server.log").open("w") as log:
        process = subprocess.Popen(
            [
                sys.executable,
                str(FIXTURE.with_name("sdk_server.py")),
                str(port),
                mutation or "none",
                str(tmp_path),
            ],
            stdout=log,
            stderr=log,
        )
        deadline = time.monotonic() + 8
        try:
            while (
                not (tmp_path / "ready").exists()
                and process.poll() is None
                and time.monotonic() < deadline
            ):
                time.sleep(0.02)
            assert (tmp_path / "ready").exists(), (tmp_path / "server.log").read_text()
            yield port, tmp_path
        finally:
            process.terminate()
            process.wait(timeout=5)


@pytest.mark.parametrize("binding", ["jsonrpc", "rest"])
@pytest.mark.parametrize(
    "mutation", [None, "state", "id", "context", "message", "missing", "reuse"]
)
def test_real_sdk_and_failure_controls(sdk_server, binding, mutation):
    port, directory = sdk_server
    cls = JsonRpcDispatcher if binding == "jsonrpc" else RestDispatcher

    async def go():
        async with cls(
            f"http://127.0.0.1:{port}/{binding}/",
            default_headers={"Authorization": "Bearer acts-fixture"},
        ) as dispatcher:
            if mutation == "reuse":
                dispatcher.dispatch_fresh = dispatcher.dispatch
            return await Runner(
                dispatcher,
                capabilities=[RunnerRequirement.FRESH_CONNECTION],
                sut_behaviors=["tck-auth-required"],
            ).run_test(candidate())

    result = asyncio.run(go())
    assert result.result is (
        Outcome.PASS if mutation in (None, "reuse") else Outcome.FAIL
    ), result
    records = [
        json.loads(line)
        for line in (directory / "requests.jsonl").read_text().splitlines()
    ]
    assert len(records) == 2
    if mutation == "reuse":
        # The protocol assertions alone pass, but the independent socket
        # evidence must catch a runner silently downgrading the requirement.
        assert records[0]["client"] == records[1]["client"]
        with pytest.raises(AssertionError, match="reused original TCP connection"):
            assert records[0]["client"] != records[1]["client"], (
                "reused original TCP connection"
            )
    else:
        assert records[0]["client"] != records[1]["client"], (
            "reused original TCP connection"
        )
    assert records[1]["get"] is True
    assert all(
        r["authorization"] == "Bearer acts-fixture" and r["version"] == "1.0"
        for r in records
    )
    assert "h09=session" in records[1]["cookie"]
    if mutation not in (None, "reuse"):
        assert (
            result.steps[0].result is Outcome.PASS
            and result.steps[1].result is Outcome.FAIL
        )
    print(
        json.dumps(
            {
                "binding": binding,
                "mutation": mutation,
                "outcome": result.result.value,
                "freshness_control_rejected": mutation == "reuse",
                "requests": records,
                "checks": sum(s.checks for s in result.steps),
            }
        )
    )
