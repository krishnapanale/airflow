# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import patch

import httpx2
import pytest

from airflow.providers.common.ai.hooks.a2a import A2AHook

URL = "https://agent.example.org"
INTERFACE = {"url": URL + "/rpc", "protocolVersion": "1.0", "protocolBinding": "JSONRPC", "tenant": "team"}


@pytest.fixture
def hook():
    agent = A2AHook()
    with patch.object(
        agent, "get_connection", autospec=True, return_value=SimpleNamespace(host=URL, password="token")
    ):
        yield agent


def test_agent_lifecycle(hook, monkeypatch):
    requests = []

    def handle(request):
        assert request.headers["Authorization"] == "Bearer token"
        assert request.headers["A2A-Version"] == "1.0"
        if request.method == "GET":
            assert str(request.url) == URL + "/.well-known/agent-card.json"
            return httpx2.Response(
                200, json={"supportedInterfaces": [{**INTERFACE, "protocolBinding": "GRPC"}, INTERFACE]}
            )
        assert str(request.url) == INTERFACE["url"]
        body = json.loads(request.content)
        requests.append((body["method"], body["params"]))
        task = {"id": "remote"}
        result = {"task": task} if body["method"] == "SendMessage" else task
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    client = httpx2.Client
    monkeypatch.setattr(
        httpx2, "Client", lambda **kwargs: client(transport=httpx2.MockTransport(handle), **kwargs)
    )
    assert hook.send_message("hello", "mid") == {"task": {"id": "remote"}}
    assert hook.get_task("remote", status_only=True) == {"id": "remote"}
    assert hook.cancel_task("remote") == {"id": "remote"}
    assert requests == [
        (
            "SendMessage",
            {
                "tenant": "team",
                "configuration": {"returnImmediately": True},
                "message": {"messageId": "mid", "role": "ROLE_USER", "parts": [{"text": "hello"}]},
            },
        ),
        ("GetTask", {"id": "remote", "tenant": "team", "historyLength": 0}),
        ("CancelTask", {"id": "remote", "tenant": "team"}),
    ]


@pytest.mark.parametrize(
    "url", ["https://other.example.org", "http://agent.example.org", "https://agent.example.org:444"]
)
@patch.object(A2AHook, "get_agent_card", autospec=True)
def test_rejects_foreign_interface(card, hook, url):
    card.return_value = {"supportedInterfaces": [{**INTERFACE, "url": url}]}
    with pytest.raises(ValueError, match="same-origin"):
        hook.get_task("remote")


@pytest.mark.parametrize(
    ("response", "error"),
    [
        ({"id": "wrong"}, ValueError),
        ({"error": {"code": -32000}}, RuntimeError),
        ({"result": {"id": "other"}}, ValueError),
    ],
)
def test_invalid_rpc_response(hook, monkeypatch, response, error):
    hook._interface = {k: v for k, v in INTERFACE.items() if k != "tenant"}
    hook._connection.password = None

    def handle(request):
        assert "Authorization" not in request.headers
        body = json.loads(request.content)
        assert body["params"] == {"id": "remote"}
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": body["id"], **response})

    client = httpx2.Client
    monkeypatch.setattr(
        httpx2, "Client", lambda **kwargs: client(transport=httpx2.MockTransport(handle), **kwargs)
    )
    with pytest.raises(error):
        hook.get_task("remote")


@pytest.mark.parametrize(
    "host", [None, "https://", URL + "/rpc", URL + "?key=1", URL + "#frag", "https://user@agent.example.org"]
)
def test_invalid_agent_origin(hook, host):
    hook._connection.host = host
    with pytest.raises(ValueError, match="Set Host"):
        hook.get_interface()
