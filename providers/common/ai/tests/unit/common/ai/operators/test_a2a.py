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
from datetime import timedelta
from unittest.mock import patch

import httpx2
import pytest

from airflow.providers.common.ai.hooks.a2a import A2AHook
from airflow.providers.common.ai.operators.a2a import A2AOperator
from airflow.providers.common.ai.triggers.a2a import A2ATrigger
from airflow.providers.common.compat.sdk import Connection, TaskDeferred

WORKING = {"id": "job", "status": {"state": "TASK_STATE_WORKING"}}
DONE = {
    "id": "job",
    "status": {"state": "TASK_STATE_COMPLETED"},
    "artifacts": [{"parts": [{"text": "answer"}]}],
    "history": [{"role": "ROLE_AGENT"}],
}


class Store(dict):
    set = dict.__setitem__
    delete = dict.__delitem__


@pytest.fixture
def context():
    return {"task_state_store": Store()}


@pytest.fixture
def hook():
    with patch("airflow.providers.common.ai.operators.a2a.A2AHook", autospec=True) as factory:
        yield factory.return_value


def build_operator(**kwargs):
    return A2AOperator(task_id="agent", message="hello", **kwargs)


def test_retry_reattaches_after_deferral(context, hook):
    hook.send_message.return_value = {"task": WORKING}
    with pytest.raises(TaskDeferred) as deferred:
        build_operator().execute(context)
    assert isinstance(deferred.value.trigger, A2ATrigger)
    assert deferred.value.trigger.remote_task_id == "job"
    assert deferred.value.method_name == "execute_complete"
    hook.get_task.return_value = DONE
    assert build_operator().execute(context) == DONE
    hook.send_message.assert_called_once()
    hook.get_task.assert_called_once_with("job")
    assert (
        build_operator().execute_complete(
            context, **deferred.value.kwargs, event={"state": "TASK_STATE_COMPLETED"}
        )
        == DONE
    )


def test_unknown_submission_requires_reconciliation(context, hook):
    hook.send_message.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        build_operator().execute(context)
    with pytest.raises(RuntimeError, match="outcome unknown"):
        build_operator().execute(context)
    hook.get_task.return_value = DONE
    assert build_operator(remote_task_id="job").execute(context) == DONE
    hook.send_message.assert_called_once()


@pytest.mark.parametrize(("kind", "result"), [("task", DONE), ("message", {"parts": [{"text": "hello"}]})])
def test_immediate_result(context, hook, kind, result):
    hook.send_message.return_value = {kind: result}
    assert build_operator().execute(context) == result


@pytest.mark.parametrize(
    "state",
    [
        "TASK_STATE_FAILED",
        "TASK_STATE_CANCELED",
        "TASK_STATE_REJECTED",
        "TASK_STATE_AUTH_REQUIRED",
        "TASK_STATE_INPUT_REQUIRED",
        "timeout",
    ],
)
def test_unsuccessful_event(context, hook, state):
    with pytest.raises(TimeoutError if state == "timeout" else RuntimeError):
        build_operator().execute_complete(context, "job", {"state": state})
    hook.get_task.assert_not_called()


@pytest.mark.parametrize("settings", [{"wait_timeout": timedelta(0)}, {"poll_interval": -1}])
def test_invalid_settings(settings):
    with pytest.raises(ValueError, match="positive"):
        build_operator(**settings)


def test_missing_store(hook):
    with pytest.raises(RuntimeError, match="task state store"):
        build_operator().execute({})
    hook.send_message.assert_not_called()


def test_discovery_failure_can_retry_before_submission(context, hook):
    hook.get_interface.side_effect = [TimeoutError, {}]
    hook.send_message.return_value = {"task": DONE}
    with pytest.raises(TimeoutError):
        build_operator().execute(context)
    assert build_operator().execute(context) == DONE
    hook.send_message.assert_called_once()


@pytest.mark.asyncio
async def test_submit_poll_and_resume(context, monkeypatch):
    origin = "https://agent.example.org"
    connection = Connection(conn_id="a2a_default", conn_type="generic", host=origin)
    monkeypatch.setattr(A2AHook, "get_connection", staticmethod(lambda conn_id: connection))
    methods = []

    def respond(request):
        if request.method == "GET":
            interface = {"url": origin + "/rpc", "protocolBinding": "JSONRPC", "protocolVersion": "1.0"}
            return httpx2.Response(200, json={"supportedInterfaces": [interface]})
        body = json.loads(request.content)
        methods.append(body["method"])
        if body["method"] == "SendMessage":
            result = {"task": WORKING}
        elif body["params"].get("historyLength") == 0:
            result = {"id": "job", "status": DONE["status"]}
        else:
            result = DONE
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    client = httpx2.Client
    monkeypatch.setattr(
        httpx2, "Client", lambda **kwargs: client(transport=httpx2.MockTransport(respond), **kwargs)
    )
    with pytest.raises(TaskDeferred) as deferred:
        build_operator().execute(context)
    _, trigger_args = deferred.value.trigger.serialize()
    event = await anext(A2ATrigger(**trigger_args).run())
    assert event.payload == {"state": "TASK_STATE_COMPLETED", "remote_task_id": "job"}
    result = build_operator().execute_complete(context, **deferred.value.kwargs, event=event.payload)
    assert result == DONE
    assert methods == ["SendMessage", "GetTask", "GetTask"]
