 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _howto/operator:a2a:

Run a remote agent with A2AOperator
===================================

Use :class:`~airflow.providers.common.ai.operators.a2a.A2AOperator` to send a text
message to an agent that supports the `Agent2Agent protocol <https://a2a-protocol.org/>`_.
The agent can answer immediately or create a task. For a pending task, Airflow
releases the worker slot and the triggerer polls the agent until the task finishes.

Configure the connection
------------------------

Use Airflow 3.3 or later with a running triggerer. Both workers and triggerers must
be able to reach the agent. Create an Airflow connection named ``a2a_default`` or
pass another connection ID with ``a2a_conn_id``.

* Set **Host** to the agent origin, for example ``https://agent.example.org``.
  Include any non-default port in the URL. Omit the RPC path.
* For bearer authentication, put the token in **Password** and use HTTPS.
  Leave the password empty for an agent that requires no credentials.

The hook reads ``/.well-known/agent-card.json`` and selects the first A2A 1.0
JSON-RPC interface with the same scheme, host and port. It does not follow
redirects. It sends the interface's tenant when the card declares one.

Run a task
----------

This example asks for a report and passes the response to a downstream task.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_a2a.py
    :language: python
    :start-after: [START howto_operator_a2a]
    :end-before: [END howto_operator_a2a]

An immediate reply returns the agent's message dictionary with its ``parts``.
A completed task returns the task dictionary, including any ``artifacts``,
``history`` and status message supplied by the agent. Keep results small enough
for your XCom backend. A failed, canceled or rejected task fails the Airflow task.
An agent request for more input or authentication also fails the task because the
operator cannot continue an interactive conversation.

Timeouts and retries
--------------------

The default poll interval is 10 seconds. Each attempt can wait up to one hour
by default. The trigger preserves its deadline across triggerer restarts.
On timeout, Airflow requests cancellation and fails the task. Set
``cancel_on_timeout=False`` to let the agent keep working so a retry can resume
the task. Killing a deferred task also requests cancellation. Agents can decline
cancellation, so check the agent before starting a replacement.

Airflow records the remote task ID in the task state store. A retry of the same
task instance with the same rendered message and connection ID looks up that task,
even if it has already finished. Changing either input starts a new submission.
Configure task state retention to cover the entire retry period.

If the agent might have accepted a message but Airflow did not receive or save
the task ID, a retry stops to avoid sending a duplicate. Check the agent's records
and pass the known ID as ``remote_task_id`` to resume without sending the message.
