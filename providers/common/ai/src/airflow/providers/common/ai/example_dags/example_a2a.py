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
"""Ask an Agent2Agent server for a report and count its output artifacts."""

from __future__ import annotations

from datetime import timedelta

from airflow.providers.common.ai.operators.a2a import A2AOperator
from airflow.providers.common.compat.sdk import dag, task


# [START howto_operator_a2a]
@dag(schedule=None, tags=["example"])
def example_a2a():
    """Run with Airflow 3.3+ and an a2a_default connection."""
    report = A2AOperator(
        task_id="request_report",
        a2a_conn_id="a2a_default",
        message="Summarize the latest weekly sales report.",
        poll_interval=15,
        wait_timeout=timedelta(minutes=20),
        retries=2,
    )

    @task
    def count_artifacts(result: dict) -> int:
        return len(result.get("artifacts", []))

    count_artifacts(report.output)


example_a2a()
# [END howto_operator_a2a]
