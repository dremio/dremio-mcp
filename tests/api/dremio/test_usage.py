#
#  Copyright (C) 2017-2025 Dremio Corporation
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
#

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pandas as pd
import pytest

from dremioai.api.dremio import usage as usage_mod
from dremioai.api.dremio.usage import (
    Params,
    Usage,
    UsageData,
    UsageType,
    get_consolidated_usage,
    get_usage,
)

DAY1 = datetime(2025, 1, 1, tzinfo=timezone.utc)
DAYS = [DAY1 + timedelta(days=i) for i in range(3)]
PROJECTS = ["proj-a", "proj-b", "proj-c"]


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _filter_for(start: datetime, end: datetime) -> str:
    return f"start_time >= {_ms(start)} && start_time <= {_ms(end)}"


class FakeClient:
    """Stands in for DremioAsyncHttpClient and records every request."""

    requests = []
    respond = None

    def __init__(self):
        pass

    async def get(self, endpoint, params=None, deser=None, **kw):
        FakeClient.requests.append(dict(params or {}))
        return FakeClient.respond(params or {})


@pytest.fixture
def fake_client():
    FakeClient.requests = []
    FakeClient.respond = lambda params: Usage(data=[], nextPageToken=None)
    with patch.object(usage_mod, "AsyncHttpClient", FakeClient):
        yield FakeClient


def _project_usages():
    return [
        UsageData(
            id=p,
            type=UsageType.PROJECT,
            startTime=d,
            endTime=d + timedelta(days=1),
            usage=1.0,
        )
        for p, d in zip(PROJECTS, DAYS)
    ]


def _engine_row_for(params):
    # echo the requested filter back so each result can be matched to its request
    return Usage(
        data=[
            UsageData(
                id=f"engine-{params.get('filter')}",
                type=UsageType.ENGINE,
                startTime=DAY1,
                endTime=DAY1,
                usage=2.0,
            )
        ]
    )


@pytest.mark.asyncio
async def test_get_usage_for_usages_uses_each_usage_period_and_project(fake_client):
    fake_client.respond = _engine_row_for
    params = Params(groupBy=UsageType.ENGINE)
    usages = _project_usages()

    df = await get_usage(
        "uri",
        "pat",
        params=params,
        usages=usages,
        use_df=True,
        add_project_id=True,
    )

    expected_filters = [_filter_for(u.start, u.end) for u in usages]
    assert sorted(r["filter"] for r in fake_client.requests) == sorted(
        expected_filters
    )
    assert all(r["groupBy"] == "ENGINE" for r in fake_client.requests)

    # each result row is labelled with the project of the usage it was asked for
    got = dict(zip(df["id"], df["project_id"]))
    assert got == {f"engine-{f}": p for f, p in zip(expected_filters, PROJECTS)}

    # the caller's params is left alone
    assert params.filter == {}
    assert params.pageToken is None


@pytest.mark.asyncio
async def test_get_usage_for_project_ids_labels_each_project(fake_client):
    fake_client.respond = lambda params: Usage(
        data=[
            UsageData(
                id="row", type=UsageType.PROJECT, startTime=DAY1, endTime=DAY1, usage=1
            )
        ]
    )
    params = Params().for_times(DAYS[0], DAYS[2])
    before = params.model_copy(deep=True)

    df = await get_usage(
        "uri",
        "pat",
        project_ids=PROJECTS,
        params=params,
        use_df=True,
        add_project_id=True,
    )

    assert sorted(df["project_id"]) == PROJECTS
    assert [r["filter"] for r in fake_client.requests] == [
        _filter_for(DAYS[0], DAYS[2])
    ] * len(PROJECTS)
    assert params == before
    assert "project_id" not in params.filter


@pytest.mark.asyncio
async def test_get_consolidated_usage_queries_each_project_row(fake_client):
    project_rows = Usage(data=_project_usages())

    def respond(params):
        if params.get("groupBy") == "ENGINE":
            return _engine_row_for(params)
        return project_rows

    fake_client.respond = respond
    engines_per_project = pd.DataFrame(
        [{"project_id": p, "name": f"eng-{p}"} for p in PROJECTS]
    )
    instance = MagicMock()
    instance.dremio.uri = "https://test.dremio.cloud"
    instance.dremio.pat = "test-pat"

    with (
        patch.object(usage_mod.settings, "instance", return_value=instance),
        patch.object(
            usage_mod,
            "get_engines_per_project",
            new=AsyncMock(return_value=engines_per_project),
        ),
    ):
        _, projects_usage, engines_usage = await get_consolidated_usage()

    assert list(projects_usage["project_id"]) == PROJECTS

    engine_requests = [r for r in fake_client.requests if r.get("groupBy")]
    expected_filters = [_filter_for(d, d + timedelta(days=1)) for d in DAYS]
    assert sorted(r["filter"] for r in engine_requests) == sorted(expected_filters)

    got = dict(zip(engines_usage["engine_id"], engines_usage["project_id"]))
    assert got == {f"engine-{f}": p for f, p in zip(expected_filters, PROJECTS)}
