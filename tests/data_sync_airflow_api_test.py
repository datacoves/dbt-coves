from unittest import mock

import dlt
import pytest

from dbt_coves.tasks.data_sync import airflow_api
from dbt_coves.tasks.data_sync.airflow_api import (
    AirflowApiClient,
    airflow_api_source,
    replace_tables_from_a_database_sync,
    split_airflow_3_tables,
)


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self.payload = payload
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)

    def json(self):
        return self.payload


def _client_returning(*pages):
    client = AirflowApiClient("http://airflow:8080/", "tok")
    client.session.get = mock.Mock(
        side_effect=[
            p if isinstance(p, FakeResponse) else FakeResponse(p) for p in pages
        ]
    )
    return client


def test_pages_follows_offset_until_total_entries(monkeypatch):
    monkeypatch.setattr(airflow_api, "PAGE_SIZE", 2)
    client = _client_returning(
        {"dags": [{"dag_id": "a"}, {"dag_id": "b"}], "total_entries": 3},
        {"dags": [{"dag_id": "c"}], "total_entries": 3},
    )

    pages = list(client.pages("/api/v2/dags", "dags", {"x": "1"}))

    assert pages == [[{"dag_id": "a"}, {"dag_id": "b"}], [{"dag_id": "c"}]]
    calls = client.session.get.call_args_list
    assert len(calls) == 2
    assert calls[0].args[0] == "http://airflow:8080/api/v2/dags"
    assert calls[0].kwargs["params"] == {"x": "1", "limit": 2, "offset": 0}
    assert calls[1].kwargs["params"] == {"x": "1", "limit": 2, "offset": 2}
    assert client.session.headers["Authorization"] == "Bearer tok"


def test_pages_keeps_going_when_the_server_caps_pages_below_page_size():
    # PAGE_SIZE is 100, but this deployment returns at most 2 per page.
    client = _client_returning(
        {"dags": [{"dag_id": "a"}, {"dag_id": "b"}], "total_entries": 3},
        {"dags": [{"dag_id": "c"}], "total_entries": 3},
    )

    pages = list(client.pages("/api/v2/dags", "dags"))

    assert [d["dag_id"] for page in pages for d in page] == ["a", "b", "c"]


def test_pages_without_total_entries_stops_on_an_empty_page():
    client = _client_returning({"dags": [{"dag_id": "a"}]}, {"dags": []})

    assert list(client.pages("/api/v2/dags", "dags")) == [[{"dag_id": "a"}]]


def test_fab_tables_are_skipped_when_airflow_has_no_fab_auth_manager():
    client = _client_returning(FakeResponse({}, status_code=404))

    assert list(client.pages("/auth/fab/v1/users", "users")) == []


def test_other_endpoints_still_fail_on_404():
    client = _client_returning(FakeResponse({}, status_code=404))

    with pytest.raises(RuntimeError):
        list(client.pages("/api/v2/dags", "dags"))


def test_pages_with_no_items_yields_nothing():
    client = _client_returning({"dags": []})

    assert list(client.pages("/api/v2/dags", "dags")) == []


def test_split_keeps_order_and_drops_duplicates():
    supported, unsupported = split_airflow_3_tables(
        ["dag", "task_fail", "dag", "my_table", "task_instance"]
    )

    assert supported == ["dag", "task_instance"]
    assert unsupported == ["task_fail", "my_table"]


def _make_pipeline(tmp_path, name, dataset="airflow"):
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.duckdb(str(tmp_path / "db.duckdb")),
        dataset_name=dataset,
        pipelines_dir=str(tmp_path / "pipelines"),
    )


@pytest.fixture
def pipeline(tmp_path):
    return _make_pipeline(tmp_path, airflow_api.SOURCE_NAME)


def test_check_access_fails_on_a_rejected_token():
    client = _client_returning(FakeResponse({}, status_code=401))

    with pytest.raises(RuntimeError):
        client.check_access()
    call = client.session.get.call_args
    assert call.args[0] == "http://airflow:8080/api/v2/dags"
    assert call.kwargs["params"] == {"limit": 1}


def _sync(pipeline, tables, fake_pages):
    """One API sync, as perform_airflow_api_sync runs it."""
    with mock.patch.object(AirflowApiClient, "pages", fake_pages):
        replace_tables_from_a_database_sync(pipeline, tables)
        pipeline.run(airflow_api_source("http://airflow", "tok", tables))


def _rows(pipeline, query):
    with pipeline.sql_client() as client:
        return [tuple(r) for r in client.execute_sql(query)]


def test_incremental_table_asks_for_updates_since_the_last_sync_and_merges(pipeline):
    calls = []

    def fake_pages(self, endpoint, items_key, params=None):
        calls.append(params)
        if len(calls) == 1:
            yield [
                {"id": "t1", "dag_run_id": "r", "state": "running"},
                {"id": "t2", "dag_run_id": "r", "state": "queued"},
            ]
        else:
            yield [{"id": "t1", "dag_run_id": "r", "state": "success"}]

    _sync(pipeline, ["task_instance"], fake_pages)
    _sync(pipeline, ["task_instance"], fake_pages)

    assert calls[0] == {"order_by": "id"}
    assert set(calls[1]) == {"order_by", "updated_at_gte"}
    assert _rows(
        pipeline, "select id, run_id, state from task_instance order by id"
    ) == [("t1", "r", "success"), ("t2", "r", "queued")]


def test_full_table_is_replaced_and_nested_values_stay_in_one_column(pipeline):
    def fake_pages(self, endpoint, items_key, params=None):
        yield [{"dag_id": "a", "tags": [{"name": "x"}]}]

    _sync(pipeline, ["dag"], fake_pages)
    _sync(pipeline, ["dag"], fake_pages)

    tables = pipeline.default_schema.data_table_names()
    assert "dag" in tables
    assert not [t for t in tables if t.startswith("dag__")]
    assert _rows(pipeline, "select count(*) from dag") == [(1,)]


def test_first_api_sync_replaces_the_tables_of_an_airflow_2_sync(tmp_path):
    # The Airflow 2 sync, as perform_database_sync runs it: its own pipeline,
    # NOT NULL columns the API does not return, and merged tables (so they are
    # also left in the staging dataset, without the id the API uses).
    @dlt.source(name="sql_database")
    def airflow_2_sync():
        yield dlt.resource(
            [{"id": 1, "action_id": 1, "view_menu_id": 1}],
            name="ab_permission",
            columns={"action_id": {"nullable": False}},
        )
        yield dlt.resource(
            [{"dag_id": "d", "run_id": "old", "state": "success"}],
            name="dag_run",
            write_disposition="merge",
            primary_key=("dag_id", "run_id"),
            columns={"state": {"nullable": False}},
        )

    _make_pipeline(tmp_path, "source").run(airflow_2_sync())

    def fake_pages(self, endpoint, items_key, params=None):
        if items_key == "actions":
            yield [{"action": {"name": "can_read"}, "resource": {"name": "DAGs"}}]
        else:
            yield [{"dag_id": "d", "dag_run_id": "new", "conf": {"a": 1}}]

    pipeline = _make_pipeline(tmp_path, airflow_api.SOURCE_NAME)
    _sync(pipeline, ["ab_permission", "dag_run"], fake_pages)
    _sync(pipeline, ["ab_permission", "dag_run"], fake_pages)

    assert _rows(pipeline, "select count(*) from ab_permission") == [(1,)]
    assert _rows(pipeline, "select dag_id, run_id from dag_run") == [("d", "new")]
    # The Airflow 2 rows are kept, as the API may no longer return them.
    assert _rows(pipeline, "select dag_id, run_id, state from dag_run_airflow2") == [
        ("d", "old", "success")
    ]
    assert _rows(pipeline, "select action_id from ab_permission_airflow2") == [(1,)]


def _create_dag_run(pipeline, run_id):
    with pipeline.sql_client() as client:
        if not client.has_dataset():
            client.create_dataset()
        table = client.make_qualified_table_name("dag_run")
        client.execute_sql(f"CREATE TABLE {table} (run_id VARCHAR)")
        client.execute_sql(f"INSERT INTO {table} VALUES ('{run_id}')")


def test_a_retried_first_sync_keeps_the_first_copy(tmp_path):
    pipeline = _make_pipeline(tmp_path, airflow_api.SOURCE_NAME)
    _create_dag_run(pipeline, "airflow 2")
    replace_tables_from_a_database_sync(pipeline, ["dag_run"])
    # A failed first API attempt left a partial dag_run behind.
    _create_dag_run(pipeline, "partial")
    replace_tables_from_a_database_sync(pipeline, ["dag_run"])

    assert _rows(pipeline, "select run_id from airflow.dag_run_airflow2") == [
        ("airflow 2",)
    ]
    assert _rows(
        pipeline,
        "select count(*) from information_schema.tables "
        "where table_schema = 'airflow' and table_name = 'dag_run'",
    ) == [(0,)]


def test_first_sync_into_a_schema_with_no_dlt_tables(tmp_path):
    # The schema was created ahead of time (for example by an admin).
    pipeline = _make_pipeline(tmp_path, airflow_api.SOURCE_NAME)
    with pipeline.sql_client() as client:
        client.create_dataset()

    def fake_pages(self, endpoint, items_key, params=None):
        yield [{"dag_id": "d", "dag_run_id": "new"}]

    _sync(pipeline, ["dag_run"], fake_pages)

    assert _rows(pipeline, "select dag_id, run_id from dag_run") == [("d", "new")]


def test_an_api_sync_that_left_its_schema_but_no_state_is_redone(tmp_path):
    def fake_pages(self, endpoint, items_key, params=None):
        yield [{"dag_id": "d", "dag_run_id": "new"}]

    _sync(_make_pipeline(tmp_path, airflow_api.SOURCE_NAME), ["dag_run"], fake_pages)
    # The schema version stays in the dataset, but the state and the table are
    # gone (a run that failed after storing the schema).
    pipeline = _make_pipeline(tmp_path, airflow_api.SOURCE_NAME)
    with pipeline.sql_client() as client:
        client.execute_sql("DELETE FROM _dlt_pipeline_state")
        client.drop_tables("dag_run")
    pipeline.drop()

    pipeline = _make_pipeline(tmp_path, airflow_api.SOURCE_NAME)
    _sync(pipeline, ["dag_run"], fake_pages)

    assert _rows(pipeline, "select dag_id, run_id from dag_run") == [("d", "new")]


def test_later_api_syncs_keep_the_loaded_rows(pipeline):
    calls = []

    def fake_pages(self, endpoint, items_key, params=None):
        calls.append(params)
        yield [{"id": f"t{len(calls)}", "dag_run_id": "r", "state": "success"}]

    _sync(pipeline, ["task_instance"], fake_pages)
    _sync(pipeline, ["task_instance"], fake_pages)

    assert _rows(pipeline, "select id from task_instance order by id") == [
        ("t1",),
        ("t2",),
    ]


def test_first_sync_into_a_second_dataset_ignores_the_local_pipeline(tmp_path):
    # Same machine and pipelines folder: an API sync into one dataset, then the
    # first API sync into another one that an Airflow 2 sync loaded.
    @dlt.source(name="sql_database")
    def airflow_2_sync():
        yield dlt.resource(
            [{"dag_id": "d", "run_id": "old", "state": "success"}],
            name="dag_run",
            columns={"state": {"nullable": False}},
        )

    _make_pipeline(tmp_path, "source", dataset="other").run(airflow_2_sync())
    calls = []

    def fake_pages(self, endpoint, items_key, params=None):
        calls.append(params)
        yield [{"dag_id": "d", "dag_run_id": "new"}]

    _sync(_make_pipeline(tmp_path, airflow_api.SOURCE_NAME), ["dag_run"], fake_pages)
    pipeline = _make_pipeline(tmp_path, airflow_api.SOURCE_NAME, dataset="other")
    _sync(pipeline, ["dag_run"], fake_pages)

    # The other dataset's cursor is not reused: its whole history is read.
    assert calls[1] == {"order_by": "id"}
    assert _rows(pipeline, "select dag_id, run_id from other.dag_run") == [("d", "new")]
    assert _rows(pipeline, "select run_id from other.dag_run_airflow2") == [("old",)]
