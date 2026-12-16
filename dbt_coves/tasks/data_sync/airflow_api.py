"""
Airflow 3 source for data-sync: reads the metadata through the Airflow REST API.

Airflow 3 task workers have no access to the metadata database, so instead of
reading its tables we page through the API endpoints that expose the same
records and load each one into the table of the same name.
"""

from datetime import datetime, timedelta, timezone

import requests
from rich.console import Console

console = Console()

# The dlt pipeline, source and schema name. The pipeline is not the one the
# database sync uses, so its state and schema (which describe the database
# tables) are never restored into an API sync.
SOURCE_NAME = "airflow_api"

VERSION_TABLE = "_dlt_version"
# Where dlt stores the pipeline state in the dataset; how we tell whether this
# dataset has been loaded through the API before.
STATE_TABLE = "_dlt_pipeline_state"

# The first API sync keeps a copy of each table it replaces under this suffix:
# an Airflow 2 sync appended to dag_run, task_instance, job and import_error, so
# they can hold rows the metadata database (and so the API) no longer has, for
# example after `airflow db clean`.
REPLACED_TABLE_SUFFIX = "_airflow2"

# Nested values (dag tags, run conf, rendered fields...) are stored as JSON in
# their own column instead of being split into child tables or columns.
MAX_TABLE_NESTING = 0

# The API caps a page at 100 items by default; a deployment can lower or raise
# that cap, so paging never relies on getting full pages.
PAGE_SIZE = 100
REQUEST_TIMEOUT = 120

# The incremental cursor is this machine's clock, compared with the server's
# updated_at: ask for a little more than needed to cover clock skew (the rows
# are merged on their primary key, so the overlap does not duplicate them).
CURSOR_OVERLAP = timedelta(minutes=10)

# Endpoints of the FAB auth manager, missing when Airflow uses another one.
FAB_ENDPOINTS_PREFIX = "/auth/fab/"

# table -> (endpoint, key holding the items, primary key, incremental).
# Incremental tables are requested with `updated_at_gte` set to the start of
# the previous successful sync and merged on their primary key, so a run or
# task instance that changed state since then is updated in place. The API
# filters on `updated_at` but does not return it, so the cursor is kept in the
# pipeline state rather than read from the records.
AIRFLOW_3_TABLES = {
    "dag": ("/api/v2/dags", "dags", "dag_id", False),
    "dag_run": ("/api/v2/dags/~/dagRuns", "dag_runs", ("dag_id", "run_id"), True),
    "task_instance": (
        "/api/v2/dags/~/dagRuns/~/taskInstances",
        "task_instances",
        "id",
        True,
    ),
    "import_error": ("/api/v2/importErrors", "import_errors", "id", False),
    "job": ("/api/v2/jobs", "jobs", "id", False),
    "ab_user": ("/auth/fab/v1/users", "users", "username", False),
    "ab_role": ("/auth/fab/v1/roles", "roles", "name", False),
    "ab_permission": ("/auth/fab/v1/permissions", "actions", None, False),
}

# Offset paging needs a stable order, or rows that change while we page can
# move between pages and be missed. The FAB endpoints are left in their default
# order (roles cannot be ordered by id, and these tables rarely change).
ORDER_BY = {
    "dag": "dag_id",
    "dag_run": "id",
    "task_instance": "id",
    "import_error": "id",
    "job": "id",
}

# The API renames a few metadata columns; load them under the database column
# name so models written against the Airflow 2 tables keep working.
COLUMN_RENAMES = {
    "dag_run": {"dag_run_id": "run_id"},
    "task_instance": {"dag_run_id": "run_id"},
    "import_error": {"import_error_id": "id"},
}


def _renamed(pages, renames: dict):
    for items in pages:
        if renames:
            items = [
                {renames.get(key, key): value for key, value in item.items()}
                for item in items
            ]
        yield items


class AirflowApiClient:
    def __init__(self, base_url: str, token: str):
        self.base_url = base_url.rstrip("/")
        self.session = requests.Session()
        self.session.headers["Authorization"] = f"Bearer {token}"

    def check_access(self) -> None:
        """Fail if the API cannot be read (wrong URL, rejected token).

        Run before anything in the destination is changed, so a bad URL or
        token does not leave the first API sync's dropped tables unreplaced.
        """
        response = self.session.get(
            f"{self.base_url}{AIRFLOW_3_TABLES['dag'][0]}",
            params={"limit": 1},
            timeout=REQUEST_TIMEOUT,
        )
        response.raise_for_status()

    def pages(self, endpoint: str, items_key: str, params: dict = None):
        """Yield every page of items of a list endpoint (limit/offset paging)."""
        offset = 0
        while True:
            response = self.session.get(
                f"{self.base_url}{endpoint}",
                params={**(params or {}), "limit": PAGE_SIZE, "offset": offset},
                timeout=REQUEST_TIMEOUT,
            )
            if response.status_code == 404 and endpoint.startswith(
                FAB_ENDPOINTS_PREFIX
            ):
                console.print(
                    f"[yellow]Skipping {self.base_url}{endpoint}: not found (404). "
                    "This Airflow does not use the FAB auth manager, or the API "
                    "URL is wrong.[/yellow]"
                )
                return
            response.raise_for_status()
            body = response.json()
            items = body.get(items_key) or []
            if not items:
                return
            yield items
            offset += len(items)
            # The server may cap the page below PAGE_SIZE, so a short page is
            # not the last one; total_entries says when we are done.
            total = body.get("total_entries")
            if total is not None and offset >= total:
                return


def airflow_api_source(base_url: str, token: str, tables: list):
    """Return a dlt source with one resource per requested table."""
    import dlt

    client = AirflowApiClient(base_url, token)

    @dlt.source(name=SOURCE_NAME, max_table_nesting=MAX_TABLE_NESTING)
    def airflow_api():
        for table in tables:
            yield _resource(client, table)

    return airflow_api()


def _resource(client, table):
    import dlt

    endpoint, items_key, primary_key, incremental = AIRFLOW_3_TABLES[table]
    renames = COLUMN_RENAMES.get(table)
    order = {"order_by": ORDER_BY[table]} if table in ORDER_BY else {}
    if not incremental:
        return dlt.resource(
            _renamed(client.pages(endpoint, items_key, dict(order)), renames),
            name=table,
            write_disposition="replace",
            primary_key=primary_key,
        )

    @dlt.resource(name=table, write_disposition="merge", primary_key=primary_key)
    def records():
        state = dlt.current.resource_state()
        updated_since = state.get("updated_since")
        started_at = (datetime.now(timezone.utc) - CURSOR_OVERLAP).isoformat()
        params = dict(order)
        if updated_since:
            params["updated_at_gte"] = updated_since
        yield from _renamed(client.pages(endpoint, items_key, params), renames)
        # Only reached once every page was read; the state is committed with
        # the load, so a failed load retries from the same point.
        state["updated_since"] = started_at

    return records


def replace_tables_from_a_database_sync(pipeline, tables: list) -> None:
    """Replace the tables an Airflow 2 (database) sync left in the dataset.

    They hold the database's columns, some of them NOT NULL, that the API does
    not return, so the API records cannot be loaded into them. Each one is
    first copied to `<table>_airflow2` (never overwriting an existing copy), as
    it can hold rows the API no longer returns, then dropped. Runs until an
    API sync has stored its pipeline state in the dataset, i.e. until one has
    completed, so it also clears what a failed first attempt left. Only the
    Airflow tables this source loads are touched.

    Until then the local pipeline is dropped too: the pipeline name does not
    depend on the dataset, so on a machine that keeps its pipelines folder the
    local schema and incremental cursor may come from another dataset or from
    a failed attempt, and dlt keeps them when the dataset has no state.
    """
    pipeline.sync_destination()
    with pipeline.destination_client() as job_client:
        initialized = job_client.is_storage_initialized()
        if initialized and _has_stored_state(job_client, pipeline.pipeline_name):
            return
    pipeline.drop()
    if not initialized:
        return
    with pipeline.destination_client() as job_client:
        existing = _existing_tables(job_client, tables)
        copies = _existing_tables(
            job_client, [t + REPLACED_TABLE_SUFFIX for t in existing]
        )
        has_versions = bool(_existing_tables(job_client, [VERSION_TABLE]))
        # Merged tables are loaded through the staging dataset first, where
        # the database sync left the same tables with the same columns.
        with job_client.with_staging_dataset():
            has_staging = job_client.is_storage_initialized()
            has_staging_versions = has_staging and bool(
                _existing_tables(job_client, [VERSION_TABLE])
            )
    to_copy = [t for t in existing if t + REPLACED_TABLE_SUFFIX not in copies]
    if existing:
        console.print(
            "First Airflow 3 sync into this dataset: replacing the existing "
            f"tables (from an Airflow 2 sync or a failed attempt): {', '.join(existing)}"
        )
    if to_copy:
        console.print(
            "Keeping their current rows in: "
            + ", ".join(t + REPLACED_TABLE_SUFFIX for t in to_copy)
        )
    with pipeline.sql_client() as client:
        for table in to_copy:
            client.execute_sql(
                "CREATE TABLE "
                f"{client.make_qualified_table_name(table + REPLACED_TABLE_SUFFIX)} "
                f"AS SELECT * FROM {client.make_qualified_table_name(table)}"
            )
        client.drop_tables(*existing)
        if has_versions:
            _forget_stored_schema(client)
        if has_staging:
            with client.with_staging_dataset():
                client.drop_tables(*tables)
                if has_staging_versions:
                    _forget_stored_schema(client)


def _has_stored_state(job_client, pipeline_name: str) -> bool:
    """Whether a completed load stored this pipeline's state in the dataset."""
    if not _existing_tables(job_client, [STATE_TABLE]):
        return False
    return job_client.get_stored_state(pipeline_name) is not None


def _existing_tables(job_client, tables: list) -> list:
    """The tables of `tables` that exist in the job client's current dataset."""
    return [name for name, columns in job_client.get_storage_tables(tables) if columns]


def _forget_stored_schema(client) -> None:
    """Delete the versions of this source's schema stored in the dataset.

    An earlier attempt that failed may have stored the schema without its
    state; dlt would then take the tables as created and skip creating them.
    """
    client.execute_sql(
        f"DELETE FROM {client.make_qualified_table_name(VERSION_TABLE)} "
        f"WHERE {client.escape_column_name('schema_name')} = %s",
        SOURCE_NAME,
    )


def split_airflow_3_tables(requested: list) -> tuple:
    """Split a table list into the ones the Airflow 3 source can load and the rest."""
    supported, unsupported = [], []
    for table in requested:
        target = supported if table in AIRFLOW_3_TABLES else unsupported
        if table not in target:
            target.append(table)
    return supported, unsupported
