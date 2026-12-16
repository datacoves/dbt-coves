"""
Bring all common (shared across Snowflake and Redshift) dlt functionalities here
"""

import os
from datetime import datetime

from rich.console import Console

from dbt_coves.tasks.base import NonDbtBaseConfiguredTask

# These tables are always synced.  Anything else can be requested but that's on user.
DEFAULT_AIRFLOW_TABLES = [
    "ab_permission",
    "ab_role",
    "ab_user",
    "dag",
    "dag_run",
    "dag_tag",
    "import_error",
    "job",
    "task_fail",
    "task_instance",
]

# These tables have a column appropriate for incremental upload.  Everything else will just
# blindly replace the destination table.  Each tuple is (column, initial_value).
AIRFLOW_INCREMENTALS = {
    "dag": ("last_pickled", "1970-01-01T00:00:00Z"),
    "dag_run": ("execution_date", datetime.fromisoformat("1970-01-01T00:00:00Z")),
    "import_error": ("timestamp", datetime.fromisoformat("1970-01-01T00:00:00Z")),
    "job": ("start_date", datetime.fromisoformat("1970-01-01T00:00:00Z")),
    "task_fail": ("start_date", datetime.fromisoformat("1970-01-01T00:00:00Z")),
    "task_instance": ("updated_at", datetime.fromisoformat("1970-01-01T00:00:00Z")),
}

console = Console()


class BaseDataSyncTask(NonDbtBaseConfiguredTask):
    def get_source_connection_string(self):
        """Read the source: the Airflow 3 REST API when its URL and token are
        set, otherwise the metadata database connection string (Airflow 2)."""
        self.source_api_url = os.environ.get("DATA_SYNC_SOURCE_AIRFLOW_API_URL")
        self.source_api_token = os.environ.get("DATA_SYNC_SOURCE_AIRFLOW_API_TOKEN")
        if self.source_api_url:
            assert self.source_api_token, (
                "Environment variable DATA_SYNC_SOURCE_AIRFLOW_API_TOKEN is not defined"
            )
            self.source_connection_string = None
            return
        self.source_connection_string = os.environ.get(
            "DATA_SYNC_SOURCE_CONNECTION_STRING"
        )
        assert self.source_connection_string, (
            "Environment variable DATA_SYNC_SOURCE_CONNECTION_STRING is not defined"
        )

    def _pipeline(self, name: str = "source"):
        import dlt

        return dlt.pipeline(
            progress="enlighten",
            pipeline_name=name,
            destination=self.destination,
            dataset_name=self.args.source,
        )

    def perform_sync(self) -> None:
        # The API URL wins over DATA_SYNC_SOURCE_CONNECTION_STRING; say which
        # source is read so a leftover variable is easy to spot.
        if self.source_api_url:
            console.print(f"Source: Airflow REST API at {self.source_api_url}")
            self.perform_airflow_api_sync()
        else:
            console.print("Source: Airflow metadata database")
            self.perform_database_sync()

    def perform_airflow_api_sync(self) -> None:
        """Load the Airflow 3 metadata through the Airflow REST API."""
        from .airflow_api import (
            AIRFLOW_3_TABLES,
            SOURCE_NAME,
            AirflowApiClient,
            airflow_api_source,
            replace_tables_from_a_database_sync,
            split_airflow_3_tables,
        )

        tables, unsupported = split_airflow_3_tables(
            list(AIRFLOW_3_TABLES) + [t for t in self.tables if t]
        )
        if unsupported:
            console.print(
                "[yellow]Skipping tables the Airflow 3 API does not expose: "
                f"{', '.join(unsupported)}[/yellow]"
            )
        console.print(f"Loading Airflow tables into {self.destination}: {tables}")
        pipeline = self._pipeline(SOURCE_NAME)
        AirflowApiClient(self.source_api_url, self.source_api_token).check_access()
        replace_tables_from_a_database_sync(pipeline, tables)
        source = airflow_api_source(self.source_api_url, self.source_api_token, tables)
        info = pipeline.run(source)
        # str(): rich would pretty-print every field of the LoadInfo namedtuple.
        console.print(str(info))

    def perform_database_sync(self) -> None:
        """Use the sql_database source to completely load all tables in a database"""
        import dlt
        from dlt.sources.credentials import ConnectionStringCredentials

        from .sql_database import sql_database, sql_table

        # Merge the default table list with the user-requested table list, and split it into
        # incremental and full loads according to if we have an incremental column.
        full_tables = []
        incremental_tables = {}
        requested_tables = self.tables
        for i in DEFAULT_AIRFLOW_TABLES + requested_tables:
            if i in AIRFLOW_INCREMENTALS.keys():
                incremental_tables[i] = AIRFLOW_INCREMENTALS[i]
            else:
                if i not in full_tables:
                    full_tables.append(i)

        pipeline = self._pipeline()

        # By default the sql_database source reflects all tables in the schema
        # The database credentials are sourced from the `.dlt/secrets.toml` configuration
        credentials = ConnectionStringCredentials(self.source_connection_string)

        # All fully-replaced tables go at once.
        if len(full_tables):
            console.print(f"Loading full tables into {self.destination}")
            console.print("Full tables: ", str(full_tables))
            source = sql_database(credentials=credentials, table_names=full_tables)
            console.print("Run pipeline")
            info = pipeline.run(source, write_disposition="replace")
            console.print(str(info))
        # Incrementally loaded tables go one at a time, with their own cursor columns.
        for i in incremental_tables:
            console.print(f"Incrementally loading table: {i}")
            source = sql_table(
                credentials=credentials,
                table=i,
                incremental=dlt.sources.incremental(
                    incremental_tables[i][0], initial_value=incremental_tables[i][1]
                ),
            )
            info = pipeline.run(source, write_disposition="append")
            console.print(str(info))
