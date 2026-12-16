# Data sync

## Overview

`dbt-coves data-sync` uploads Airflow's own metadata tables (DAGs, DAG runs, task instances, etc.) from Airflow's backend database into your analytics warehouse, so you can build dbt models on top of your own orchestration history - run durations, failure rates, DAG activity, and so on.

```console
dbt-coves data-sync <destination>
```

Where `destination` is one of:

- [_snowflake_](snowflake/): sync Airflow tables into Snowflake
- [_redshift_](redshift/): sync Airflow tables into Redshift

Under the hood this uses [`dlt`](https://dlthub.com/)'s `sql_database` source against Airflow's metadata database, and loads into the chosen destination via a `dlt` pipeline.

Airflow 3 task workers can't reach the metadata database, so on Airflow 3 the same records are read through the Airflow REST API instead (see [Airflow 3](#airflow-3)).

## Default tables

Regardless of destination, the following Airflow metadata tables are always synced:

```
ab_permission, ab_role, ab_user, dag, dag_run, dag_tag,
import_error, job, task_fail, task_instance
```

Use `--tables` to sync additional tables on top of this default set (see each destination's page for the flag).

## Load strategy

Tables are split into two groups:

- **Incrementally loaded** - `dag`, `dag_run`, `import_error`, `job`, `task_fail`, `task_instance` each have a known cursor column (e.g. `task_instance.updated_at`, `dag_run.execution_date`) and are loaded with `dlt`'s incremental cursor, appending only new/changed rows since the last run.
- **Fully replaced** - every other table (the rest of the default set, plus anything extra you pass via `--tables`) is reloaded in full each run (`write_disposition="replace"`).

## Source connection

Regardless of destination, the source (Airflow's metadata DB) connection string is always read from the environment variable:

```console
DATA_SYNC_SOURCE_CONNECTION_STRING
# SQLAlchemy-style connection string to Airflow's metadata database,
# e.g. postgresql://user:pass@host:5432/airflow
```

Destination credentials differ per target - see [snowflake](snowflake/) or [redshift](redshift/).

## Airflow 3

When `DATA_SYNC_SOURCE_AIRFLOW_API_URL` is set, data-sync reads Airflow 3's REST API instead of its database:

```console
DATA_SYNC_SOURCE_AIRFLOW_API_URL
# Base URL of the Airflow 3 api-server, e.g. http://airflow-api-server:8080
DATA_SYNC_SOURCE_AIRFLOW_API_TOKEN
# Airflow JWT used as the Bearer token (from POST {url}/auth/token)
```

These tables are loaded:

| Table | Endpoint | Load |
| --- | --- | --- |
| `dag` | `/api/v2/dags` | replaced |
| `dag_run` | `/api/v2/dags/~/dagRuns` | merged on `dag_id`, `run_id` |
| `task_instance` | `/api/v2/dags/~/dagRuns/~/taskInstances` | merged on `id` |
| `import_error` | `/api/v2/importErrors` | replaced |
| `job` | `/api/v2/jobs` | replaced |
| `ab_user`, `ab_role`, `ab_permission` | `/auth/fab/v1/users`, `/roles`, `/permissions` | replaced |

- `dag_run` and `task_instance` only request what changed since the previous successful sync (`updated_at_gte`) and update those rows in place. Runs deleted in Airflow (for example by `airflow db clean`) stay in these two tables, as with the Airflow 2 database sync.
- Columns the API renames are loaded under their database name (`dag_run_id` as `run_id`, `import_error_id` as `id`), so models written against the Airflow 2 tables keep working. The rest of the columns are what the API returns; nested values (tags, conf...) are stored as JSON.
- `ab_user`, `ab_role` and `ab_permission` come from the FAB auth manager; if Airflow uses another one, those endpoints answer 404 and the tables are skipped with a warning.
- Tables the API doesn't expose (`task_fail`, `dag_tag`, or extra names passed via `--tables`) are skipped with a warning.
- The first API sync into a dataset that an Airflow 2 sync loaded replaces those tables, since they have database columns the API doesn't return. It first copies each one to `<table>_airflow2` (for example `dag_run_airflow2`): the Airflow 2 sync only added rows to `dag_run`, `task_instance`, `job` and `import_error`, so they can hold runs that `airflow db clean` has since deleted and the API no longer returns. Drop the `_airflow2` tables once you no longer need that history.
- Before changing anything in the destination, data-sync makes one request to the API, so a wrong URL or a rejected token fails the run without dropping any table.

> **Datacoves environment:** you rarely need to set any of these `DATA_SYNC_*` variables by hand. When `dbt-coves data-sync` is run via Datacoves' `DatacovesDataSyncOperatorSnowflake` / `DatacovesDataSyncOperatorRedshift` Airflow operators, `DATA_SYNC_SOURCE_CONNECTION_STRING` (from Airflow's own `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`) on Airflow 2, or the API URL and a freshly minted token on Airflow 3, and the destination credentials are computed and injected into the task's environment automatically for that single task run - see each destination's page for details.
