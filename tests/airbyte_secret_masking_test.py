"""`extract airbyte` must never write a connector secret unmasked.

The specs in tests/airbyte_specs/ are real connector specs, as returned by
Airbyte 2.0.1's /api/v1/*_definition_specifications/get.
"""

import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from dbt_coves.tasks.extract.airbyte import SECRET_MASK, ExtractAirbyteTask
from dbt_coves.tasks.load.airbyte import LoadAirbyteTask
from dbt_coves.utils import api_caller

SPECS_DIR = Path(__file__).parent / "airbyte_specs"


def spec(name):
    return json.loads((SPECS_DIR / f"{name}.json").read_text())


PEM = "-----BEGIN OPENSSH PRIVATE KEY-----\nabc\n-----END OPENSSH PRIVATE KEY-----"

# Secret values are all distinct so a leak of any one of them is detectable.
POSTGRES_CONFIG = {
    "host": "db.internal",
    "port": 5432,
    "database": "app",
    "schemas": ["public"],
    "username": "loader",
    "password": "pg-password",
    "ssl_mode": {
        "mode": "verify-full",
        "ca_certificate": "ca-cert",
        "client_certificate": "client-cert",
        "client_key": "client-key",
        "client_key_password": "client-key-password",
    },
    "tunnel_method": {
        "tunnel_method": "SSH_KEY_AUTH",
        "tunnel_host": "bastion",
        "tunnel_port": 22,
        "tunnel_user": "jump",
        "ssh_key": PEM,
    },
    "replication_method": {"method": "Xmin"},
    "jdbc_url_params": ["ssl=true", "password=jdbc-password"],
}
POSTGRES_SECRETS = {
    "jdbc_url_params": ["ssl=true", "password=jdbc-password"],
    "password": "pg-password",
    "ca_certificate": "ca-cert",
    "client_certificate": "client-cert",
    "client_key": "client-key",
    "client_key_password": "client-key-password",
    "ssh_key": PEM,
}
POSTGRES_PLAIN = {
    ("host",): "db.internal",
    ("port",): 5432,
    ("schemas",): ["public"],
    ("username",): "loader",
    ("ssl_mode", "mode"): "verify-full",
    ("tunnel_method", "tunnel_method"): "SSH_KEY_AUTH",
    ("tunnel_method", "tunnel_user"): "jump",
    ("replication_method", "method"): "Xmin",
}

KAFKA_CONFIG = {
    "bootstrap_servers": "broker:9092",
    "protocol": {
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "PLAIN",
        "sasl_jaas_config": 'PlainLoginModule required username="u" password="kpw";',
    },
}


def task():
    return ExtractAirbyteTask.__new__(ExtractAirbyteTask)


def find(config, *path):
    for key in path:
        config = config[key]
    return config


def assert_no_secret_values(text, secrets):
    for value in secrets:
        assert value not in text, value


@pytest.mark.parametrize(
    "name,expected",
    [
        (
            "source-postgres",
            {
                "password",
                "ca_certificate",
                "client_certificate",
                "client_key",
                "client_key_password",
                "ssh_key",
                "tunnel_user_password",
            },
        ),
        ("source-kafka", {"sasl_jaas_config", "schema_registry_password"}),
        (
            "destination-snowflake",
            {
                "password",
                "private_key",
                "private_key_password",
                "programmatic_access_token",
            },
        ),
        (
            "destination-redshift",
            {
                "password",
                "access_key_id",
                "secret_access_key",
                "ssh_key",
                "tunnel_user_password",
            },
        ),
    ],
)
def test_secret_fields_are_read_from_real_specs(name, expected):
    assert task()._get_airbyte_secret_fields_for_definition(spec(name)) == expected


@pytest.mark.parametrize("with_spec", [True, False], ids=["spec", "by-name"])
def test_postgres_ssh_and_ssl_secrets_are_masked(with_spec):
    config = copy.deepcopy(POSTGRES_CONFIG)
    the_spec = spec("source-postgres") if with_spec else None
    masked = task()._mask_secrets(config, the_spec, "source 'pg'")
    assert_no_secret_values(json.dumps(masked), ALL_SECRETS)
    for path, value in POSTGRES_PLAIN.items():
        assert find(masked, *path) == value


@pytest.mark.parametrize("with_spec", [True, False], ids=["spec", "by-name"])
def test_kafka_jaas_config_is_masked(with_spec):
    config = copy.deepcopy(KAFKA_CONFIG)
    # No "password=" in the value, so only the spec or the field name can catch it.
    config["protocol"]["sasl_jaas_config"] = "ScramLoginModule required;"
    the_spec = spec("source-kafka") if with_spec else None
    masked = task()._mask_secrets(config, the_spec, "source 'kafka'")
    assert masked["protocol"]["sasl_jaas_config"] == SECRET_MASK
    assert masked["protocol"]["sasl_mechanism"] == "PLAIN"


def test_with_a_spec_only_its_secret_fields_are_masked_by_name():
    # Airbyte masks by the same spec, and every extra mask must be supplied on load.
    config = {"host": "h", "api_key": "not-marked", "password": "pg-password"}
    masked = task()._mask_secrets(config, spec("source-postgres"), "x")
    assert masked == {"host": "h", "api_key": "not-marked", "password": SECRET_MASK}


def test_no_spec_warning_gives_the_reason(capsys):
    task()._mask_secrets({}, None, "source 'pg'", "HTTP 403")
    assert "HTTP 403" in capsys.readouterr().out


def test_no_spec_prints_one_warning_per_connector(capsys):
    t = task()
    t._mask_secrets({}, None, "source 'pg'")
    t._mask_secrets({}, None, "source 'pg'")
    assert capsys.readouterr().out.count("Warning:") == 1


def test_array_of_secrets_is_masked():
    array_spec = {
        "connectionSpecification": {
            "properties": {
                "api_keys": {"type": "array", "items": {"airbyte_secret": True}}
            }
        }
    }
    for the_spec in (array_spec, None):
        masked = task()._mask_secrets({"api_keys": ["k1", "k2"]}, the_spec, "x")
        assert masked == {"api_keys": SECRET_MASK}


def test_object_marked_secret_is_masked_whole():
    object_spec = {
        "connectionSpecification": {
            "properties": {"creds": {"type": "object", "airbyte_secret": True}}
        }
    }
    masked = task()._mask_secrets(
        {"creds": {"user": "u", "value": "v"}}, object_spec, "x"
    )
    assert masked == {"creds": SECRET_MASK}


@pytest.mark.parametrize(
    "value",
    [
        PEM,
        "-----BEGIN PGP PRIVATE KEY BLOCK-----\nabc",
        "-----BEGIN RSA PRIVATE KEY-----\nabc",
        "eyJhbGciOi.eyJzdWIiOi.c2lnbmF0dXJl",
        "postgres://loader:hunter2@db/app",
        "ssl=true&password=hunter2",
        "password=hunter2",
        "https://x/api?token=abc",
        'PlainLoginModule required username="u" password="kpw";',
    ],
)
def test_credential_values_are_masked(value):
    masked = task()._mask_secrets({"notes": value}, spec("source-postgres"), "x")
    assert masked == {"notes": SECRET_MASK}


@pytest.mark.parametrize(
    "value",
    [
        "select * from users where secret = false",
        "reset_token = NULL",
        "https://x/api?next_page_token=abc",
        "https://example.com/path",
        "postgres://db.internal:5432/app",
        "-----BEGIN CERTIFICATE-----\nabc",
        "ssl=true&sslmode=require",
        "password",
    ],
)
def test_ordinary_values_are_kept(value):
    masked = task()._mask_secrets({"notes": value}, spec("source-postgres"), "x")
    assert masked == {"notes": value}


def test_list_with_a_credential_value_is_masked_whole():
    # Load restores masks by field name, so a bare string in a list can't be.
    config = {"jdbc_params": ["ssl=true", "password=hunter2"], "tags": ["a"]}
    masked = task()._mask_secrets(config, spec("source-postgres"), "x")
    assert masked == {"jdbc_params": SECRET_MASK, "tags": ["a"]}


def test_credential_looking_values_are_masked_even_when_the_spec_misses_them():
    config = {
        "host": "h",
        "notes": PEM,
        "auth_header": "eyJhbGciOi.eyJzdWIiOi.c2lnbmF0dXJl",
        "jdbc_url_params": "ssl=true&password=hunter2",
    }
    masked = task()._mask_secrets(config, spec("source-postgres"), "x")
    assert masked == {
        "host": "h",
        "notes": SECRET_MASK,
        "auth_header": SECRET_MASK,
        "jdbc_url_params": SECRET_MASK,
    }


@pytest.mark.parametrize(
    "key",
    [
        "password",
        "tunnel_user_password",
        "ssh_key",
        "sasl_jaas_config",
        "client_secret",
        "aws_secret_access_key",
        "credentials_json",
        "private_key",
        "consumer_key",
        "token_key",
        "token_secret",
        "token",
        "access_token",
        "refresh_token",
        "personal_access_token",
        "programmatic_access_token",
        "pat",
        "jwt",
        "api_key",
        "apiKey",
        "accessToken",
        "ca_certificate",
        "developer_token",
        "sas_token",
        "azure_blob_storage_sas_token",
        "bot_token",
        "ssl_key",
        "tls_key",
        "shared_key",
        "master_key",
        "pwd",
        "dsn",
    ],
)
def test_name_fallback_masks(key):
    assert task()._hide_configuration_secret_fields({key: "v"}) == {key: SECRET_MASK}


@pytest.mark.parametrize(
    "key",
    [
        "next_page_token",
        "page_token",
        "continuation_token",
        "token_expiry_date",
        "token_url",
        "secret_name",
        "secret_id",
        "primary_key",
        "keyspace",
        "host",
        "username",
        "tunnel_method",
    ],
)
def test_name_fallback_keeps(key):
    assert task()._hide_configuration_secret_fields({key: "v"}) == {key: "v"}


def test_name_fallback_skips_unset_values_and_flags():
    config = {"password": "", "api_key": None, "use_secret": True}
    assert task()._hide_configuration_secret_fields(dict(config)) == config


def test_masking_is_idempotent():
    once = task()._mask_secrets(copy.deepcopy(POSTGRES_CONFIG), None, "x")
    twice = task()._mask_secrets(copy.deepcopy(once), None, "x")
    assert once == twice


class FakeAirbyte:
    """Stands in for Airbyte's public and config APIs."""

    def __init__(self, specs, legacy_definitions=False):
        self.specs = specs  # definitionId -> spec served by the config API
        self.legacy_definitions = legacy_definitions
        self.source = {
            "sourceId": "s1",
            "definitionId": "def-postgres",
            "name": "prod-postgres",
            "sourceType": "postgres",
            "workspaceId": "w",
            "configuration": copy.deepcopy(POSTGRES_CONFIG),
        }
        self.destination = {
            "destinationId": "d1",
            "definitionId": "def-snowflake",
            "name": "snowflake-dwh",
            "destinationType": "snowflake",
            "workspaceId": "w",
            "configuration": {
                "host": "acct.snowflakecomputing.com",
                "credentials": {
                    "auth_type": "Key Pair Authentication",
                    "private_key": PEM,
                    "private_key_password": "sf-key-password",
                },
            },
        }

    def definitions(self, kind):
        ids = {"source": "def-postgres", "destination": "def-snowflake"}
        name = {"source": "source-postgres", "destination": "destination-snowflake"}
        return [
            {
                "id": ids[kind],
                "name": kind,
                "dockerRepository": f"airbyte/{name[kind]}",
                "dockerImageTag": f"{kind}-1.2.3",
            }
        ]

    def request(self, method, url, params=None, json=None, **kwargs):
        path = url.split("/api/public/v1/")[-1]
        pages = {
            "workspaces": [{"workspaceId": "w"}],
            "sources": [self.source],
            "destinations": [self.destination],
            "connections": [
                {"connectionId": "c", "sourceId": "s1", "destinationId": "d1"}
            ],
        }
        if not self.legacy_definitions:
            for kind in ("source", "destination"):
                pages[f"workspaces/w/definitions/{kind}s"] = self.definitions(kind)
        if method == "GET" and path in pages:
            return self.response(200, {"data": pages[path]})
        return self.response(404, {"message": "Object not found."})

    def post(self, url, json=None, **kwargs):
        definition_id = (json or {}).get("sourceDefinitionId") or (json or {}).get(
            "destinationDefinitionId"
        )
        if url.endswith("_definition_specifications/get") and (
            definition_id in self.specs
        ):
            return self.response(200, self.specs[definition_id])
        return self.response(404, {"message": "Object not found."})

    @staticmethod
    def response(status, body):
        return SimpleNamespace(
            status_code=status, text=json.dumps(body), json=lambda: body
        )


def run_extract(tmp_path, monkeypatch, fake):
    monkeypatch.setattr(api_caller.requests, "request", fake.request)
    monkeypatch.setattr(api_caller.requests, "post", fake.post)
    t = task()
    t.coves_config = SimpleNamespace(
        integrated={
            "extract": {
                "airbyte": {
                    "path": str(tmp_path),
                    "host": "http://airbyte",
                    "port": None,
                    "api_key": None,
                }
            }
        }
    )
    t.args = SimpleNamespace(uuid=None)
    t.run()
    return {
        p.relative_to(tmp_path).as_posix(): json.loads(p.read_text())
        for p in tmp_path.rglob("*")
        if p.is_file()
    }


ALL_SECRETS = [
    *(v for v in POSTGRES_SECRETS.values() if isinstance(v, str)),
    "jdbc-password",
    "sf-key-password",
]


@pytest.mark.parametrize(
    "specs,legacy",
    [
        ({"def-postgres": spec("source-postgres")}, False),  # one spec missing
        ({}, False),  # config API unreachable
        ({}, True),  # no definitions endpoint either: the reported case
    ],
    ids=["mixed", "no-specs", "no-definitions"],
)
def test_extract_writes_no_plaintext_secrets(tmp_path, monkeypatch, specs, legacy):
    fake = FakeAirbyte(specs, legacy_definitions=legacy)
    files = run_extract(tmp_path, monkeypatch, fake)
    assert {"sources/prod-postgres.json", "destinations/snowflake-dwh.json"} <= set(
        files
    )
    assert len([f for f in files if f.startswith("connections/")]) == 1
    assert_no_secret_values(json.dumps(files), ALL_SECRETS)
    source = files["sources/prod-postgres.json"]
    assert source["configuration"]["host"] == "db.internal"
    expected_version = "unknown" if legacy else "source-1.2.3"
    assert source["connectorVersion"] == expected_version


def test_extract_then_load_restores_every_secret(tmp_path, monkeypatch):
    fake = FakeAirbyte({"def-postgres": spec("source-postgres")})
    snowflake_config = copy.deepcopy(fake.destination["configuration"])
    files = run_extract(tmp_path / "extract", monkeypatch, fake)

    secrets = tmp_path / "secrets"
    (secrets / "sources").mkdir(parents=True)
    (secrets / "destinations").mkdir(parents=True)
    (secrets / "sources" / "prod-postgres.json").write_text(
        json.dumps(POSTGRES_SECRETS)
    )
    (secrets / "destinations" / "snowflake-dwh.json").write_text(
        json.dumps({"private_key": PEM, "private_key_password": "sf-key-password"})
    )
    load = LoadAirbyteTask.__new__(LoadAirbyteTask)
    load.secrets_manager, load.secrets_path = None, str(secrets)

    source = load._get_secrets(files["sources/prod-postgres.json"], "sources")
    assert source["configuration"] == POSTGRES_CONFIG
    destination = load._get_secrets(
        files["destinations/snowflake-dwh.json"], "destinations"
    )
    assert destination["configuration"] == snowflake_config


def test_load_restores_secrets_inside_lists_and_camel_case_fields():
    load = LoadAirbyteTask.__new__(LoadAirbyteTask)
    config = {
        "apiKey": SECRET_MASK,
        "streams": [{"name": "s1", "api_key": SECRET_MASK}],
    }
    assert sorted(load._discover_hidden_keys(config, SECRET_MASK, [])) == [
        "apiKey",
        "api_key",
    ]
    load._update_connection_config_secret_fields(
        config, SECRET_MASK, {"apikey": "k1", "api_key": "k2"}, "x"
    )
    assert config == {"apiKey": "k1", "streams": [{"name": "s1", "api_key": "k2"}]}


def test_unpaginated_list_endpoints_do_not_loop(monkeypatch):
    """Airbyte's workspaces/{id}/definitions/* ignore limit/offset (583 items)."""
    calls = []
    everything = [{"id": str(i)} for i in range(583)]

    def request(method, url, params=None, **kwargs):
        calls.append(params)
        return FakeAirbyte.response(200, {"data": everything})

    monkeypatch.setattr(api_caller.requests, "request", request)
    caller = api_caller.AirbyteApiCaller.__new__(api_caller.AirbyteApiCaller)
    caller.base_url, caller.headers, caller.workspace_id = "http://x", {}, "w"
    assert len(caller._get_all("sources")) == 583
    caller.load_definitions()
    assert len(caller.source_definitions) == 583
    assert len(calls) == 3


def test_unpaginated_endpoint_with_exactly_one_page_does_not_loop(monkeypatch):
    calls = []
    page = [{"id": str(i)} for i in range(100)]

    def request(method, url, params=None, **kwargs):
        calls.append(params)
        return FakeAirbyte.response(200, {"data": page})

    monkeypatch.setattr(api_caller.requests, "request", request)
    caller = api_caller.AirbyteApiCaller.__new__(api_caller.AirbyteApiCaller)
    caller.base_url, caller.headers = "http://x", {}
    assert len(caller._get_all("sources")) == 100
    assert len(calls) == 2


def test_load_matches_the_definition_by_id_before_type():
    load = LoadAirbyteTask.__new__(LoadAirbyteTask)
    load.airbyte_api = SimpleNamespace(
        source_definitions=[
            {"id": "fork", "dockerRepository": "myorg/source-postgres"},
            {"id": "official", "dockerRepository": "airbyte/source-postgres"},
        ]
    )
    exported = {"definitionId": "official", "sourceType": "postgres"}
    assert load._get_definition(exported, "source")["id"] == "official"
    assert load._get_definition({"sourceType": "postgres"}, "source")["id"] == "fork"
