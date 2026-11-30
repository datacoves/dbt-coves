import glob
import json
import os
import pathlib
import re
from copy import copy

from rich.console import Console

from dbt_coves.core.exceptions import DbtCovesException, MissingArgumentException
from dbt_coves.utils.api_caller import AirbyteApiCaller
from dbt_coves.utils.tracking import trackable

from .base import BaseExtractTask

console = Console()
NON_EXTRACT_KEYS = ["icon", "breakingChange", "createdAt", "updatedAt"]
SECRET_MASK = "**********"
# Backstop for when a connector's spec (and its airbyte_secret markers) can't be
# read: fields whose name looks like a credential are masked. Names are compared
# in snake_case, so camelCase keys (apiKey, accessToken) match too.
SECRET_NAME_PATTERN = re.compile(
    r"password|passwd|passphrase|secret|private_key|ssh_key|jaas|certificate"
    r"|credentials_json|service_account_info|connection_string"
    r"|(^|_)(pwd|dsn|pat|jwt)$"
    r"|(^|_)(api|access|account|client|auth|signing|encryption|consumer|hmac|ssl"
    r"|tls|shared|master)_?keys?$"
    r"|token(_key|_secret)?s?$"
)
# ...but not fields that name or locate a secret rather than hold it, or
# pagination cursors.
NOT_SECRET_NAME_PATTERN = re.compile(
    r"_(name|id|arn|path|type|method|region|url)$|page_token|continuation_token"
)
# Values that are credentials whatever their field is called. Checked always.
# Kept narrow: a masked value must be supplied again on load.
SECRET_VALUE_PATTERN = re.compile(
    r"-----BEGIN [A-Z ]*PRIVATE KEY"  # PEM, OpenSSH and PGP private keys
    r"|^eyJ[\w-]+\.[\w-]+\.[\w-]+$"  # JWT
    r"|://[^/\s:@]+:[^/\s@]+@"  # credentials in a URI: scheme://user:pass@host
    # password=... in JDBC params, query strings and JAAS configs
    r"|(^|[\s?&;,])(password|passwd|pwd|secret|api_?key|access_token|token)"
    r"=[^\s&;,]",
    re.IGNORECASE,
)
# JSON-schema keywords whose children describe the same field as their parent.
SCHEMA_COMBINATORS = ("items", "oneOf", "anyOf", "allOf", "additionalProperties")


def _snake_case(name):
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", str(name)).lower()


def _secret_by_name(name):
    name = _snake_case(name)
    return bool(SECRET_NAME_PATTERN.search(name)) and not (
        NOT_SECRET_NAME_PATTERN.search(name)
    )


class AirbyteExtractorException(DbtCovesException):
    pass


class ExtractAirbyteTask(BaseExtractTask):
    """
    Task that extracts airbyte sources, connections and destinations and stores them as json files
    """

    def _normalize_filename(self, name: str) -> str:
        """
        Normalize a string to be safe for filenames: lowercase, replace spaces and unsafe chars
        with underscores.
        """
        name = name.lower()
        name = re.sub(r"[^a-z0-9\-]+", "_", name)
        name = name.strip("_")
        return name

    @classmethod
    def register_parser(cls, sub_parsers, base_subparser):
        subparser = sub_parsers.add_parser(
            "airbyte",
            parents=[base_subparser],
            help="""Extracts airbyte sources, connections and destinations
            and stores them as json files""",
        )
        subparser.add_argument(
            "--path",
            type=str,
            help="""Path where configuration json files will be created,
            i.e. '/var/data/airbyte_extract/'""",
        )
        subparser.add_argument(
            "--host",
            type=str,
            help="Airbyte's API host, i.e. 'http://airbyte-server'",
        )
        subparser.add_argument(
            "--port",
            type=str,
            help="Airbyte's API port, i.e. '8006'",
        )
        subparser.add_argument(
            "--api-key",
            type=str,
            help="Airbyte's API key for Bearer token auth (optional for open OSS instances)",
        )
        subparser.set_defaults(cls=cls, which="airbyte")
        return subparser

    @trackable
    def run(self):
        self.extraction_results = {
            "sources": set(),
            "destinations": set(),
            "connections": set(),
        }

        extract_destination = self.get_config_value("path")
        airbyte_host = self.get_config_value("host")
        airbyte_port = self.get_config_value("port")
        airbyte_api_key = self.get_config_value("api_key")

        if not extract_destination or not airbyte_host:
            raise MissingArgumentException(["path", "host"], self.coves_config)

        extract_destination = pathlib.Path(extract_destination)

        connections_path = extract_destination / "connections"
        sources_path = extract_destination / "sources"
        destinations_path = extract_destination / "destinations"

        self.connections_extract_destination = os.path.abspath(connections_path)
        self.destinations_extract_destination = os.path.abspath(destinations_path)
        self.sources_extract_destination = os.path.abspath(sources_path)

        self.airbyte_api = AirbyteApiCaller(
            airbyte_host, api_port=airbyte_port or None, api_key=airbyte_api_key or None
        )

        console.print(
            "Extracting Airbyte's [b]Source[/b], [b]Destination[/b] and [b]Connection[/b]"
            f"configurations to {os.path.abspath(extract_destination)}\n"
        )

        sources_path.mkdir(exist_ok=True, parents=True)
        destinations_path.mkdir(exist_ok=True, parents=True)
        connections_path.mkdir(exist_ok=True, parents=True)

        for airbyte_source in self.airbyte_api.sources_list:
            source_id = airbyte_source["sourceId"]
            source_json = self._get_airbyte_source_from_id(source_id)
            self._save_json_source(source_json)

        for airbyte_destination in self.airbyte_api.destinations_list:
            destination_id = airbyte_destination["destinationId"]
            destination_json = self._get_airbyte_destination_from_id(destination_id)
            self._save_json_destination(destination_json)

        for airbyte_conn in self.airbyte_api.connections_list:
            self._save_json_connection(airbyte_conn)

        if len(self.extraction_results["sources"]) >= 1:
            console.print(
                f"Extraction to path {extract_destination} was successful!\n"
                f"[u]Sources[/u]: {self.extraction_results['sources']}\n"
                f"[u]Destinations[/u]: {self.extraction_results['destinations']}\n"
                f"[u]Connections[/u]: {self.extraction_results['connections']}\n"
            )
        else:
            console.print("No Airbyte Connections were extracted")
        return 0

    def dbt_packages_exist(self, dbt_project_path):
        return glob.glob(f"{str(dbt_project_path)}/dbt_packages")

    def _find_definition(self, connector, definitions, obj_type):
        """
        Find the connector's definition: by the definitionId Airbyte returns with
        the source/destination, else by matching its type (e.g. "postgres")
        against the docker repository (e.g. "airbyte/source-postgres").
        """
        definition_id = connector.get("definitionId")
        connector_type = connector.get(f"{obj_type}Type", "")
        for definition in definitions:
            ids = (
                definition.get("id"),
                definition.get(f"{obj_type}DefinitionId"),
            )
            if definition_id and definition_id in ids:
                return definition
        for definition in definitions:
            repo_suffix = definition.get("dockerRepository", "").split("/")[-1]
            if repo_suffix == f"{obj_type}-{connector_type}" or (
                definition.get("connectorType") == connector_type
            ):
                return definition
        return None

    def _prepare_connector(self, connector, obj_type):
        """Mask the connector's secrets and record its connector version."""
        definitions = getattr(self.airbyte_api, f"{obj_type}_definitions")
        definition = self._find_definition(connector, definitions, obj_type)
        definition_id = connector.get("definitionId") or (
            definition
            and (definition.get("id") or definition.get(f"{obj_type}DefinitionId"))
        )
        spec = getattr(self.airbyte_api, f"get_{obj_type}_spec")(definition_id)
        reason = self.airbyte_api.spec_errors.get((obj_type, definition_id))
        if not definition_id:
            reason = "no connector definition found"
        connector["configuration"] = self._mask_secrets(
            connector.get("configuration", {}),
            spec,
            f"{obj_type} {connector.get('name')!r}",
            reason,
        )
        connector["connectorVersion"] = (
            definition.get("dockerImageTag", "unknown") if definition else "unknown"
        )
        return connector

    def _get_airbyte_destination_from_id(self, destination_id):
        """Get the complete Destination object from its ID."""
        for destination in self.airbyte_api.destinations_list:
            if destination["destinationId"] == destination_id:
                return self._prepare_connector(destination, "destination")

        raise AirbyteExtractorException(
            "Airbyte extract error: there is no Airbyte"
            f"Destination for id [red]{destination_id}[/red]"
        )

    def _get_airbyte_source_from_id(self, source_id):
        """Get the complete Source object from its ID."""
        for source in self.airbyte_api.sources_list:
            if source["sourceId"] == source_id:
                return self._prepare_connector(source, "source")

        raise AirbyteExtractorException(
            f"Airbyte extract error: there is no Airbyte Source for id [red]{source_id}[/red]"
        )

    def _mask_secrets(self, configuration, spec, label, reason=None):
        """
        Replace secret values with SECRET_MASK. Airbyte already masks the fields
        its spec marks as secret; this makes sure nothing slips through.

        With a spec, the fields it marks with airbyte_secret are masked. Without
        one, fields are masked by name instead and a warning is printed. Either
        way, values that look like credentials (private keys, JWTs,
        "password=...") are masked.
        """
        secret_fields = (
            self._get_airbyte_secret_fields_for_definition(spec) if spec else None
        )
        warned = self.__dict__.setdefault("_warned_by_name", set())
        if secret_fields is None and label not in warned:
            warned.add(label)
            console.print(
                f"[yellow]Warning:[/yellow] couldn't read the connector spec for "
                f"{label}{f' ({reason})' if reason else ''}, so secrets are masked "
                "by field name (password, token, "
                "secret, ...). Review the extracted file for credentials before "
                "committing it."
            )
        return self._hide_configuration_secret_fields(configuration, secret_fields)

    def _hide_configuration_secret_fields(self, configuration, secret_fields=None):
        """
        Mask secrets in place. secret_fields: field names from the connector spec,
        or None to match field names against SECRET_NAME_PATTERN.
        """

        def is_secret_field(key):
            if secret_fields is not None:
                return key in secret_fields
            return _secret_by_name(key)

        def mask(value):
            # Nothing to hide in an unset value or a flag.
            if value in (None, "", [], {}) or isinstance(value, bool):
                return value
            return SECRET_MASK

        def walk(node):
            items = node.items() if isinstance(node, dict) else enumerate(node)
            for k, v in list(items):
                if isinstance(node, dict) and is_secret_field(k):
                    # A spec marks the whole value secret, whatever its type. A
                    # name match on an object is too coarse, so look inside it.
                    if isinstance(v, dict) and secret_fields is None:
                        walk(v)
                    else:
                        node[k] = mask(v)
                elif isinstance(v, list) and any(
                    isinstance(i, str) and SECRET_VALUE_PATTERN.search(i) for i in v
                ):
                    # Mask the whole list: load restores masks by field name.
                    node[k] = SECRET_MASK
                elif isinstance(v, (dict, list)):
                    walk(v)
                elif isinstance(v, str) and SECRET_VALUE_PATTERN.search(v):
                    node[k] = SECRET_MASK

        walk(configuration)
        return configuration

    def _get_airbyte_secret_fields_for_definition(self, definition):
        """
        Names of the properties a connector spec marks with airbyte_secret,
        including those under oneOf/anyOf/allOf, array items and nested objects.
        """
        secret_fields = set()

        def walk(node, name):
            if isinstance(node, list):
                for item in node:
                    walk(item, name)
                return
            if not isinstance(node, dict):
                return
            if name and node.get("airbyte_secret") in (True, "true", "True"):
                secret_fields.add(name)
            for k, v in node.items():
                if k == "properties" and isinstance(v, dict):
                    for prop, sub in v.items():
                        walk(sub, prop)
                elif k in SCHEMA_COMBINATORS:
                    walk(v, name)

        walk(definition.get("connectionSpecification", definition), None)
        return secret_fields

    def _remove_unnecessary_fields(self, json_object):
        json_copy = json_object.copy()
        for k in json_copy.keys():
            if k in NON_EXTRACT_KEYS:
                del json_object[k]
        return json_object

    def _save_json(self, path, json_object):
        json_object = self._remove_unnecessary_fields(json_object)
        try:
            with open(path, "w") as json_file:
                json.dump(json_object, json_file, indent=4)
                json_file.write("\n")
        except OSError as e:
            raise AirbyteExtractorException(f"Couldn't write {path}: {e}")

    def _save_json_connection(self, connection: dict):
        connection = copy(connection)
        connection.pop("connectionId", None)

        connection_source_name = self._get_airbyte_source_from_id(
            connection["sourceId"]
        )["name"]
        connection_destination_name = self._get_airbyte_destination_from_id(
            connection["destinationId"]
        )["name"]

        connection.pop("sourceId", None)
        connection.pop("destinationId", None)
        connection.pop("sourceCatalogId", None)
        connection["sourceName"] = connection_source_name
        connection["destinationName"] = connection_destination_name
        filename = self._normalize_filename(
            f"{connection_source_name}-{connection_destination_name}.json"
        )

        path = os.path.join(self.connections_extract_destination, filename)
        self._save_json(path, connection)
        self.extraction_results["connections"].add(filename)

    def _save_json_destination(self, destination):
        destination = copy(destination)
        destination.pop("destinationId", None)
        destination.pop("workspaceId", None)
        filename = f"{self._normalize_filename(destination['name'])}.json"
        path = os.path.join(self.destinations_extract_destination, filename)
        self._save_json(path, destination)
        self.extraction_results["destinations"].add(filename)

    def _save_json_source(self, source):
        source = copy(source)
        source.pop("sourceId", None)
        source.pop("workspaceId", None)
        filename = f"{self._normalize_filename(source['name'])}.json"
        path = os.path.join(self.sources_extract_destination, filename)
        self._save_json(path, source)
        self.extraction_results["sources"].add(filename)

    def get_config_value(self, key):
        return self.coves_config.integrated["extract"]["airbyte"][key]
