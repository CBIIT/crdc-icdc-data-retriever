import copy
import os
from unittest.mock import patch, mock_open

import pytest

from config_loader import ConfigHandler


@pytest.fixture
def valid_config():
    return {
        "project": "TEST_PROJECT",
        "entity_source": "source_A",
        "entity_id_key": "id",
        "sources": [
            {
                "name": "source1",
                "type": "graphql",
                "api_base_url": "https://mock-api.gov",
                "endpoint": "/graphql",
                "query": "{ testQuery }",
            }
        ],
        "output": {
            "destination": "opensearch",
            "config": {"host": "https://mock-host:9200", "index": "test-index"},
        },
    }


@pytest.fixture
def yaml_with_env_var():
    return """
    project: ${PROJECT_NAME:-TestProject}
    entity_source: source_A
    entity_id_key: mock_id_key
    output:
      destination: opensearch
      config:
        host: http://mock-host.com
        index: test-index
    sources:
      - name: source1
        type: graphql
        api_base_url: http://mock-api.com
        endpoint: /graphql
        query: "{ testQuery }"
    """


def test_init_valid_config(valid_config):
    handler = ConfigHandler(valid_config)
    assert handler.config["project"] == "TEST_PROJECT"


def test_init_raises_type_error_on_non_dict():
    with pytest.raises(TypeError):
        ConfigHandler("invalid input")


def test_validate_missing_project_key(valid_config):
    invalid_config = copy.deepcopy(valid_config)
    del invalid_config["project"]
    with pytest.raises(ValueError, match="Missing 'project' key in config"):
        ConfigHandler(invalid_config).validate()


def test_validate_missing_output_config_key(valid_config):
    invalid_config = copy.deepcopy(valid_config)
    del invalid_config["output"]["config"]["host"]
    with pytest.raises(
        ValueError,
        match="Missing required 'output' config key: must specify 'host' or 'hosts'",
    ):
        ConfigHandler(invalid_config).validate()


def test_validate_invalid_output_destination(valid_config):
    invalid_config = copy.deepcopy(valid_config)
    invalid_config["output"]["destination"] = "neo4j"
    with pytest.raises(
        ValueError,
        match="Currently, only 'opensearch' is supported as an output destination",
    ):
        ConfigHandler(invalid_config).validate()


def test_validate_missing_source_fields(valid_config):
    invalid_config = copy.deepcopy(valid_config)
    invalid_config["sources"][0] = {"name": "invalid_source"}
    with pytest.raises(
        ValueError,
        match="Missing required source key: ",
    ):
        ConfigHandler(invalid_config).validate()


@patch.dict(os.environ, {}, clear=True)
def test_env_var_fallback(yaml_with_env_var):
    config_yaml = mock_open(read_data=yaml_with_env_var)
    with patch("builtins.open", config_yaml):
        handler = ConfigHandler.load_config_with_env_vars("dummy-config.yaml")
    assert handler.config["project"] == "TestProject"


@patch.dict(os.environ, {"PROJECT_NAME": "FromEnvVar"})
def test_env_var_override(yaml_with_env_var):
    config_yaml = mock_open(read_data=yaml_with_env_var)
    with patch("builtins.open", config_yaml):
        handler = ConfigHandler.load_config_with_env_vars("dummy-config.yaml")
    assert handler.config["project"] == "FromEnvVar"


def _with_source(config, source):
    config = copy.deepcopy(config)
    config["sources"] = [source]
    return config


@pytest.fixture
def graphql_discovery_source():
    return {
        "name": "gql_discovery",
        "type": "graphql",
        "api_base_url": "https://mock-api.gov",
        "endpoint": "/graphql",
        "discovery": {
            "query": "{ studies }",
            "response_data_key": "data.studies",
            "match_key": "id",
        },
        "fetch": {"query": "{ counts }", "key_param": "id"},
    }


def test_validate_missing_entity_id_key(valid_config):
    invalid_config = copy.deepcopy(valid_config)
    del invalid_config["entity_id_key"]
    with pytest.raises(ValueError, match="Missing 'entity_id_key'"):
        ConfigHandler(invalid_config).validate()


def test_validate_graphql_discovery_source(valid_config, graphql_discovery_source):
    ConfigHandler(_with_source(valid_config, graphql_discovery_source)).validate()


@pytest.mark.parametrize("missing_key", ["query", "response_data_key", "match_key"])
def test_validate_graphql_discovery_missing_key(
    valid_config, graphql_discovery_source, missing_key
):
    del graphql_discovery_source["discovery"][missing_key]
    with pytest.raises(ValueError, match="'discovery' is missing required key"):
        ConfigHandler(_with_source(valid_config, graphql_discovery_source)).validate()


@pytest.mark.parametrize("missing_key", ["query", "key_param"])
def test_validate_graphql_fetch_missing_key(
    valid_config, graphql_discovery_source, missing_key
):
    del graphql_discovery_source["fetch"][missing_key]
    with pytest.raises(ValueError, match="'fetch' is missing required key"):
        ConfigHandler(_with_source(valid_config, graphql_discovery_source)).validate()


def test_validate_graphql_discovery_requires_fetch(
    valid_config, graphql_discovery_source
):
    del graphql_discovery_source["fetch"]
    with pytest.raises(ValueError, match="must define a 'fetch' section"):
        ConfigHandler(_with_source(valid_config, graphql_discovery_source)).validate()


def test_validate_graphql_requires_endpoint(valid_config, graphql_discovery_source):
    del graphql_discovery_source["endpoint"]
    with pytest.raises(ValueError, match="'graphql' sources must define an 'endpoint'"):
        ConfigHandler(_with_source(valid_config, graphql_discovery_source)).validate()


def test_validate_graphql_requires_query_without_discovery(valid_config):
    invalid_config = copy.deepcopy(valid_config)
    del invalid_config["sources"][0]["query"]
    with pytest.raises(ValueError, match="'graphql' sources must define a 'query'"):
        ConfigHandler(invalid_config).validate()


def test_validate_rest_discovery_filter_prefix_optional(valid_config):
    source = {
        "name": "rest_discovery",
        "type": "rest",
        "api_base_url": "https://mock-api.gov",
        "discovery": {"endpoint": "/discover", "match_key": "id"},
        "fetch": {"endpoint_template": "/data/{id}", "key_param": "id"},
    }
    ConfigHandler(_with_source(valid_config, source)).validate()


def test_validate_source_post_processors_all_stages(valid_config):
    config = copy.deepcopy(valid_config)
    config["sources"][0]["post_processors"] = {
        "post_fetch": ["add_disease_terms_to_icdc_studies"],
        "per_match": ["clean_idc_metadata"],
        "post_match": ["format_image_collection_for_icdc"],
    }
    ConfigHandler(config).validate()


@pytest.mark.parametrize(
    "post_processors, error",
    [
        (["clean_idc_metadata"], "'post_processors' must be a dictionary"),
        ({"pre_match": ["clean_idc_metadata"]}, "Unknown post-processor keys"),
        ({"per_match": "clean_idc_metadata"}, "must be a list of processor names"),
        (
            {"per_match": ["nonexistent"]},
            "Invalid post-processor names in stage 'per_match'",
        ),
    ],
)
def test_validate_source_post_processors_invalid(valid_config, post_processors, error):
    config = copy.deepcopy(valid_config)
    config["sources"][0]["post_processors"] = post_processors
    with pytest.raises(ValueError, match=error):
        ConfigHandler(config).validate()


def test_validate_match_rule(valid_config):
    config = copy.deepcopy(valid_config)
    config["sources"][0]["match"] = {
        "entity_field": "disease_terms",
        "values": ["Osteosarcoma"],
    }
    ConfigHandler(config).validate()


@pytest.mark.parametrize(
    "match, error",
    [
        (["disease_terms"], "'match' must be a dictionary"),
        (
            {"values": ["Osteosarcoma"]},
            "'match.entity_field' must be a non-empty string",
        ),
        (
            {"entity_field": " ", "values": ["Osteosarcoma"]},
            "'match.entity_field' must be a non-empty string",
        ),
        ({"entity_field": "disease_terms"}, "'match.values' must be a non-empty list"),
        (
            {"entity_field": "disease_terms", "values": []},
            "'match.values' must be a non-empty list",
        ),
        (
            {"entity_field": "disease_terms", "values": "Osteosarcoma"},
            "'match.values' must be a non-empty list",
        ),
    ],
)
def test_validate_match_rule_invalid(valid_config, match, error):
    config = copy.deepcopy(valid_config)
    config["sources"][0]["match"] = match
    with pytest.raises(ValueError, match=error):
        ConfigHandler(config).validate()


def test_validate_deprecated_post_processor_key(valid_config):
    config = copy.deepcopy(valid_config)
    config["sources"][0]["post_processor"] = "clean_idc_metadata"
    with pytest.raises(ValueError, match="'post_processor' key is deprecated"):
        ConfigHandler(config).validate()


def test_validate_rest_raw_rejects_post_processors(valid_config):
    source = {
        "name": "raw",
        "type": "rest_raw",
        "api_base_url": "https://mock-api.gov",
        "endpoint": "/collections",
        "post_processors": {"post_fetch": ["format_for_ccdi"]},
    }
    with pytest.raises(ValueError, match="cannot define 'post_processors'"):
        ConfigHandler(_with_source(valid_config, source)).validate()


def test_validate_output_post_processors(valid_config):
    config = copy.deepcopy(valid_config)
    config["output"]["config"]["post_processors"] = ["format_for_ccdi"]
    ConfigHandler(config).validate()


@pytest.mark.parametrize(
    "value, error",
    [
        ("format_for_ccdi", "Invalid 'post_processors' value in 'output.config'"),
        (["nonexistent"], "Invalid post-processor names in 'output.config'"),
    ],
)
def test_validate_output_post_processors_invalid(valid_config, value, error):
    config = copy.deepcopy(valid_config)
    config["output"]["config"]["post_processors"] = value
    with pytest.raises(ValueError, match=error):
        ConfigHandler(config).validate()


def test_validate_deprecated_output_post_processor_key(valid_config):
    config = copy.deepcopy(valid_config)
    config["output"]["config"]["post_processor"] = "format_for_ccdi"
    with pytest.raises(
        ValueError, match="'output.config.post_processor' is deprecated"
    ):
        ConfigHandler(config).validate()
