import copy
from unittest.mock import patch

import pytest

SOURCE_CONFIG = [
    {"name": "source_A"},
    {
        "name": "source_B",
        "dataset_base_url": "https://mock-data-url/{id}",
        "dataset_base_url_param": "id",
    },
]

ENTITIES = [{"id": 1}, {"id": 2}]

FETCHED_DATA = {
    "source_A": ENTITIES,
    "source_B": [{"entity_id": 1}, {"entity_id": 2}],
}


@pytest.fixture
def config():
    return {"entity_source": "source_A", "sources": SOURCE_CONFIG}


@patch("core.dispatcher.fetch_from_source")
def test_fetch_all(mock_fetch):
    mock_fetch.side_effect = lambda s: f"data_for_{s['name']}"
    from core.dispatcher import fetch_all

    test_sources = [{"name": "test_source_1"}, {"name": "test_source_2"}]
    results = fetch_all(test_sources)
    assert results == {
        "test_source_1": "data_for_test_source_1",
        "test_source_2": "data_for_test_source_2",
    }


@patch("core.dispatcher.fetch_from_source")
def test_fetch_all_parallel(mock_fetch):
    mock_fetch.side_effect = lambda s: f"parallel_data_for_{s['name']}"
    from core.dispatcher import fetch_all_parallel

    test_sources = [{"name": "test_source_1"}, {"name": "test_source_2"}]
    results = fetch_all_parallel(test_sources, max_workers=2)
    assert results == {
        "test_source_1": "parallel_data_for_test_source_1",
        "test_source_2": "parallel_data_for_test_source_2",
    }


@patch("core.dispatcher.collect_mappings")
def test_match_all(mock_collect):
    mock_collect.return_value = [
        {
            "entity_id": "test_entity",
            "CRDCLinks": [{"repository": "test_repo", "metadata": {}}],
        }
    ]
    from core.dispatcher import match_all

    result = match_all(ENTITIES, SOURCE_CONFIG, FETCHED_DATA, "source_A", "id")
    assert isinstance(result, list)
    assert result[0]["entity_id"] == "test_entity"


@patch("core.dispatcher.fetch_all")
@patch("core.dispatcher.match_all")
def test_run_dispatcher_sequential(mock_match_all, mock_fetch_all, config):
    mock_fetch_all.return_value = FETCHED_DATA
    mock_match_all.return_value = ["test_mapping_1", "test_mapping_2"]
    from core.dispatcher import run_dispatcher

    result = run_dispatcher(config, parallel=False)
    assert result == ["test_mapping_1", "test_mapping_2"]


@patch("core.dispatcher.fetch_all_parallel")
@patch("core.dispatcher.match_all")
def test_run_dispatcher_parallel(mock_match_all, mock_fetch_parallel, config):
    mock_fetch_parallel.return_value = FETCHED_DATA
    mock_match_all.return_value = ["test_mapping_1", "test_mapping_2"]
    from core.dispatcher import run_dispatcher

    result = run_dispatcher(config, parallel=True)
    assert result == ["test_mapping_1", "test_mapping_2"]


@patch("core.dispatcher.fetch_all")
def test_run_dispatcher_missing_entities(mock_fetch_all, config):
    mock_data = copy.deepcopy(FETCHED_DATA)
    mock_data["source_A"] = None
    mock_fetch_all.return_value = mock_data
    from core.dispatcher import run_dispatcher

    result = run_dispatcher(config, parallel=False)
    assert result == []


MATCH_RULE_ENTITIES = [
    {"csd": "OSA01", "disease_terms": ["Osteosarcoma"]},
    {"csd": "GLIOMA01", "disease_terms": ["Glioma"]},
    {"csd": "MIXED01", "disease_terms": ["Melanoma", "Osteosarcoma"]},
    {"csd": "NODX01", "disease_terms": []},
]


@pytest.fixture
def match_rule_sources():
    return [
        {"name": "entities"},
        {
            "name": "c3dc",
            "match": {"entity_field": "disease_terms", "values": ["Osteosarcoma"]},
        },
    ]


@patch("core.dispatcher.collect_mappings")
def test_match_all_match_rule(mock_collect, match_rule_sources):
    from core.dispatcher import match_all

    summary = {"totals": {"matching_study_count": 1}}
    fetched = {"entities": MATCH_RULE_ENTITIES, "c3dc": summary}

    result = match_all(
        MATCH_RULE_ENTITIES, match_rule_sources, fetched, "entities", "csd"
    )

    mock_collect.assert_not_called()
    assert [m["entity_id"] for m in result] == ["OSA01", "MIXED01"]
    assert result[0]["CRDCLinks"] == [{"repository": "c3dc", "metadata": summary}]


def test_match_all_match_rule_adds_url_when_configured(match_rule_sources):
    from core.dispatcher import match_all

    match_rule_sources[1]["dataset_base_url"] = "https://c3dc.example"
    fetched = {"entities": MATCH_RULE_ENTITIES, "c3dc": {}}

    result = match_all(
        MATCH_RULE_ENTITIES, match_rule_sources, fetched, "entities", "csd"
    )

    assert result[0]["CRDCLinks"][0]["url"] == "https://c3dc.example"


def test_match_all_match_rule_string_field(match_rule_sources):
    from core.dispatcher import match_all

    entities = [{"csd": "OSA01", "disease_terms": "Osteosarcoma"}]
    fetched = {"entities": entities, "c3dc": {}}

    result = match_all(entities, match_rule_sources, fetched, "entities", "csd")

    assert [m["entity_id"] for m in result] == ["OSA01"]


def test_match_all_applies_post_match(match_rule_sources):
    from core.dispatcher import match_all

    match_rule_sources[1]["post_processors"] = {
        "post_match": ["format_mappings_for_icdc"]
    }
    fetched = {"entities": MATCH_RULE_ENTITIES, "c3dc": {}}

    result = match_all(
        MATCH_RULE_ENTITIES, match_rule_sources, fetched, "entities", "csd"
    )

    assert [m["clinical_study_designation"] for m in result] == ["OSA01", "MIXED01"]
    assert all("timestamp" in m for m in result)


@pytest.fixture
def post_fetch_config():
    return {
        "entity_source": "source_A",
        "entity_id_key": "id",
        "sources": [
            {
                "name": "source_A",
                "post_processors": {"post_fetch": ["format_for_ccdi"]},
            },
            {"name": "source_B"},
        ],
    }


@patch("core.dispatcher.match_all", return_value=["mapping"])
@patch(
    "core.dispatcher.apply_post_processors",
    side_effect=lambda fns, data, **kwargs: {"processed": data},
)
@patch("core.dispatcher.fetch_all")
def test_run_dispatcher_applies_post_fetch(
    mock_fetch_all, mock_apply, mock_match_all, post_fetch_config
):
    from core.dispatcher import run_dispatcher

    mock_fetch_all.return_value = {"source_A": [{"id": 1}], "source_B": [{"x": 1}]}

    result = run_dispatcher(post_fetch_config)

    assert result == ["mapping"]
    mock_apply.assert_called_once()
    assert (
        mock_apply.call_args.kwargs["source_config"] is post_fetch_config["sources"][0]
    )
    entities, _, fetched_data, _, entity_id_key = mock_match_all.call_args.args
    assert entities == {"processed": [{"id": 1}]}
    assert fetched_data["source_B"] == [{"x": 1}]
    assert entity_id_key == "id"


@patch("core.dispatcher.apply_post_processors")
@patch("core.dispatcher.fetch_all")
def test_run_dispatcher_skips_post_fetch_when_fetch_failed(
    mock_fetch_all, mock_apply, post_fetch_config
):
    from core.dispatcher import run_dispatcher

    mock_fetch_all.return_value = {"source_A": None, "source_B": [{"x": 1}]}

    assert run_dispatcher(post_fetch_config) == []
    mock_apply.assert_not_called()


@patch("core.dispatcher.match_all", return_value=[])
@patch("core.dispatcher.fetch_all")
def test_run_dispatcher_nulls_empty_source_data(mock_fetch_all, mock_match_all):
    from core.dispatcher import run_dispatcher

    config = {
        "entity_source": "source_A",
        "entity_id_key": "id",
        "sources": [{"name": "source_A"}, {"name": "source_B"}, {"name": "source_C"}],
    }
    mock_fetch_all.return_value = {
        "source_A": [{"id": 1}],
        "source_B": [],
        "source_C": {},
    }

    run_dispatcher(config)

    fetched_data = mock_match_all.call_args.args[2]
    assert fetched_data["source_B"] is None
    assert fetched_data["source_C"] is None
