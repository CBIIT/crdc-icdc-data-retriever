from unittest.mock import patch

import pytest

from core.processor.mapper import map_matches_to_entity, collect_mappings


@pytest.fixture
def test_entity():
    return {"clinical_study_designation": "GLIOMA01"}


@pytest.fixture
def dataset_params():
    return {
        "dataset_base_url": "https://data.example.org/{collection_id}",
        "dataset_base_url_param": "collection_id",
        "repository_name": "Test Repo",
        "match_key": "collection_id",
    }


@patch("core.processor.mapper.is_fuzzy_match", return_value=True)
@patch("core.processor.mapper.extract_first_valid_match", return_value="icdc_glioma")
@patch(
    "core.processor.mapper.normalize_metadata_groups",
    return_value=[[{"collection_id": "icdc_glioma"}]],
)
def test_map_matches_to_entity(
    _mock_norm,
    _mock_extract,
    mock_match,
    test_entity,
    dataset_params,
):
    result = map_matches_to_entity(
        entity=test_entity,
        matched_source_data=[[{"collection_id": "icdc_glioma"}]],
        dataset_base_url=dataset_params["dataset_base_url"],
        dataset_base_url_param=dataset_params["dataset_base_url_param"],
        repository_name=dataset_params["repository_name"],
        match_key=dataset_params["match_key"],
        entity_id_key="clinical_study_designation",
    )

    assert isinstance(result, list)
    assert result[0]["repository"] == "Test Repo"
    assert result[0]["url"] == "https://data.example.org/icdc_glioma"
    mock_match.assert_called_once_with("GLIOMA01", "icdc_glioma")


@patch(
    "core.processor.mapper.map_matches_to_entity",
    return_value=[
        {"repository": "Test Repo", "url": "https://test.gov", "metadata": {}}
    ],
)
def test_collect_mappings(_mock_mapper, test_entity, dataset_params):
    result = collect_mappings(
        entities=[test_entity],
        matched_source_data=[],
        dataset_base_url=dataset_params["dataset_base_url"],
        dataset_base_url_param=dataset_params["dataset_base_url_param"],
        repository_name=dataset_params["repository_name"],
        match_key=dataset_params["match_key"],
        post_processors=None,
        entity_id_key="clinical_study_designation",
    )

    assert len(result) == 1
    assert result[0]["entity_id"] == "GLIOMA01"
    assert "CRDCLinks" in result[0]
