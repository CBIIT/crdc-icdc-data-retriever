from unittest.mock import patch, Mock

import pytest

from core.fetcher import (
    fetch_from_source,
    fetch_direct,
    fetch_graphql,
    do_discovery_then_fetch,
    do_graphql_discovery_then_fetch,
    extract_response_data,
    post_graphql,
)


@pytest.fixture
def rest_source():
    return {
        "name": "rest_source",
        "type": "rest",
        "api_base_url": "http://mock-api",
        "endpoint": "/data",
        "response_data_key": "test_data",
    }


@pytest.fixture
def graphql_source():
    return {
        "name": "graphql_source",
        "type": "graphql",
        "api_base_url": "http://mock-api",
        "endpoint": "/graphql",
        "query": "{ data }",
        "response_data_key": "data.items",
    }


@pytest.fixture
def discovery_source():
    return {
        "name": "discoverer",
        "type": "rest",
        "api_base_url": "http://mock-api",
        "discovery": {
            "endpoint": "/discover",
            "match_key": "id",
            "filter_prefix": "abc",
        },
        "fetch": {"endpoint_template": "/data/{id}", "key_param": "id"},
        "response_data_key": "results",
    }


@pytest.fixture
def rest_source_discovery():
    return {
        "name": "rest_discovery_source",
        "type": "rest",
        "api_base_url": "http://mock-api",
        "discovery": {
            "endpoint": "/discovery",
            "match_key": "id",
            "filter_prefix": "abc",
        },
        "fetch": {"endpoint_template": "/details/{id}", "key_param": "id"},
        "response_data_key": "data",
    }


@patch("core.fetcher.fetch_direct")
def test_fetch_from_source_rest_direct(mock_fetch_direct, rest_source):
    mock_fetch_direct.return_value = [{"name": "test_source"}]
    result = fetch_from_source(rest_source)
    assert "name" in result[0] and result[0]["name"] == "test_source"
    mock_fetch_direct.assert_called_once()


@patch("core.fetcher.do_discovery_then_fetch")
def test_fetch_from_source_rest_discovery(mock_discovery, discovery_source):
    mock_discovery.return_value = [["found1"], ["found2"]]
    result = fetch_from_source(discovery_source)
    assert result == [["found1"], ["found2"]]
    mock_discovery.assert_called_once()


@patch("core.fetcher.fetch_graphql")
def test_fetch_from_source_graphql(mock_fetch_graphql, graphql_source):
    mock_fetch_graphql.return_value = [{"name": "test_source"}]
    result = fetch_from_source(graphql_source)
    assert "name" in result[0] and result[0]["name"] == "test_source"
    mock_fetch_graphql.assert_called_once()


def test_fetch_from_source_unknown_type():
    unknown_source = {"name": "unknown", "type": "ftp"}
    result = fetch_from_source(unknown_source)
    assert result is None


@patch("core.fetcher.requests.get")
def test_fetch_direct_success(mock_get, rest_source):
    mock_get.return_value.ok = True
    mock_get.return_value.json.return_value = {"test_data": [{"id": "A"}]}
    data = fetch_direct(rest_source)
    assert data == [{"id": "A"}]


@patch("core.fetcher.requests.get")
def test_fetch_direct_with_filtering(mock_get):
    test_source = {
        "name": "filtered",
        "type": "rest",
        "api_base_url": "http://mock-api",
        "endpoint": "/data",
        "match_key": "id",
        "filter_prefix": "match",
        "response_data_key": "test_data",
    }
    mock_get.return_value.ok = True
    mock_get.return_value.json.return_value = {
        "test_data": [{"id": "match_1"}, {"id": "---"}]
    }
    data = fetch_direct(test_source)
    assert data == [{"id": "match_1"}]


@patch("core.fetcher.requests.post")
def test_fetch_graphql_success(mock_post, graphql_source):
    mock_post.return_value.ok = True
    mock_post.return_value.json.return_value = {"data": {"items": [1, 2, 3]}}
    result = fetch_graphql(graphql_source)
    assert result == [1, 2, 3]


@patch("core.fetcher.requests.get")
def test_do_discovery_then_fetch_success(mock_get, rest_source_discovery):
    discovery_response = Mock()
    discovery_response.ok = True
    discovery_response.json.return_value = {
        "data": [{"id": "abc123"}, {"id": "xyz456"}]
    }

    fetch_response = Mock()
    fetch_response.ok = True
    fetch_response.json.side_effect = [{"data": {"val": 1}}, {"data": {"val": 2}}]

    mock_get.side_effect = [discovery_response, fetch_response]
    result = do_discovery_then_fetch(rest_source_discovery)
    assert result == [{"val": 1}]


def test_extract_response_data_nested_key():
    test_source = {"response_data_key": "data.items"}
    response_json = {"data": {"items": [1, 2, 3]}}
    result = extract_response_data(test_source, response_json)
    assert result == [1, 2, 3]


def test_extract_response_data_no_key():
    test_source = {}
    response_json = {"hello": "world"}
    result = extract_response_data(test_source, response_json)
    assert result == {"hello": "world"}


@pytest.fixture
def graphql_discovery_source():
    return {
        "name": "gql_discovery",
        "type": "graphql",
        "api_base_url": "http://mock-api",
        "endpoint": "/graphql",
        "variables": {"diagnosis": ["dx1"]},
        "discovery": {
            "query": "discovery query",
            "response_data_key": "data.studies",
            "match_key": "accession",
        },
        "fetch": {
            "query": "fetch query",
            "response_data_key": "data.counts",
            "key_param": "accession",
        },
    }


@patch("core.fetcher.do_graphql_discovery_then_fetch")
def test_fetch_from_source_graphql_discovery(
    mock_gql_discovery, graphql_discovery_source
):
    mock_gql_discovery.return_value = {"discovery": {}, "fetch": {}}
    result = fetch_from_source(graphql_discovery_source)
    mock_gql_discovery.assert_called_once()
    assert result["repository"] == "gql_discovery"


@patch("core.fetcher.requests.post")
def test_post_graphql_sends_query_and_variables(mock_post):
    mock_post.return_value.ok = True
    mock_post.return_value.json.return_value = {"data": {"x": 1}}
    result = post_graphql("http://mock-api/graphql", "{ x }", {"a": 1})
    assert result == {"data": {"x": 1}}
    assert mock_post.call_args.kwargs["json"] == {
        "query": "{ x }",
        "variables": {"a": 1},
    }


@patch("core.fetcher.requests.post")
def test_post_graphql_defaults_variables_to_empty_dict(mock_post):
    mock_post.return_value.ok = True
    mock_post.return_value.json.return_value = {"data": {}}
    post_graphql("http://mock-api/graphql", "{ x }")
    assert mock_post.call_args.kwargs["json"]["variables"] == {}


@patch("core.fetcher.requests.post")
def test_post_graphql_http_error(mock_post):
    mock_post.return_value.ok = False
    mock_post.return_value.status_code = 500
    mock_post.return_value.reason = "Server Error"
    with pytest.raises(RuntimeError, match="GraphQL request failed"):
        post_graphql("http://mock-api/graphql", "{ x }")


@patch("core.fetcher.requests.post")
def test_post_graphql_response_errors(mock_post):
    mock_post.return_value.ok = True
    mock_post.return_value.json.return_value = {
        "errors": [{"message": "Request execution cancelled"}],
        "data": None,
    }
    with pytest.raises(RuntimeError, match="GraphQL errors"):
        post_graphql("http://mock-api/graphql", "{ x }")


@patch("core.fetcher.post_graphql")
def test_do_graphql_discovery_then_fetch(mock_post_graphql, graphql_discovery_source):
    discovery_response = {
        "data": {
            "totals": {"count": 3},
            "studies": [
                {"accession": "phs1"},
                {"accession": "phs1"},
                {"accession": None},
                {"accession": "phs2"},
            ],
        }
    }

    def fake_post_graphql(url, query, variables):
        if query == "discovery query":
            return discovery_response
        return {
            "data": {
                "counts": {
                    "accession": variables["accession"],
                    "diagnosis": variables["diagnosis"],
                }
            }
        }

    mock_post_graphql.side_effect = fake_post_graphql

    result = do_graphql_discovery_then_fetch(graphql_discovery_source)

    assert result["discovery"] == discovery_response["data"]
    # duplicate and empty discovery values are skipped; each value is sent as a list
    assert result["fetch"] == {
        "phs1": {"accession": ["phs1"], "diagnosis": ["dx1"]},
        "phs2": {"accession": ["phs2"], "diagnosis": ["dx1"]},
    }
    discovery_call = mock_post_graphql.call_args_list[0]
    assert discovery_call.args == (
        "http://mock-api/graphql",
        "discovery query",
        {"diagnosis": ["dx1"]},
    )
    assert mock_post_graphql.call_count == 3


@patch("core.fetcher.requests.get")
def test_do_discovery_then_fetch_without_filter_prefix(mock_get, rest_source_discovery):
    del rest_source_discovery["discovery"]["filter_prefix"]

    discovery_response = Mock(ok=True)
    discovery_response.json.return_value = {
        "data": [{"id": "abc123"}, {"id": "xyz456"}]
    }
    fetch_response = Mock(ok=True)
    fetch_response.json.side_effect = [{"data": {"val": 1}}, {"data": {"val": 2}}]

    mock_get.side_effect = [discovery_response, fetch_response, fetch_response]
    result = do_discovery_then_fetch(rest_source_discovery)
    assert result == [{"val": 1}, {"val": 2}]


@pytest.mark.parametrize("empty", [[], {}])
@patch("core.fetcher.fetch_direct")
def test_fetch_from_source_returns_none_for_empty_data(
    mock_fetch_direct, rest_source, empty
):
    mock_fetch_direct.return_value = empty
    assert fetch_from_source(rest_source) is None
