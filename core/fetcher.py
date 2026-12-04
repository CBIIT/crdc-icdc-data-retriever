import logging
import requests
from typing import Optional, Union

logger = logging.getLogger(__name__)


REQUEST_TIMEOUT = (5, 30)  # (connect_timeout, read_timeout)


def fetch_from_source(source: dict) -> Optional[Union[list, dict]]:
    """Routes external data source fetching to appropriate fetching function
    based on source config.

    Args:
        source (dict): Config for external data source.

    Returns:
        Optional[Union[list, dict]]: Data fetched from the source, or None if the fetch failed.
    """
    source_name = source.get("name", "")
    source_type = source.get("type", "").lower()

    logger.info(f"Starting fetch from source: {source_name} (type: {source_type})")

    try:
        if source_type == "rest":
            if "discovery" in source:
                logger.debug(f"Using two-part fetch for source: {source_name}")
                data = do_discovery_then_fetch(source)
            else:
                logger.debug(f"Using direct fetch for source: {source_name}")
                data = fetch_direct(source)
        elif source_type == "graphql":
            if "discovery" in source:
                logger.debug(f"Using two-part GraphQL fetch for source: {source_name}")
                data = do_graphql_discovery_then_fetch(source)
            else:
                logger.debug(f"Using direct GraphQL fetch for source: {source_name}")
                data = fetch_graphql(source)
        elif source_type == "rest_raw":
            logger.debug(f"Using raw fetch for source: {source_name}")
            data = fetch_raw(source)
        else:
            logger.warning(
                f"Unknown source type '{source_type}' for source: {source_name}"
            )
            return None

        if data is None or data == []:
            logger.warning(f"No data returned from source: {source_name}")
        else:
            if isinstance(data, list):
                summary = f"items: {len(data)}"
            elif isinstance(data, dict):
                summary = f"keys: {sorted(data)}"
            else:
                summary = f"type: {type(data).__name__}"
            logger.info(
                f"Successfully fetched data from source: {source_name} ({summary})"
            )

        # associate source name with fetched data
        if isinstance(data, list):
            for record in data:
                if isinstance(record, dict) and "repository" not in record:
                    record["repository"] = source_name
        elif isinstance(data, dict) and "repository" not in data:
            data["repository"] = source_name

        return data
    except Exception as e:
        logger.error(
            f"Failed to fetch data from source: {source_name}. Error: {e}",
            exc_info=True,
        )
        return None


def fetch_direct(source: dict) -> list:
    """Performs direct fetch (i.e. GET request) using the endpoint specified
    in the source config.

    Args:
        source (dict): Config for external data source.

    Returns:
        list: Data fetched from the source.

    Raises:
        RuntimeError: If the request fails or response is invalid.
    """
    source_name = source.get("name", "<unknown>")

    logger.debug(f"Starting direct fetch for source: {source_name}")

    try:
        source_url = f"{source['api_base_url']}{source['endpoint']}"
        logger.debug(f"Request URL: {source_url}")
        response = requests.get(source_url, timeout=REQUEST_TIMEOUT)
        if not response.ok:
            logger.error(
                f"Direct fetch failed for source '{source_name}': {response.status_code} {response.reason}"
            )
            raise RuntimeError(
                f"Fetch failed: {response.status_code} {response.reason}"
            )
        data = extract_response_data(source, response.json())
        if (
            isinstance(data, list)
            and "filter_prefix" in source
            and "match_key" in source
        ):
            filter_prefix = source["filter_prefix"]
            match_key = source["match_key"]
            logger.debug(
                f"Filtering fetched data for prefix '{filter_prefix}' on key '{match_key}'"
            )
            data = [
                item
                for item in data
                if item.get(match_key, "").startswith(filter_prefix)
            ]
        record_count = len(data) if isinstance(data, list) else 1
        logger.debug(f"Fetched {record_count} records from source: {source_name}")
        return data
    except requests.exceptions.Timeout as e:
        logger.warning(
            f"Request timed out for source {source['name']} (url={source_url})"
        )
        return []
    except requests.exceptions.RequestException as e:
        logger.error(f"RequestException for source {source_name}: {e}")
        raise RuntimeError(f"Request failed for source {source_name}: {e}") from e
    except ValueError as e:
        logger.error(f"Invalid JSON response for source {source_name}: {e}")
        raise RuntimeError(
            f"Invalid JSON response for source {source_name}: {e}"
        ) from e


def fetch_raw(source: dict) -> list:
    """Fetches data from the given REST endpoint without filtering or entity matching.
    Intended for external sources that should be ingested as-is.

    On request timeout, returns whatever data has been fetched so far (e.g., partial
    results in a paginated scenario).

    Args:
        source (dict): Config for external data source.

    Returns:
        list: Data fetched from the source (may be partial if timeout occurs).

    Raises:
        RuntimeError: If the request fails (non-timeout) or response is invalid.
    """
    source_name = source.get("name", "")
    logger.debug(f"Starting raw fetch for source: {source_name}")

    all_data = []
    page = 1
    max_pages = None
    source_url = None

    try:
        source_url = f"{source['api_base_url']}{source['endpoint']}"
        while True:
            logger.debug(f"Request URL: {source_url}")
            response = requests.get(source_url, timeout=REQUEST_TIMEOUT)
            if not response.ok:
                logger.error(
                    f"Raw fetch failed for source '{source_name}': {response.status_code} {response.reason}"
                )
                raise RuntimeError(
                    f"Raw fetch failed: {response.status_code} {response.reason}"
                )
            data = extract_response_data(source, response.json())

            # add current page data
            if isinstance(data, list):
                all_data.extend(data)
            else:
                all_data.append(data)

            # check pagination info
            link_header = response.headers.get("Link", "")
            total_pages_header = response.headers.get("X-Wp-TotalPages", "")

            if total_pages_header and max_pages is None:
                try:
                    max_pages = int(total_pages_header)
                except ValueError:
                    logger.warning(
                        f"Invalid X-Wp-TotalPages header value '{total_pages_header}' for source {source_name}; falling back to Link header parsing for pagination."
                    )

            if max_pages and page >= max_pages:
                break

            next_url = get_next_link(link_header)
            if not next_url:
                break

            if page >= 1000:
                logger.warning(
                    f"Aborting raw fetch for source {source_name} after 1000 pages (possible infinite loop)."
                )
                break

            page += 1
            source_url = next_url

        logger.debug(f"Fetched {len(all_data)} records from source: {source_name}")
        return all_data
    except requests.exceptions.Timeout as e:
        logger.warning(
            f"Request timed out for source {source_name} (url={source_url}); "
            f"returning {len(all_data)} records fetched so far."
        )
        return all_data
    except requests.exceptions.RequestException as e:
        logger.error(f"RequestException for source {source_name}: {e}")
        raise RuntimeError(f"Request failed for source {source_name}: {e}") from e
    except ValueError as e:
        logger.error(f"Invalid JSON response for source {source_name}: {e}")
        raise RuntimeError(
            f"Invalid JSON response for source {source_name}: {e}"
        ) from e


def do_discovery_then_fetch(source: dict) -> list:
    """Performs a two-step fetch process, where data from a 'discovery'
    endpoint is used to generate one or more follow-up fetch requests.

    Args:
        source (dict): Config for external data source.

    Returns:
        list: Data fetched from the source.
    """
    discovery = source["discovery"]
    match_key = discovery["match_key"]
    filter_prefix = discovery.get("filter_prefix") or ""
    api_base_url = source["api_base_url"]
    discovery_url = f"{api_base_url}{discovery['endpoint']}"

    try:
        logger.debug(f"Starting fetch from discovery URL: {discovery_url}")
        discovery_res = requests.get(discovery_url, timeout=REQUEST_TIMEOUT)
        if not discovery_res.ok:
            logger.error(
                f"Discovery fetch failed for source '{source['name']}': {discovery_res.status_code} {discovery_res.reason}"
            )
            raise RuntimeError(
                f"Fetch failed: {discovery_res.status_code} {discovery_res.reason}"
            )
        discovery_data = extract_response_data(source, discovery_res.json())

        if filter_prefix:
            logger.debug(
                f"Filtering fetched data for prefix '{filter_prefix}' on key '{match_key}'"
            )

        filtered_discovery_data = [
            item[match_key]
            for item in discovery_data
            if item[match_key].startswith(filter_prefix)
        ]
        logger.debug("Starting fetch phase...")
        fetch_data = []
        for match in filtered_discovery_data:
            try:
                param = source["fetch"]["key_param"]
                endpoint = source["fetch"]["endpoint_template"].format(**{param: match})
                fetch_url = f"{api_base_url}{endpoint}"
            except KeyError as e:
                logger.error(f"Missing key in 'endpoint_template': {e}")
                raise ValueError(f"Missing key in 'endpoint_template': {e}")
            try:
                res = requests.get(fetch_url, timeout=REQUEST_TIMEOUT)
                if not res.ok:
                    logger.error(
                        f"Fetch phase failed for {fetch_url}: {res.status_code} {res.reason}"
                    )
                    raise RuntimeError(f"Fetch failed: {res.status_code} {res.reason}")
                data = extract_response_data(source, res.json())
                logger.debug(
                    f"Successfully fetched data for match '{match}' from URL: {fetch_url}"
                )
                fetch_data.append(data)
            except requests.exceptions.Timeout as e:
                logger.warning(
                    f"Request timed out for source {source['name']} (url={fetch_url})"
                )
                continue
        logger.debug(
            f"Fetched data for {len(fetch_data)} of {len(filtered_discovery_data)} discovered values from source: {source['name']}"
        )
        return fetch_data
    except requests.exceptions.Timeout as e:
        logger.warning(
            f"Request timed out for source {source['name']} (url={discovery_url})"
        )
        return []
    except requests.exceptions.RequestException as e:
        logger.error(f"RequestException for source {source['name']}: {e}")
        raise RuntimeError(f"Request failed for source {source['name']}: {e}") from e
    except ValueError as e:
        logger.error(f"Invalid JSON response for source {source['name']}: {e}")
        raise RuntimeError(
            f"Invalid JSON response for source {source['name']}: {e}"
        ) from e


def fetch_graphql(source: dict) -> Union[list, dict]:
    """Performs data fetch from a GraphQL endpoint via a POST request.

    Args:
        source (dict): Config for external data source.

    Returns:
        Union[list, dict]: Data fetched from the GraphQL source.

    Raises:
        RuntimeError: If the GraphQL query fails or returns an error.
    """
    source_name = source["name"]
    source_url = f"{source['api_base_url']}{source['endpoint']}"
    logger.debug(f"Starting GraphQL fetch for source: {source_name} (url={source_url})")

    try:
        data = post_graphql(source_url, source["query"], source.get("variables"))
        return extract_response_data(source, data)
    except requests.exceptions.Timeout:
        logger.warning(f"Request timed out for source {source_name} (url={source_url})")
        return []
    except requests.exceptions.RequestException as e:
        raise RuntimeError(f"Request failed for source {source_name}: {e}") from e
    except ValueError as e:
        raise RuntimeError(
            f"Invalid JSON response for source {source_name}: {e}"
        ) from e


def extract_response_data(source: dict, response_json: dict) -> Union[list, dict]:
    """Extracts relevant data from the full JSON response using the 'response_data_key'
    provided in source config.

    Args:
        source (dict): Config block with an optional 'response_data_key' (a source,
            'discovery', or 'fetch' config).
        response_json (dict): JSON object returned from data fetch.

    Returns:
        Union[list, dict]: Portion of response containing relevant data.
    """
    key = source.get("response_data_key")
    if not key:
        return response_json
    for part in key.split("."):
        if not isinstance(response_json, dict):
            return {}
        response_json = response_json.get(part, {})
    return response_json


def get_next_link(link_header: str) -> Optional[str]:
    """Parses the 'Link' HTTP header to extract the URL for the 'next' page.

    Args:
        link_header (str): The 'Link' HTTP header string.
    Returns:
        Optional[str]: The URL for the next page, or None if not found.
    """
    if not link_header:
        return None

    entries = [e.strip() for e in link_header.split(",")]
    for entry in entries:
        # expect format: <url>; rel="next"
        if ";" not in entry:
            continue
        url_part, *params = [p.strip() for p in entry.split(";")]
        if not (url_part.startswith("<") and url_part.endswith(">")):
            continue

        url = url_part[1:-1]
        for p in params:
            if p.startswith("rel="):
                rel_value = p[4:].strip('"')
                if rel_value == "next":
                    return url

    return None


def post_graphql(url: str, query: str, variables: dict = None) -> dict:
    """Sends a POST request to a GraphQL endpoint with the given query and variables.

    Args:
        url (str): The GraphQL endpoint URL.
        query (str): The GraphQL query string.
        variables (dict, optional): Variables for the GraphQL query.

    Returns:
        dict: The JSON response from the server.

    Raises:
        RuntimeError: If the request fails or the response contains GraphQL errors.
    """
    if variables is None:
        variables = {}
    response = requests.post(
        url, json={"query": query, "variables": variables}, timeout=REQUEST_TIMEOUT
    )
    if not response.ok:
        raise RuntimeError(
            f"GraphQL request failed: {response.status_code} {response.reason}"
        )
    body = response.json()
    if "errors" in body:
        raise RuntimeError(f"GraphQL errors: {body['errors']}")
    return body


def do_graphql_discovery_then_fetch(source: dict) -> dict:
    """Performs a two-step GraphQL fetch: a discovery query whose results provide
    the values ('match_key') for one fetch query per value ('key_param').

    Args:
        source (dict): Config for the GraphQL data source.

    Returns:
        dict: {"discovery": discovery response data, "fetch": fetch results keyed
        by each discovered value}.
    """
    source_name = source.get("name", "<unknown>")
    url = source["api_base_url"] + source["endpoint"]
    discovery_config = source.get("discovery", {})
    fetch_config = source.get("fetch", {})
    match_key = discovery_config.get("match_key")
    key_param = fetch_config.get("key_param")

    discovery_variables = dict(source.get("variables", {}))
    try:
        discovery_response = post_graphql(
            url, discovery_config.get("query"), discovery_variables
        )
    except (RuntimeError, requests.exceptions.RequestException, ValueError) as e:
        raise RuntimeError(f"Discovery query failed: {e}") from e

    discovery_data = extract_response_data(discovery_config, discovery_response)
    fetch_keys = {item.get(match_key) for item in discovery_data} - {None, ""}
    if fetch_keys:
        logger.info(
            f"Discovered {len(fetch_keys)} unique '{match_key}' values for source: {source_name}"
        )
    else:
        logger.warning(
            f"Discovery returned no '{match_key}' values for source: {source_name}"
        )

    fetch_variables = discovery_variables.copy()
    fetch_response = {}
    for key in fetch_keys:
        fetch_variables[key_param] = [key]
        logger.debug(f"Fetching {key_param}={key} for source: {source_name}")
        try:
            response = post_graphql(url, fetch_config.get("query"), fetch_variables)
        except (RuntimeError, requests.exceptions.RequestException, ValueError) as e:
            raise RuntimeError(f"Fetch query failed for {key_param}={key}: {e}") from e
        fetch_response[key] = extract_response_data(fetch_config, response)

    return {"discovery": discovery_response.get("data", {}), "fetch": fetch_response}
