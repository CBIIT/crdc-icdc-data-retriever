import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from copy import deepcopy

from core.fetcher import fetch_from_source
from core.processor.mapper import collect_mappings
from core.processor.post_processor_registry import (
    get_post_processors,
    apply_post_processors,
)

logger = logging.getLogger(__name__)


def run_dispatcher(config: dict, parallel: bool = False) -> list:
    """
    Coordinates data retrieval from config sources, applies 'post_fetch'
    post-processors, and maps results to project entities.

    Args:
        config (dict): Config dict.
        parallel (bool): Parallel fetching switch.

    Returns:
        list: List of external data mappings associated with entities.
    """
    logger.info("Starting dispatcher run...")
    sources = config["sources"]
    entity_source_name = config.get("entity_source")
    entity_id_key = config.get("entity_id_key")

    # check if in raw fetch mode
    all_raw = all(source.get("type", "").lower() == "rest_raw" for source in sources)

    logger.info("Fetching all source data...")
    fetched_data = fetch_all_parallel(sources) if parallel else fetch_all(sources)
    logger.info("Fetching complete!")

    # apply post-fetch processors
    for source in sources:
        source_name = source.get("name", "<unknown>")
        if not fetched_data.get(source_name):
            fetched_data[source_name] = None
            continue
        post_fetch = get_post_processors(
            source.get("post_processors", {}).get("post_fetch")
        )
        if post_fetch:
            logger.info(f"Applying post-fetch processors for source: {source_name}")
            fetched_data[source_name] = apply_post_processors(
                post_fetch, fetched_data[source_name], source_config=source
            )

    # bypass entity matching if all sources are raw fetches
    if all_raw:
        logger.info("Detected raw fetch configuration - bypassing entity matching.")
        raw_data = []
        for name, data in fetched_data.items():
            if not data:
                logger.warning(f"No data found for raw source {name}; skipping.")
                continue
            if isinstance(data, list):
                raw_data.extend(data)
            else:
                raw_data.append(data)
        logger.info(f"Fetched {len(raw_data)} raw records.")
        return raw_data

    logger.info("Beginning entity matching...")
    entities = fetched_data[entity_source_name]
    if not entities:
        logger.error(f"No data found for entity source: {entity_source_name}")
        return []

    return match_all(entities, sources, fetched_data, entity_source_name, entity_id_key)


def fetch_all(sources: list) -> dict:
    """
    Fetch data from all sources sequentially.

    Args:
        sources (list): List of source config dicts.

    Returns:
        dict: Mapping of source names to fetched data, or None if fetch failed.
    """
    logger.info(f"Fetching from {len(sources)} sources sequentially...")
    results = {}
    for source in sources:
        name = source.get("name", "<unknown>")
        try:
            results[name] = fetch_from_source(source)
        except Exception as e:
            logger.error(f"Failed to fetch from source '{name}': {e}")
            results[name] = None
    return results


def fetch_all_parallel(sources: list, max_workers: int = 8) -> dict:
    """
    Fetch data from all sources concurrently using threads.

    Args:
        sources (list): List of source config dicts.
        max_workers (int): Max number of worker threads.

    Returns:
        dict: Mapping of source names to fetched data, or None if fetch failed.
    """
    logger.info(
        f"Fetching from {len(sources)} sources in parallel using {max_workers} workers..."
    )
    results = {}

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_to_source = {
            executor.submit(fetch_from_source, source): source for source in sources
        }

    for future in as_completed(future_to_source):
        source = future_to_source[future]
        name = source.get("name", "<unknown>")
        try:
            results[name] = future.result()
        except Exception as e:
            logger.error(f"Parallel fetch failed for source '{name}': {e}")
            results[name] = None

    return results


def match_all(
    entities: list,
    sources: list,
    fetched_data: dict,
    entity_source_name: str,
    entity_id_key: str,
) -> list:
    """
    Maps fetched external data from sources (excluding entity source) to matching project
    entities, using a source's 'match' rule if defined or fuzzy matching on its match key
    otherwise, and applies 'per_match'/'post_match' post-processors.

    Args:
        entities (list): List of project entities to match against.
        sources (list): List of external data source configs.
        fetched_data (dict): All data fetched from sources.
        entity_source_name (str): Name of source providing entities.
        entity_id_key (str): Entity field holding each entity's unique ID.

    Returns:
        list: Combined list of external data mappings to project entities.
    """
    logger.info("Beginning mapping of source data to entities...")
    results = []

    for source in sources:
        source_name = source.get("name")
        if source_name == entity_source_name:
            continue

        logger.debug(f"Processing source for mapping: {source_name}")
        source_data = fetched_data[source_name]
        if source_data is None:
            logger.warning(f"No data to map for source: {source_name}")
            continue

        per_match = get_post_processors(
            source.get("post_processors", {}).get("per_match", [])
        )
        post_match = get_post_processors(
            source.get("post_processors", {}).get("post_match", [])
        )

        if "match" in source:
            match_config = source["match"]
            match_values = set(match_config.get("values", []))
            entity_field = match_config.get("entity_field")

            mappings = []
            for entity in entities:
                entity_values = entity.get(entity_field) or []
                if isinstance(entity_values, str):
                    entity_values = [entity_values]
                if match_values & set(entity_values):
                    entity_id = entity.get(entity_id_key)
                    metadata = source_data
                    if per_match:
                        metadata = apply_post_processors(
                            per_match,
                            deepcopy(source_data),
                            entity=entity,
                            entity_id_key=entity_id_key,
                        )
                    link = {"repository": source_name, "metadata": metadata}
                    if source.get("dataset_base_url"):
                        link["url"] = source["dataset_base_url"]
                    mappings.append({"entity_id": entity_id, "CRDCLinks": [link]})
                    logger.debug(
                        f"Matched entity '{entity_id}' on '{entity_field}' for source: {source_name}"
                    )
        else:
            mappings = collect_mappings(
                entities=entities,
                matched_source_data=source_data,
                dataset_base_url=source.get("dataset_base_url"),
                dataset_base_url_param=source.get("dataset_base_url_param"),
                repository_name=source_name,
                match_key=(
                    source.get("match_key")
                    or source.get("discovery", {}).get("match_key")
                    or source.get("fetch", {}).get("match_key")
                ),
                post_processors=per_match,
                entity_id_key=entity_id_key,
            )

        if mappings:
            logger.info(f"{len(mappings)} mappings created from source: {source_name}")
            if post_match:
                logger.info(f"Applying post-match processors for source: {source_name}")
            mappings = apply_post_processors(post_match, mappings)
            results.extend(mappings)
        else:
            logger.info(f"No mappings created from source: {source_name}")

    logger.info(f"Total mappings created: {len(results)}")

    return results
