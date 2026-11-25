import logging
from typing import Optional, Callable, Any

from core.processor.post_processor_registry import apply_post_processors
from utils.mapping_utils import normalize_metadata_groups, extract_first_valid_match
from utils.match_utils import is_fuzzy_match

logger = logging.getLogger(__name__)


def map_matches_to_entity(
    entity: dict,
    source_config: dict,
    matched_source_data: list,
    dataset_base_url: str,
    dataset_base_url_param: str,
    repository_name: str,
    match_key: str,
    entity_id_key: str,
    post_processors: Optional[list[Callable[..., Any]]] = None,
) -> list:
    """Maps matched external data to a single project entity.

    Args:
        entity (dict): A single entity of a project.
        source_config (dict): Config dict for external data source.
        matched_source_data (list): Source data matched to an entity.
        dataset_base_url (str): External dataset base URL.
        dataset_base_url_param (str): Parameter used to format dataset URL.
        repository_name (str): External data repository name.
        match_key (str): Param used to access fetched source data from response.
        entity_id_key (str): Unique entity identifier.
        post_processors (Optional[list[Callable[..., Any]]]): Optional post-processor functions.

    Returns:
        list: List of matched source data for the provided entity.
    """
    crdc_links = []
    entity_id = entity.get(entity_id_key, "")

    for metadata in normalize_metadata_groups(matched_source_data):
        candidate = extract_first_valid_match(
            metadata_group=metadata, match_key=match_key
        )
        if not candidate:
            logger.warning(f"Match key '{match_key}' not present in metadata.")
            continue

        if not is_fuzzy_match(entity_id, candidate):
            logger.debug(f"Entity '{entity_id}' did not match candidate '{candidate}'")
            continue

        match_id = extract_first_valid_match(
            metadata_group=metadata, match_key=match_key
        )
        context = {
            "entity": entity,
            "collection_id": match_id,
            "entity_id_key": entity_id_key,
        }

        if post_processors:
            metadata = apply_post_processors(post_processors, metadata, **context)
            logger.info(
                f"Applied post-processors: {[pp.__name__ for pp in post_processors]}"
            )

        url = dataset_base_url.format(**{dataset_base_url_param: match_id})
        crdc_links.append(
            {"repository": repository_name, "url": url, "metadata": metadata}
        )

    logger.debug(f"{len(crdc_links)} links mapped for entity '{entity_id}'")

    return crdc_links


def collect_mappings(
    entities: list[dict],
    source_config: dict,
    matched_source_data: list,
    dataset_base_url: str,
    dataset_base_url_param: str,
    repository_name: str,
    match_key: str,
    post_processors: Optional[list[Callable[..., Any]]],
    entity_id_key: str,
) -> list:
    """Iterates project entities and maps relevant external data.

    Args:
        entities (list[dict]): List of entities of a project.
        source_config (dict): Config dict for external data source.
        matched_source_data (list): Source data matched to project entities.
        dataset_base_url (str): External dataset base URL.
        dataset_base_url_param (str): Parameter used to format dataset URL.
        repository_name (str): External data repository name.
        match_key (str): Param used to access fetched source data from response.
        post_processors (Optional[list[Callable[..., Any]]]): Optional post-processor functions.
        entity_id_key (str): Unique entity identifier.

    Returns:
        list: List of mappings of entities to matched external data, if applicable.
    """
    crdc_mappings = []

    for entity in entities:
        mappings = map_matches_to_entity(
            entity=entity,
            source_config=source_config,
            matched_source_data=matched_source_data,
            dataset_base_url=dataset_base_url,
            dataset_base_url_param=dataset_base_url_param,
            repository_name=repository_name,
            match_key=match_key,
            post_processors=post_processors,
            entity_id_key=entity_id_key,
        )

        if mappings:
            entity_id = entity.get(entity_id_key)
            crdc_mappings.append(
                {
                    "entity_id": entity_id,
                    "CRDCLinks": mappings,
                }
            )
            logger.info(f"Mapped {len(mappings)} collections to entity '{entity_id}'")
        else:
            logger.debug(
                f"No mappings found for entity '{entity.get(entity_id_key, '<unknown>')}'"
            )

    return crdc_mappings
