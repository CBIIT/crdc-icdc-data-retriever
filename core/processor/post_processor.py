import copy
import logging
import re
from datetime import datetime, timezone
from typing import Callable, Any

from html2text import HTML2Text

from utils.post_processor_utils import deep_merge_additive

logger = logging.getLogger(__name__)

COUNT_SUFFIX = re.compile(r"\s*\(\d+\)$")


def post_processor(fn: Callable[..., Any]):
    """Labels a function as a post-processor by setting attribute.

    Args:
        fn (Callable[..., Any]): Function to be labeled post-processor.

    Returns:
        Callable[..., Any]: Original function with an '_is_post_processor'
        attribute added.
    """
    fn._is_post_processor = True
    return fn


def transform_html(html: str) -> str:
    """Transforms HTML to plain text.

    Args:
        html (str): HTML string to transform.

    Returns:
        str: Plain-text version of HTML string.
    """
    converter = HTML2Text()
    converter.ignore_links = True
    converter.body_width = 0
    converter.ignore_emphasis = True
    converter.single_line_break = True

    text = converter.handle(html)
    text = re.sub(r"\s+", " ", text).strip()

    return text


@post_processor
def clean_idc_metadata(metadata_list: list[dict]) -> list[dict]:
    """Transforms 'description' fields in IDC metadata from HTML to plain text.

    Args:
        metadata_list (list[dict]): List of IDC metadata dicts.

    Returns:
        list[dict]: Updated metadata with transformed 'description' values.
    """
    for metadata in metadata_list:
        if "description" in metadata:
            metadata["description"] = transform_html(metadata["description"])
            logger.debug("Transformed HTML in 'description' field of metadata")
        else:
            logger.warning("'description' key not found in metadata.")
    return metadata_list


@post_processor
def aggregate_tcia_series_data(
    data: list, entity: dict, match_id: str, entity_id_key: str
) -> dict:
    """Aggregates TCIA metadata fields for a given entity.

    Args:
        data (list[dict]): Array of TCIA metadata dicts.
        entity (dict): Entity record being processed.
        match_id (str): ID of TCIA data collection.
        entity_id_key (str): Key used to identify entity in project metadata.

    Returns:
        dict: A dict of aggregated metadata fields for the collection.
    """
    ENTITY_OVERRIDES = {
        "GLIOMA01": {
            "Aggregate_ImageCount": 84,
            "Aggregate_Modality": ["Histopathology"],
        }
    }

    total_images = 0
    total_patients = set()
    unique_modalities = set()
    unique_bodyparts = set()

    for item in data:
        total_images += item["ImageCount"]
        total_patients.add(item["PatientID"])
        unique_modalities.add(item["Modality"])
        unique_bodyparts.add(item["BodyPartExamined"])

    result = {
        "Collection": match_id,
        "Aggregate_PatientID": len(total_patients),
        "Aggregate_Modality": list(unique_modalities),
        "Aggregate_BodyPartExamined": list(unique_bodyparts),
        "Aggregate_ImageCount": total_images,
    }

    entity_id = entity.get(entity_id_key)
    if entity_id in ENTITY_OVERRIDES:
        override = copy.deepcopy(ENTITY_OVERRIDES[entity_id])
        result = deep_merge_additive(result, override)
        logger.info(f"Additional TCIA data for {entity_id} entity added to totals.")

    logger.info(
        f"Completed aggregation of TCIA series data for collection '{match_id}': "
        f"{result['Aggregate_PatientID']} patients, {result['Aggregate_ImageCount']} images, "
        f"modalities: {sorted(result['Aggregate_Modality'])}, body parts: {sorted(result['Aggregate_BodyPartExamined'])}"
    )

    return result


@post_processor
def format_image_collection_for_icdc(data: list[dict]) -> list[dict]:
    """Formats fetched and processed image collection data for ICDC ingestion.

    Args:
        data (list[dict]): List of fetched and processed data dicts.

    Returns:
        list[dict]: Formatted data ready for ICDC ingestion.
    """
    formatted_results = []

    for document in data:
        external_dataset = {}
        image_collections = 0
        external_repos = []

        now_utc = datetime.now(timezone.utc)
        external_dataset["timestamp"] = now_utc.isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z")

        external_dataset["clinical_study_designation"] = document.get("entity_id")
        external_dataset["CRDCLinks"] = document.get("CRDCLinks", [])

        for link in external_dataset["CRDCLinks"]:
            image_collections += 1
            external_repos.append(link.get("repository"))

        external_dataset["numberOfImageCollections"] = image_collections
        external_dataset["numberOfCRDCNodes"] = len(set(external_repos))
        formatted_results.append(external_dataset)

    return formatted_results


@post_processor
def format_for_ccdi(data: list[dict]) -> list[dict]:
    """Formats fetched data for CCDI ingestion.

    Args:
        data (list[dict]): List of fetched data dicts.

    Returns:
        list[dict]: Formatted data ready for CCDI ingestion.
    """
    formatted_results = []

    now_utc = datetime.now(timezone.utc)
    timestamp = now_utc.isoformat(timespec="milliseconds").replace("+00:00", "Z")

    for document in data:
        formatted_results.append(
            {
                "timestamp": timestamp,
                "repository": document.get("repository", "unknown"),
                "data": document,
            }
        )

    return formatted_results


@post_processor
def add_disease_terms_to_icdc_studies(data: dict) -> list[dict]:
    """Adds each ICDC study's unique diagnosis disease terms to the study record.

    Args:
        data (dict): ICDC response data containing 'studiesByProgram' and 'diagnosis'.

    Returns:
        list[dict]: All studies, each with a sorted 'disease_terms' list.
    """
    study_disease_terms = {}
    results = []

    for dx in data["diagnosis"]:
        case = dx.get("case") or {}
        csd = (case.get("study") or {}).get("clinical_study_designation")
        if csd and dx.get("disease_term"):
            study_disease_terms.setdefault(csd, set()).add(dx["disease_term"])

    for study in data["studiesByProgram"]:
        study_name = study.get("clinical_study_designation")
        results.append(
            {**study, "disease_terms": sorted(study_disease_terms.get(study_name, []))}
        )

    return results


@post_processor
def summarize_c3dc_diagnosis_counts(data: dict, source_config: dict) -> dict:
    """Builds C3DC-wide totals and per-study counts for the source's target diagnoses.

    Args:
        data (dict): C3DC discovery/fetch results ({"discovery": ..., "fetch": ...}).
        source_config (dict): Source config; provides 'variables.diagnosis' (target
            diagnoses) and 'label' (cancer type).

    Returns:
        dict: {"cancer_type", "totals", "studies"} summary of matching counts.
    """
    discovery = data.get("discovery", {})
    fetch = data.get("fetch", {})

    variables = source_config.get("variables", {})
    target_diagnoses = variables.get("diagnosis", [])

    c3dc_totals = discovery.get("totals", {})
    c3dc_studies = discovery.get("studies", [])

    results = {}
    results["studies"] = []
    results["cancer_type"] = source_config.get("label")
    results["totals"] = {
        "matching_study_count": c3dc_totals.get("numberOfStudies"),
        "matching_participant_count": c3dc_totals.get("numberOfParticipants"),
        "matching_sample_count": c3dc_totals.get("numberOfSamples"),
        "matching_file_count": c3dc_totals.get("numberOfFiles"),
    }

    for study in c3dc_studies:
        study_diagnoses = study.get("diagnosis", [])
        dbgap_accession = study.get("dbgap_accession")
        filtered_diagnoses = [
            name
            for diag in study_diagnoses
            if (name := COUNT_SUFFIX.sub("", diag)) in target_diagnoses
        ]

        per_study_counts = fetch.get(dbgap_accession, {})

        results["studies"].append(
            {
                "study_id": study.get("study_id"),
                "study_name": study.get("study_name"),
                "dbgap_accession": study.get("dbgap_accession"),
                "total_participant_count": (
                    int(study.get("num_of_participants"))
                    if study.get("num_of_participants") is not None
                    else None
                ),
                "matching_participant_count": per_study_counts.get(
                    "numberOfParticipants"
                ),
                "matching_sample_count": per_study_counts.get("numberOfSamples"),
                "matching_file_count": per_study_counts.get("numberOfFiles"),
                "matching_diagnoses": sorted(filtered_diagnoses),
            }
        )

    return results


@post_processor
def format_mappings_for_icdc(data: list[dict]) -> list[dict]:
    """Formats C3DC mappings for ICDC ingestion.

    Args:
        data (list[dict]): List of {"entity_id", "CRDCLinks"} mappings.

    Returns:
        list[dict]: Formatted data ready for ICDC ingestion.
    """
    formatted_results = []

    for document in data:
        external_dataset = {}

        now_utc = datetime.now(timezone.utc)
        external_dataset["timestamp"] = now_utc.isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z")

        external_dataset["clinical_study_designation"] = document.get("entity_id")
        external_dataset["CRDCLinks"] = document.get("CRDCLinks", [])

        formatted_results.append(external_dataset)

    return formatted_results
