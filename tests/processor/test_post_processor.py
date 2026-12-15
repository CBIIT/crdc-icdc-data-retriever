import re

import pytest

from core.processor.post_processor import (
    add_disease_terms_to_icdc_studies,
    aggregate_tcia_series_data,
    clean_idc_metadata,
    format_mappings_for_icdc,
    summarize_c3dc_diagnosis_counts,
    transform_html,
    post_processor,
)


@pytest.mark.parametrize(
    "html, expected",
    [
        ("<b>IDC HTML data</b>", "IDC HTML data"),
        ("IDC HTML data", "IDC HTML data"),
        ("", ""),
    ],
)
def test_transform_html(html, expected):
    assert transform_html(html) == expected


def test_post_processor_sets_attribute():
    @post_processor
    def function():
        pass

    assert hasattr(function, "_is_post_processor")
    assert function._is_post_processor is True


@pytest.mark.parametrize(
    "metadata, expected",
    [
        ([{"description": "<b>IDC HTML data</b>"}], "IDC HTML data"),
        ([{"description": "IDC HTML data"}], "IDC HTML data"),
        ([{"description": ""}], ""),
    ],
)
def test_clean_idc_metadata(metadata, expected):
    cleaned = clean_idc_metadata(metadata)
    assert cleaned[0]["description"] == expected


@pytest.mark.parametrize(
    "data, entity, collection_id, entity_id_key, expected",
    [
        (
            [
                {
                    "PatientID": "001",
                    "Modality": "CT",
                    "BodyPartExamined": "HEAD",
                    "ImageCount": 100,
                },
                {
                    "PatientID": "001",
                    "Modality": "MR",
                    "BodyPartExamined": "HEAD",
                    "ImageCount": 50,
                },
            ],
            {"test_entity": "test_entity"},
            "test_collection_id",
            "test_entity_id_key",
            {
                "Aggregate_PatientID": 1,
                "Aggregate_Modality": ["CT", "MR"],
                "Aggregate_BodyPartExamined": ["HEAD"],
                "Aggregate_ImageCount": 150,
            },
        ),
        (
            [
                {
                    "PatientID": "001",
                    "Modality": "CT",
                    "BodyPartExamined": "HEAD",
                    "ImageCount": 100,
                },
            ],
            {"test_entity": "test_entity"},
            "test_collection_id",
            "test_entity_id_key",
            {
                "Aggregate_PatientID": 1,
                "Aggregate_Modality": ["CT"],
                "Aggregate_BodyPartExamined": ["HEAD"],
                "Aggregate_ImageCount": 100,
            },
        ),
        (
            [
                {
                    "PatientID": "001",
                    "Modality": "CT",
                    "BodyPartExamined": "HEAD",
                    "ImageCount": 100,
                },
                {
                    "PatientID": "002",
                    "Modality": "MR",
                    "BodyPartExamined": "NECK",
                    "ImageCount": 100,
                },
                {
                    "PatientID": "003",
                    "Modality": "CT",
                    "BodyPartExamined": "CHEST",
                    "ImageCount": 100,
                },
            ],
            {"test_entity": "test_entity"},
            "test_collection_id",
            "test_entity_id_key",
            {
                "Aggregate_PatientID": 3,
                "Aggregate_Modality": ["CT", "MR"],
                "Aggregate_BodyPartExamined": ["CHEST", "HEAD", "NECK"],
                "Aggregate_ImageCount": 300,
            },
        ),
    ],
)
def test_aggregate_tcia_series_data(
    data, entity, collection_id, entity_id_key, expected
):
    result = aggregate_tcia_series_data(data, entity, collection_id, entity_id_key)
    result["Aggregate_BodyPartExamined"] = sorted(result["Aggregate_BodyPartExamined"])
    result["Aggregate_Modality"] = sorted(result["Aggregate_Modality"])

    assert result["Aggregate_PatientID"] == expected["Aggregate_PatientID"]
    assert result["Aggregate_Modality"] == expected["Aggregate_Modality"]
    assert (
        result["Aggregate_BodyPartExamined"] == expected["Aggregate_BodyPartExamined"]
    )
    assert result["Aggregate_ImageCount"] == expected["Aggregate_ImageCount"]


def _icdc_diagnosis(term, study):
    return {
        "disease_term": term,
        "case": {"study": {"clinical_study_designation": study}},
    }


def test_add_disease_terms_to_icdc_studies():
    data = {
        "studiesByProgram": [
            {"clinical_study_designation": "OSA01"},
            {"clinical_study_designation": "MGT01"},
            {"clinical_study_designation": "NODX01"},
        ],
        "diagnosis": [
            _icdc_diagnosis("Osteosarcoma", "OSA01"),
            _icdc_diagnosis("Osteosarcoma", "OSA01"),
            _icdc_diagnosis("Mammary Cancer", "MGT01"),
            _icdc_diagnosis("Healthy Control", "MGT01"),
            _icdc_diagnosis(None, "OSA01"),
            {"disease_term": "Glioma", "case": None},
            {"disease_term": "Glioma", "case": {"study": None}},
        ],
        "repository": "ICDC",
    }

    result = add_disease_terms_to_icdc_studies(data)

    assert result == [
        {"clinical_study_designation": "OSA01", "disease_terms": ["Osteosarcoma"]},
        {
            "clinical_study_designation": "MGT01",
            "disease_terms": ["Healthy Control", "Mammary Cancer"],
        },
        {"clinical_study_designation": "NODX01", "disease_terms": []},
    ]


@pytest.fixture
def c3dc_data():
    return {
        "discovery": {
            "totals": {
                "numberOfStudies": 2,
                "numberOfParticipants": 30,
                "numberOfSamples": 40,
                "numberOfFiles": 50,
            },
            "studies": [
                {
                    "study_id": "phs1",
                    "study_name": "Study 1",
                    "dbgap_accession": "phs1",
                    "num_of_participants": "100",
                    "diagnosis": [
                        "Osteosarcoma, NOS (10)",
                        "Neuroblastoma (5)",
                        "Chondroblastic osteosarcoma (2)",
                    ],
                },
                {
                    "study_id": "phs2",
                    "study_name": "Study 2",
                    "dbgap_accession": "phs2",
                    "num_of_participants": "20",
                    "diagnosis": ["Osteosarcoma (20)"],
                },
            ],
        },
        "fetch": {
            "phs1": {
                "numberOfParticipants": 12,
                "numberOfSamples": 15,
                "numberOfFiles": 30,
            },
        },
        "repository": "C3DC_Osteosarcoma",
    }


@pytest.fixture
def c3dc_source_config():
    return {
        "label": "Osteosarcoma",
        "variables": {
            "diagnosis": [
                "Osteosarcoma",
                "Osteosarcoma, NOS",
                "Chondroblastic osteosarcoma",
            ]
        },
    }


def test_summarize_c3dc_diagnosis_counts(c3dc_data, c3dc_source_config):
    result = summarize_c3dc_diagnosis_counts(c3dc_data, c3dc_source_config)

    assert result["cancer_type"] == "Osteosarcoma"
    assert result["totals"] == {
        "matching_study_count": 2,
        "matching_participant_count": 30,
        "matching_sample_count": 40,
        "matching_file_count": 50,
    }
    assert result["studies"][0] == {
        "study_id": "phs1",
        "study_name": "Study 1",
        "dbgap_accession": "phs1",
        "total_participant_count": 100,
        "matching_participant_count": 12,
        "matching_sample_count": 15,
        "matching_file_count": 30,
        "matching_diagnoses": ["Chondroblastic osteosarcoma", "Osteosarcoma, NOS"],
    }


def test_summarize_c3dc_diagnosis_counts_missing_fetch_result(
    c3dc_data, c3dc_source_config
):
    study = summarize_c3dc_diagnosis_counts(c3dc_data, c3dc_source_config)["studies"][1]

    assert study["matching_diagnoses"] == ["Osteosarcoma"]
    assert study["matching_participant_count"] is None
    assert study["matching_sample_count"] is None
    assert study["matching_file_count"] is None


def test_format_mappings_for_icdc():
    links = [{"repository": "C3DC_Osteosarcoma", "metadata": {"totals": {}}}]

    result = format_mappings_for_icdc([{"entity_id": "OSA01", "CRDCLinks": links}])

    assert len(result) == 1
    assert result[0]["clinical_study_designation"] == "OSA01"
    assert result[0]["CRDCLinks"] == links
    assert re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", result[0]["timestamp"]
    )
    assert "numberOfImageCollections" not in result[0]
