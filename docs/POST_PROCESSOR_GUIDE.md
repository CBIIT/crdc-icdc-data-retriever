# Post-processor Plug-in Guide

Post-processors are modular transformation functions that can run at four points in the pipeline. Three are configured per source under `post_processors`; one is configured on the output.

```
fetch → post_fetch → match → per_match → post_match → output → write
```

All stages use the same function registry and decorator; the config decides when each post-processor runs. Within a stage, post-processors run in list order, each receiving the previous one's output.

---

## Stages

| Stage | Configured in | Runs | Input (first argument) | Context kwargs | Return value |
| ----- | ------------- | ---- | ---------------------- | -------------- | ------------ |
| `post_fetch` | source `post_processors` | Once, right after the source is fetched | The source's fetched data (`list` or `dict`) | `source_config` | Replaces the source's fetched data |
| `per_match` | source `post_processors` | Once per match: per matched metadata group per entity (fuzzy matching), or per matching entity (match rule) | Fuzzy matching: `list[dict]` metadata group. Match rule: a copy of the source's fetched data | Fuzzy matching: `entity`, `match_id`, `entity_id_key`. Match rule: `entity`, `entity_id_key` | Replaces the `metadata` of that `CRDCLinks` entry |
| `post_match` | source `post_processors` | Once, on the source's mappings | `list[dict]` of `{"entity_id", "CRDCLinks"}` | none | Replaces the source's mappings (the documents to write) |
| output | `output.config.post_processors` | Before each bulk write (once per host) | `list[dict]` of all documents | none | Replaces the documents written |

```yaml
sources:
  - name: IDC
    ...
    post_processors:
      per_match: [clean_idc_metadata]
      post_match: [format_image_collection_for_icdc]

output:
  destination: opensearch
  config:
    ...
    post_processors: [format_for_ccdi]
```

### `post_fetch`

Runs on every source that defines it, including the entity source, and is skipped if the source's fetch failed. For the entity source, the return value becomes the entity list, so it must be a `list[dict]` of entities. For other sources, the return value is what gets fuzzy-matched or, for match-rule sources, attached to each matching entity.

### `per_match`

Runs once for each match, for both fuzzy-matched and match-rule sources.

**Fuzzy matching** — relevant logic in `core/processor/mapper.py`:

```python
if post_processors:
    metadata = apply_post_processors(post_processors, metadata, **context)

crdc_links.append(
    {"repository": repository_name, "url": url, "metadata": metadata}
)
```

The context contains:
- `entity` — the current entity dict
- `match_id` — the `match_key` value of the matched record (e.g. an image collection ID)
- `entity_id_key` — the entity field holding the entity's unique ID

**Match rule** — runs once per matching entity on a copy of the source's fetched (and `post_fetch`-processed) data, so changes made for one entity don't affect the others. The context contains `entity` and `entity_id_key`; there is no `match_id`, so post-processors that require it (e.g. `aggregate_tcia_series_data`) can't be used on match-rule sources.

### `post_match`

Typically formats a source's mappings into the final document shape written to OpenSearch (e.g. adding `timestamp` and `clinical_study_designation`).

### Output-level

Called with the full list of documents before each bulk write attempt, once per configured host, so side effects (like timestamp generation) may happen more than once. This is the only post-processing available to `rest_raw` sources.

---

## Implementing a Post-processor

### Requirements

Every post-processor must:

1. Take the data as its **first argument** (its type depends on the stage; see [Stages](#stages))
2. Be defined in `core/processor/post_processor.py`
3. Be decorated with `@post_processor` (enables auto-discovery by the registry)
4. Return a JSON-serializable value of the type its stage expects

```python
@post_processor
def my_post_processor(data: list[dict], entity: dict) -> list[dict]:
    # transform and return
    ...
```

Declare only the context arguments you need, by name. Each post-processor is passed only the context kwargs its signature accepts; one that accepts `**kwargs` receives all of them.

---

## Built-in Post-processors

### `clean_idc_metadata`
**Stage:** `per_match`  
**Input:** `list[dict]` — IDC collection metadata  
**Output:** `list[dict]`

Converts any HTML in `description` fields to plain text using `html2text`.

---

### `aggregate_tcia_series_data`
**Stage:** `per_match`  
**Input:** `list[dict]` — TCIA series metadata records  
**Output:** `dict`

Aggregates per-series TCIA records into a single summary dict for a collection. Computed fields:

- `Collection` — collection ID
- `Aggregate_PatientID` — number of unique patients
- `Aggregate_Modality` — list of unique modalities
- `Aggregate_BodyPartExamined` — list of unique body parts
- `Aggregate_ImageCount` — total image count

Supports per-entity override data for known edge cases (e.g. `GLIOMA01`).

Uses the `per_match` context — declares `entity`, `match_id` (the TCIA collection), and `entity_id_key`:

```python
@post_processor
def aggregate_tcia_series_data(
    data: list, entity: dict, match_id: str, entity_id_key: str
) -> dict:
    ...
```

---

### `add_disease_terms_to_icdc_studies`
**Stage:** `post_fetch` (ICDC entity source)  
**Input:** `dict` — ICDC GraphQL `data` containing `studiesByProgram` and `diagnosis`  
**Output:** `list[dict]`

Returns every study from `studiesByProgram` with a sorted, de-duplicated `disease_terms` list built from the diagnosis records (`[]` for studies without diagnoses). Pairs with a match rule on `disease_terms`.

---

### `summarize_c3dc_diagnosis_counts`
**Stage:** `post_fetch` (C3DC two-phase GraphQL source)  
**Input:** `dict` — `{"discovery": ..., "fetch": ...}`  
**Output:** `dict`

Uses the `post_fetch` context — reads the target diagnoses from `source_config["variables"]["diagnosis"]` and the cancer type from `source_config["label"]`. Builds C3DC-wide totals and per-study counts:

```json
{
  "cancer_type": "Osteosarcoma",
  "totals": {
    "matching_study_count": 21,
    "matching_participant_count": 2285,
    "matching_sample_count": 3946,
    "matching_file_count": 47272
  },
  "studies": [
    {
      "study_id": "phs000468",
      "study_name": "TARGET: Osteosarcoma (OS)",
      "dbgap_accession": "phs000468",
      "total_participant_count": 282,
      "matching_participant_count": 282,
      "matching_sample_count": 226,
      "matching_file_count": 0,
      "matching_diagnoses": ["Osteosarcoma, NOS"]
    }
  ]
}
```

- `total_participant_count` covers the whole study; `matching_*` counts cover only participants with a target diagnosis.
- `matching_diagnoses` lists the study's diagnoses that are in the target list, with C3DC's count suffix (e.g. ` (108)`) removed, sorted.
- A study with no fetch result has `null` matching counts.

---

### `format_image_collection_for_icdc`
**Stage:** `post_match`  
**Input:** `list[dict]` — image-collection mappings (`{"entity_id", "CRDCLinks"}`)  
**Output:** `list[dict]`

Reshapes image-collection mappings for ICDC ingestion. Each output document includes:

- `timestamp` — ISO 8601 UTC timestamp (millisecond precision)
- `clinical_study_designation` — entity ID from the mapping
- `CRDCLinks` — array of external dataset links
- `numberOfImageCollections` — count of `CRDCLinks` entries
- `numberOfCRDCNodes` — count of unique repositories across all links

---

### `format_mappings_for_icdc`
**Stage:** `post_match`  
**Input:** `list[dict]` — mappings (`{"entity_id", "CRDCLinks"}`)  
**Output:** `list[dict]`

Reshapes mappings for ICDC ingestion without image-collection counts. Each output document includes `timestamp`, `clinical_study_designation`, and `CRDCLinks`.

---

### `format_for_ccdi`
**Stage:** output  
**Input:** `list[dict]` — raw fetched documents  
**Output:** `list[dict]`

Wraps each raw document in a CCDI-compatible envelope:

```json
{
  "timestamp": "2026-03-11T14:00:00.000Z",
  "repository": "IDC",
  "data": { "...": "..." }
}
```

---

## Post-processor Registry

The registry (`core/processor/post_processor_registry.py`) auto-discovers all functions in `post_processor.py` that have the `_is_post_processor` attribute set by the `@post_processor` decorator. No manual registration is required — adding a new decorated function to the module makes it immediately available by name in the config.

```python
POST_PROCESSOR_MAP = {
    name: fn
    for name, fn in inspect.getmembers(post_processor, inspect.isfunction)
    if getattr(fn, "_is_post_processor", False)
}
```

`get_post_processors` resolves names to functions and raises `ValueError` for an unknown name. Config validation calls it for every configured name, so a typo fails at startup instead of being silently skipped.

`apply_post_processors` runs a list of post-processors in order, passing each one's output to the next. It inspects each post-processor's signature and passes only the context kwargs it declares (all of them if it accepts `**kwargs`).

---

## Summary

| Post-processor | Stage | Input | Output | Description |
| -------------- | ----- | ----- | ------ | ----------- |
| `clean_idc_metadata` | `per_match` | `list[dict]` | `list[dict]` | Converts HTML `description` fields to plain text |
| `aggregate_tcia_series_data` | `per_match` | `list[dict]` | `dict` | Aggregates TCIA series records into a collection summary |
| `add_disease_terms_to_icdc_studies` | `post_fetch` | `dict` | `list[dict]` | Adds each ICDC study's disease terms |
| `summarize_c3dc_diagnosis_counts` | `post_fetch` | `dict` | `dict` | Builds C3DC totals and per-study counts for the target diagnoses |
| `format_image_collection_for_icdc` | `post_match` | `list[dict]` | `list[dict]` | Formats image-collection mappings for ICDC, with collection counts |
| `format_mappings_for_icdc` | `post_match` | `list[dict]` | `list[dict]` | Formats mappings for ICDC (timestamp, study designation, links) |
| `format_for_ccdi` | output | `list[dict]` | `list[dict]` | Wraps raw documents in a CCDI-compatible envelope |
