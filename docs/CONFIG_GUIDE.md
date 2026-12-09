## YAML Configuration Guide

This guide explains how to configure a YAML file for the data retriever service. The service uses this file to orchestrate data fetching, optional entity matching, post-processing, and output.

---

### File Structure Overview

```yaml
project: ICDC
entity_source: ICDC                        # required in entity-mapped mode; omit when all sources are rest_raw
entity_id_key: clinical_study_designation  # required when entity_source is set

output:
  destination: opensearch
  config:
    host: opensearch-host   # or use 'hosts' for a list
    port: 443
    index: external_data
    use_ssl: true
    verify_certs: true

sources:
  - name: ICDC              # entity source
    type: graphql
    api_base_url: https://caninecommons.cancer.gov/v1
    endpoint: /graphql/
    query: "{ studiesByProgram { clinical_study_designation } }"
    response_data_key: data.studiesByProgram

  - name: IDC               # fuzzy-matched to entities by ID
    type: rest
    api_base_url: https://api.imaging.datacommons.cancer.gov/v3
    endpoint: /collections
    match_key: collection_id
    filter_prefix: icdc_
    dataset_base_url: https://portal.imaging.datacommons.cancer.gov/explore/filters/?collection_id={collection_id}
    dataset_base_url_param: collection_id
    post_processors:
      per_match: [clean_idc_metadata]
      post_match: [format_image_collection_for_icdc]

notifications:
  destination: sns
  config:
    topic_arn: ${SNS_TOPIC_ARN}
    region: ${SNS_REGION:-us-east-1}
```

---

### Environment Variable Substitution

String values in the config support inline environment variable substitution with an optional fallback:

```yaml
host: ${OPENSEARCH_HOST:-http://localhost:9200}
topic_arn: ${SNS_TOPIC_ARN}
```

- `${VAR}` — resolves to the value of `VAR`, or an empty string if unset
- `${VAR:-fallback}` — resolves to the value of `VAR`, or `fallback` if unset

---

### Top-level Fields

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `project` | str | **yes** | Unique project identifier |
| `entity_source` | str | conditional | Name of source providing the entity list. Required unless all sources are `rest_raw` |
| `entity_id_key` | str | conditional | Entity field holding each entity's unique ID (e.g. `clinical_study_designation`). Required when `entity_source` is set |
| `output` | object | **yes** | Output configuration (OpenSearch settings) |
| `sources` | list | **yes** | List of data source configs |
| `notifications` | object | no | AWS SNS notification settings |

---

### Output

```yaml
output:
  destination: opensearch
  config:
    host: opensearch-host            # single host
    # hosts:                         # OR multiple hosts
    #   - host-1
    #   - host-2
    port: 9200
    index: external_data
    use_ssl: false
    verify_certs: false
    # username: ${OPENSEARCH_USERNAME}
    # password: ${OPENSEARCH_PASSWORD}
```

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `destination` | str | **yes** | Output target — only `opensearch` is supported |
| `host` | str | conditional | Single OpenSearch host. Use `host` or `hosts`, not both |
| `hosts` | list | conditional | List of OpenSearch hosts for multi-host writes |
| `port` | int | no | Port appended to each host (`host:port`) |
| `index` | str | **yes** | Index name to write documents to |
| `use_ssl` | bool | no | Enable SSL on the client connection |
| `verify_certs` | bool | no | Validate SSL certificates |
| `post_processors` | list | no | Output-level post-processors applied in order to all documents before writing. This is the only post-processing available to `rest_raw` sources. The old singular `post_processor` key is rejected at startup |
| `username` | str | no | OpenSearch username (overridden by `OPENSEARCH_USERNAME` env var) |
| `password` | str | no | OpenSearch password (overridden by `OPENSEARCH_PASSWORD` env var) |

> **Note:** When `hosts` is a list, the writer will attempt to connect to and write to each host. The pipeline reports success if at least one write succeeds.

---

### Sources

Each item in the `sources` list defines a data source. The service supports three source types: `rest`, `graphql`, and `rest_raw`.

#### Common Fields

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `name` | str | **yes** | Unique identifier for the source; also used as the `repository` name in output |
| `type` | str | **yes** | One of: `rest`, `graphql`, `rest_raw` |
| `api_base_url` | str | **yes** | Root URL of the external API |
| `endpoint` | str | conditional | Endpoint path. Required for `graphql` and `rest_raw`; required for `rest` unless `discovery` is used |
| `response_data_key` | str | no | Dot-path into the JSON response to the relevant data (e.g. `data.records`) |
| `post_processors` | object | no | Post-processors to run at each pipeline stage (see below). Not allowed on `rest_raw` sources |

#### Post-processors

`post_processors` maps a pipeline stage to an ordered list of post-processor names. Within a stage, each processor receives the previous one's output.

```yaml
post_processors:
  post_fetch: [add_disease_terms_to_icdc_studies]
  per_match: [clean_idc_metadata]
  post_match: [format_image_collection_for_icdc]
```

| Stage | Runs | Applies to |
| ----- | ---- | ---------- |
| `post_fetch` | Once on the source's fetched data, before matching | Any non-raw source, including the entity source |
| `per_match` | Once per match (per matched metadata group per entity, or per matching entity for match-rule sources) | Any matched source |
| `post_match` | Once on the source's list of entity mappings | Any matched source |

Unknown stages or post-processor names fail config validation at startup. The old single `post_processor` key on sources is no longer supported. See the [Post-processor Plug-in Guide](POST_PROCESSOR_GUIDE.md) for inputs, context, and built-in post-processors.

#### Matching Sources to Entities

Every non-raw source other than the entity source is matched to entities in one of two ways.

**Fuzzy ID matching (default)** — each fetched record's `match_key` value is compared to each entity's ID (`entity_id_key`) using fuzzy string matching (via `rapidfuzz`, similarity threshold 75). This tolerates minor differences in naming conventions between sources.

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `match_key` | str | **yes** | Field in fetched records compared to entity IDs. For two-phase REST sources, set it in `discovery` |
| `dataset_base_url` | str | **yes** | URL template linking to the external dataset (uses `dataset_base_url_param`) |
| `dataset_base_url_param` | str | **yes** | Placeholder in `dataset_base_url` replaced with the matched ID |
| `filter_prefix` | str | no | Direct REST fetches only: keep only records whose `match_key` value starts with this prefix |

**Match rule** — when a source defines `match`, its fetched (and `post_fetch`-processed) data is attached as a single link to every entity whose `entity_field` contains any of `values`. Use this when a source relates to entities by a shared attribute (e.g. disease) rather than by ID.

```yaml
match:
  entity_field: disease_terms
  values: [Osteosarcoma]
```

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `match.entity_field` | str | **yes** | Entity field to check; its value may be a string or a list |
| `match.values` | list | **yes** | An entity matches if its field contains any of these values |
| `dataset_base_url` | str | no | Fixed URL added to each link as `url` |

`per_match` post-processors on a match-rule source run once per matching entity, on a copy of the source's data, and receive `entity` and `entity_id_key` (no `match_id`).

> The `match` fields are validated at startup. The fuzzy-matching fields are not; a missing value surfaces as a runtime error or an empty result.

---

#### Source Type Examples

**REST — direct fetch**

Performs a single GET request to `api_base_url` + `endpoint`.

```yaml
- name: IDC
  type: rest
  api_base_url: https://api.imaging.datacommons.cancer.gov/v3
  endpoint: /collections
  match_key: collection_id
  filter_prefix: icdc_
  dataset_base_url: https://portal.imaging.datacommons.cancer.gov/explore/filters/?collection_id={collection_id}
  dataset_base_url_param: collection_id
  post_processors:
    per_match: [clean_idc_metadata]
    post_match: [format_image_collection_for_icdc]
```

**REST — two-phase (discovery + fetch)**

First fetches a list of IDs from a discovery endpoint, then issues individual requests for each matching ID.

```yaml
- name: TCIA
  type: rest
  api_base_url: https://nbia.cancerimagingarchive.net/nbia-api/services/v4
  dataset_base_url: https://nbia.cancerimagingarchive.net/nbia-search/?CollectionCriteria={collection_id}
  dataset_base_url_param: collection_id
  discovery:
    endpoint: /getCollectionValues
    match_key: Collection
    filter_prefix: ICDC-
  fetch:
    endpoint_template: /getSeries?format=json&Collection={collection_id}
    key_param: collection_id
  post_processors:
    per_match: [aggregate_tcia_series_data]
    post_match: [format_image_collection_for_icdc]
```

The `discovery` block fields:

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `endpoint` | str | **yes** | Endpoint to fetch the discovery list from |
| `match_key` | str | **yes** | Field in discovery records used to filter and identify IDs |
| `filter_prefix` | str | no | If set, only discovery records whose `match_key` starts with this prefix are used |

The `fetch` block fields:

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `endpoint_template` | str | **yes** | URL path template for individual fetch requests (uses `key_param` as placeholder) |
| `key_param` | str | **yes** | Named placeholder in `endpoint_template` to substitute matching IDs |

For two-phase REST sources, the source-level `response_data_key` is applied to both the discovery and the fetch responses.

**GraphQL — direct**

Sends a POST request with `query` (and `variables`, if set) and extracts the response using `response_data_key`. A response containing GraphQL `errors` fails the source.

```yaml
- name: ICDC
  type: graphql
  api_base_url: https://caninecommons.cancer.gov/v1
  endpoint: /graphql/
  response_data_key: data
  query: |
    {
      studiesByProgram { clinical_study_designation }
      diagnosis { disease_term case { study { clinical_study_designation } } }
    }
  post_processors:
    post_fetch: [add_disease_terms_to_icdc_studies]
```

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `query` | str | conditional | GraphQL query. Required unless `discovery` is used |
| `variables` | object | no | Query variables. For two-phase sources, sent with both the discovery and fetch queries |

**GraphQL — two-phase (discovery + fetch)**

Runs a discovery query, collects the unique `match_key` values from its results, then runs the fetch query once per value, passing the value (wrapped in a list) as the `key_param` variable alongside `variables`. Duplicate and empty values are skipped. If any fetch query fails, the whole source fails.

The fetched data has this shape, so a `post_fetch` post-processor typically combines the two parts:

```json
{
  "discovery": { "...": "the discovery response's data" },
  "fetch": { "<discovered value>": { "...": "fetch result for that value" } }
}
```

```yaml
- name: C3DC_Osteosarcoma
  type: graphql
  api_base_url: https://clinicalcommons.ccdi.cancer.gov/v1
  endpoint: /graphql/
  label: Osteosarcoma               # read by summarize_c3dc_diagnosis_counts
  match:
    entity_field: disease_terms
    values: [Osteosarcoma]
  variables:
    diagnosis: ["Osteosarcoma, NOS", "Osteosarcoma", "Chondroblastic osteosarcoma"]  # full list in config/icdc.yaml
  discovery:
    response_data_key: data.studies
    match_key: dbgap_accession
    query: |
      query ($diagnosis: [String]) {
        totals: searchParticipants(diagnosis: $diagnosis) {
          numberOfStudies
          numberOfParticipants
          numberOfSamples
          numberOfFiles
        }
        studies: studyOverview(diagnosis: $diagnosis, first: 1000) {
          study_id
          dbgap_accession
          study_name
          num_of_participants
          diagnosis
        }
      }
  fetch:
    response_data_key: data.searchParticipants
    key_param: dbgap_accession
    query: |
      query ($diagnosis: [String], $dbgap_accession: [String]) {
        searchParticipants(diagnosis: $diagnosis, dbgap_accession: $dbgap_accession) {
          numberOfParticipants
          numberOfSamples
          numberOfFiles
        }
      }
  post_processors:
    post_fetch: [summarize_c3dc_diagnosis_counts]
    post_match: [format_mappings_for_icdc]
```

The `discovery` block fields:

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `query` | str | **yes** | Discovery query |
| `response_data_key` | str | **yes** | Dot-path to the list of discovered records |
| `match_key` | str | **yes** | Field in each discovered record whose value drives a fetch query |

The `fetch` block fields:

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `query` | str | **yes** | Query run once per discovered value |
| `key_param` | str | **yes** | Variable name the discovered value is passed as |
| `response_data_key` | str | no | Dot-path to the relevant data in each fetch response |

Sources may also carry fields that only their post-processors use (e.g. `label` above); `post_fetch` post-processors receive the full source config.

**REST Raw (`rest_raw`)**

Fetches data from a REST endpoint without entity matching. Supports automatic pagination via `Link` response headers and `X-Wp-TotalPages`. Data is written directly to OpenSearch. When **all** sources are `rest_raw`, entity matching is bypassed entirely and `entity_source` is not required.

```yaml
- name: IDC
  type: rest_raw
  api_base_url: https://api.imaging.datacommons.cancer.gov/v1
  endpoint: /collections
  response_data_key: collections
```

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `endpoint` | str | **yes** | Endpoint path to fetch from |
| `response_data_key` | str | no | Dot-path to relevant data in the JSON response |

`rest_raw` sources cannot define `post_processors`; use output-level `post_processors` instead.

---

### Notifications (optional)

When configured, an SNS notification is published after every pipeline run (success or failure). Notifications are skipped in `--dry-run` mode.

```yaml
notifications:
  destination: sns
  config:
    topic_arn: ${SNS_TOPIC_ARN}
    region: ${SNS_REGION:-us-east-1}
```

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `destination` | str | **yes** | Notification target — only `sns` is supported |
| `topic_arn` | str | **yes** | Full ARN of the SNS topic |
| `region` | str | **yes** | AWS region for the SNS client |

AWS credentials must be available as environment variables: `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.

---

### Notes

- Every source `name` must be unique.
- The `entity_source` name must match a `name` in the `sources` list.
- `entity_id_key` is set once at the top level, not on each source.
- Use `host` or `hosts` in `output.config`, not both.
- Malformed YAML or missing required keys will cause a startup validation error.
- For complete working examples, see the [config/](../config/) directory.

---