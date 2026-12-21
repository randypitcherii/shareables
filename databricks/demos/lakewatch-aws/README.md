# AWS CloudTrail → Lakewatch

**`make run` loads four synthetic events and checks six Content Library rules once.** It creates no ingestion or detection schedules. You pay for the run and any retained storage, not a new recurring job. No AWS credentials, IAM changes or manual rule imports are needed.

The default uses SQL to project the built-in CloudTrail parser fields. For native ingestion and observables, see the optional mode below.

## Run it in a development workspace

Use a Lakewatch-enabled AWS workspace with serverless notebooks, access to a SQL warehouse and the Content Library, and permission to create a dedicated schema, table and view. Install Databricks CLI, jq and uv.

```sh
export DATABRICKS_CONFIG_PROFILE=your-profile
export BUNDLE_VAR_warehouse_id=your-warehouse-id
export BUNDLE_VAR_catalog=your-lakewatch-catalog
make validate
make run
```

Open the notebook output. Expect four event IDs and one matching row across six rules. The notebook reads [Content Library](https://docs.databricks.com/aws/en/lakewatch/content-library) SQL directly, fills `{{threshold}}` with the previously reviewed demo value where needed, verifies each resulting SQL fingerprint and substitutes the synthetic batch for its scheduled time window. It does not install rules or generate alerts.

| Library rule | Expected matching rows |
|---|---:|
| AWS IAM Group Read Only Events | 1 (`ListGroups`) |
| AWS CloudTrail Password Policy Discovery | 0 |
| AWS CloudTrail Password Spraying | 0 |
| AWS Macie Disabled/Updated | 0 |
| AWS Unsuccessful MFA attempt | 0 |
| Failed Root Console Login | 0 |

## Optional: native ingestion once

`make run NATIVE=true` requires permission to register a Lakewatch folder and create **and delete** a datasource. On a fresh schema the notebook creates `rpw_aws_management_events`, waits for the four parsed events, and removes the temporary datasource before checking the rules. Reruns reuse complete `aws_cloudtrail` output.

**Why a temporary schedule?** [Lakewatch requires a schedule and only stops ingestion when the datasource is deleted](https://docs.databricks.com/aws/en/lakewatch/ingest-data/datasources/). The first ingestion starts on creation. The notebook requests a daily cadence and deletes the new datasource on success, error or timeout. If the process is killed, creation returns an ambiguous error, or cleanup fails, check **Lakewatch → Datasources** immediately. A leftover datasource can continue to incur charges. Verify the demo schema before removing it. Deletion permanently removes the datasource, not its output tables.

**Upgrading:** Neither mode stops pre-existing schedules. Review older demo datasources and imported rules separately. Native mode refuses to take over a same-name datasource.

**Cleanup:** Remove only the dedicated demo tables, view and folder when finished. The bundle manages the notebook and unscheduled job, not the data. Run `make test` locally without credentials.

## Promote a reviewed detection

The [Content Library API](https://docs.databricks.com/api/lakewatch/v1/content-library-rule) lists metadata (filter locally) and returns templates by name. A fingerprint guards this replay, not a pinned library revision. For production, install in the UI, then import the **installed rule name** into [`databricks_lakewatch_rule`](https://registry.terraform.io/providers/databricks/databricks/1.148.0/docs/resources/lakewatch_rule). Keep the installed `content_resource_id` and warehouse, add `lifecycle { ignore_changes = [batch.sql] }` to preserve the installed SQL (omission alone can plan its removal), and review the plan before changing severity or schedule. Linked SQL cannot be edited in place. To own the detection, clone it without the library ID, bind its tables and import that custom copy with explicit SQL. See the [export example](../lakewatch-getting-started/README.md#content-library). Terraform cannot install by ID alone, auto-refresh deployed SQL or pin a revision.
