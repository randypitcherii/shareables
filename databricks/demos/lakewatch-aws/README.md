# AWS CloudTrail → Lakewatch

**`make run NATIVE=true`** sends four synthetic management events through Databricks' built-in `aws_cloudtrail` parser. Import six CloudTrail rules once in the Content library, then rerun for a one-time evaluation. The example makes no AWS API calls or IAM changes.

## Run it in a development workspace

Use a Lakewatch-enabled AWS workspace with serverless notebooks, SQL warehouse access and permission to create a dedicated schema, folder and datasource. Install Databricks CLI, jq and uv.

```sh
export DATABRICKS_CONFIG_PROFILE=your-profile
export BUNDLE_VAR_warehouse_id=your-warehouse-id
export BUNDLE_VAR_catalog=your-lakewatch-catalog
make validate
make run NATIVE=true
```

1. Open the notebook task output. Confirm four source event IDs reached `aws_cloudtrail` once each. The datasource `rpw_aws_management_events` ingests existing rows and runs every five minutes. Do not replace the Delta source table: that breaks the ingestion checkpoint.
2. In [Content library](https://docs.databricks.com/aws/en/lakewatch/content-library), search **AWS CloudTrail**, select the six matching rules below, and import them to the same demo folder. Verify the datasource before importing. Leave the schedules inactive. The bundle does not install library content or change rule schedules.
3. Rerun `make run NATIVE=true`. The last cell evaluates the installed SQL over the synthetic batch instead of a scheduled window. It checks the source and SQL fingerprint first. A changed template needs review. The replay does not produce native alerts.

| Library rule | Expected matching rows |
|---|---:|
| AWS IAM Group Read Only Events | 1 (`ListGroups`) |
| AWS CloudTrail Password Policy Discovery | 0 |
| AWS CloudTrail Password Spraying | 0 |
| AWS Macie Disabled/Updated | 0 |
| AWS Unsuccessful MFA attempt | 0 |
| Failed Root Console Login | 0 |

**Preview only:** `make run` reads the parser specification and projects field types in SQL without creating a datasource. It does not stop an existing datasource. `make test` checks the datasource request and replay constraints without a workspace.

**Troubleshooting:** Use an explicit parser target table. If creation returns a server error and a name is taken but absent from the list, save the trace ID and contact support. Do not drop a shared schema. Only use the management-events parser for this fixture: the Insights parser needs additional columns.

**Cleanup:** The bundle owns only the job and notebook. Remove the demo rules first, then the datasource in Lakewatch to stop recurring ingestion. Review the demo folder and tables before removing them. Do not remove a shared catalog or warehouse.
