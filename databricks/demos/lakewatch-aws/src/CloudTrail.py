# Databricks notebook source
# ruff: noqa: F821  -- Databricks supplies spark, display and dbutils.
# MAGIC %md
# MAGIC # AWS CloudTrail → Lakewatch
# MAGIC **Synthetic events only.** Compare the source records with the output of Databricks' built-in `aws_cloudtrail` parser. No AWS account access required.

# COMMAND ----------
import hashlib
import re
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import lakewatch as lw

for key in ["catalog", "schema", "warehouse"]:
    dbutils.widgets.text(key, "")
catalog, schema, warehouse = [
    dbutils.widgets.get(k) for k in ["catalog", "schema", "warehouse"]
]
assert (
    all(re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*", v) for v in [catalog, schema])
    and warehouse
)
ns = f"{catalog}.{schema}"
w = WorkspaceClient()
parser = next(
    p for p in w.lakewatch.list_builtin_parsers() if p.parser_name == "aws_cloudtrail"
)
print(f"{ns} • {parser.parser_name} v{parser.latest_version}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1 · Seed four example management events once
# MAGIC Keep the Delta table intact across runs so ingestion can resume from its checkpoint.

# COMMAND ----------
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ns}")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {ns}.rpw_raw USING DELTA AS
SELECT date_format(current_timestamp() - interval 1 minute, "yyyy-MM-dd'T'HH:mm:ss'Z'") eventTime,
 '1.09' eventVersion, uuid() eventID, eventName, 'iam.amazonaws.com' eventSource,
 'AwsApiCall' eventType, 'Management' eventCategory, 'us-east-1' awsRegion,
 '000000000000' recipientAccountId, uuid() requestID, '192.0.2.42' sourceIPAddress,
 'shareables-demo' userAgent, cast(null as string) errorCode, cast(null as string) errorMessage,
 true managementEvent, eventName IN ('ListUsers','ListGroups') readOnly,
 parse_json('{{"type":"IAMUser","userName":"demo","accountId":"000000000000","arn":"arn:aws:iam::000000000000:user/demo"}}') userIdentity,
 parse_json('{{"userName":"sample"}}') requestParameters, parse_json('{{}}') responseElements,
 parse_json('{{}}') additionalEventData
FROM VALUES ('ListUsers'), ('ListGroups'), ('CreateUser'), ('DeleteUser') AS t(eventName)""")
display(
    spark.table(ns + ".rpw_raw").select("eventTime", "eventName", "sourceIPAddress")
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 · Preview the live parser schema in SQL
# MAGIC This previews field types and event time only. Native Lakewatch ingestion adds observables and runs independently.

# COMMAND ----------
import yaml

spec = yaml.safe_load(
    w.lakewatch.get_builtin_parser_version(
        parser.name + "/versions/" + str(parser.latest_version)
    ).spec
)
fields = []
for field in spec["fields"]:
    key = field["name"]
    assert re.fullmatch("[A-Za-z_][A-Za-z_0-9]*", key)
    dtype = field["type"]
    if dtype == "ARRAY" and field["element"]["type"] == "VARIANT":
        dtype = "ARRAY<VARIANT>"
    assert dtype in ("ARRAY<VARIANT>", "STRING", "BOOLEAN", "VARIANT")
    fields.append(f"r:{key}::{dtype} AS `{key}`")
assert spec["time"]["coalesce"][0]["path"] == "eventTime"
spark.sql(f"""CREATE OR REPLACE VIEW {ns}.rpw_preview AS
 SELECT r:eventTime::timestamp AS time, {", ".join(fields)}
 FROM (SELECT parse_json(to_json(struct(*))) r FROM {ns}.rpw_raw)""")
print(f"{len(fields)} fields from the built-in parser")
display(
    spark.sql(
        f"SELECT time, eventName, userIdentity:userName::string AS actor, sourceIPAddress, awsRegion FROM {ns}.rpw_preview ORDER BY eventName"
    )
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3 · Compare the preview with native ingestion
# MAGIC Choose **native = true** to register a Lakewatch folder and create a recurring datasource. Leave it off for the readout without scheduling ingestion.

# COMMAND ----------
dbutils.widgets.text("native", "false")
path = "/api/2.0/lakewatch/folders"


def datasource_spec(catalog, schema, warehouse, parser):
    # Match the native wizard: always send the fully qualified output table.
    output = lw.TableName(
        catalog_name=catalog, schema_name=schema, table_name="aws_cloudtrail"
    )
    return lw.Datasource(
        catalog_name=catalog,
        schema_name=schema,
        datasource_name="rpw_aws_management_events",
        description="Shareables synthetic CloudTrail demo",
        warehouse_id=warehouse,
        existing_table=lw.ExistingTable(
            catalog=catalog, schema=schema, name="rpw_raw", include_existing_rows=True
        ),
        parsers=[
            lw.ParserRef(
                id=parser.parser_id,
                version=str(parser.latest_version),
                target_table=output,
            )
        ],
        schedule=lw.Schedule(enabled=True, at_least_every="5m"),
    )


if dbutils.widgets.get("native") == "true":
    folders = w.api_client.do(
        "GET", path, query={"catalog_name": catalog, "page_size": 100}
    )
    if schema not in {f["schema_name"] for f in folders.get("folders", [])}:
        w.api_client.do(
            "POST", path, body={"catalog_name": catalog, "schema_name": schema}
        )
    desired = datasource_spec(catalog, schema, warehouse, parser)
    name = desired.datasource_name
    existing = next(
        (
            d
            for d in w.lakewatch.list_datasources(catalog, schema_name=schema)
            if d.datasource_name == name
        ),
        None,
    )
    if existing is None:
        existing = w.lakewatch.create_datasource(desired)
    actual = w.lakewatch.get_datasource(existing.name)
    if (
        not actual.existing_table
        or (actual.existing_table.catalog, actual.existing_table.schema)
        != (catalog, schema)
        or actual.existing_table.name != "rpw_raw"
        or not any(
            ref.id == parser.parser_id
            and ref.effective_target_table == desired.parsers[0].target_table
            for ref in actual.parsers or []
        )
    ):
        raise ValueError(
            "Existing datasource differs from the demo; choose another schema"
        )
    print(actual.name)
    parsed = ns + ".aws_cloudtrail"
    raw_ids = spark.table(ns + ".rpw_raw").select("eventID")
    for attempt in range(60):
        if spark.catalog.tableExists(parsed):
            ids = spark.table(parsed).select("eventID")
            if not raw_ids.exceptAll(ids).take(1):
                if ids.exceptAll(raw_ids).take(1):
                    raise ValueError(
                        "Unexpected or duplicate event IDs in parsed output"
                    )
                break
        time.sleep(10)
    else:
        raise TimeoutError("Check the Lakewatch datasource run history for " + name)
    display(
        spark.sql(
            f"SELECT time, eventName, lw_observables FROM {parsed} ORDER BY eventName"
        )
    )
else:
    print("SQL preview only • no native ingestion requested")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4 · Check for Databricks-authored rules
# MAGIC In [Content library](https://docs.databricks.com/aws/en/lakewatch/content-library), filter by **rpw_aws_management_events**, import compatible rules into this folder, then rerun this cell. Only rules with a Content Library ID count.

# COMMAND ----------
installed = [
    r
    for r in w.lakewatch.list_rules(
        catalog, schema_name=schema, view=lw.RuleView.RULE_VIEW_FULL
    )
    if r.content_resource_id
]
print(f"{len(installed)} library rules in {ns}")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 5 · Replay the installed SQL over the synthetic batch
# MAGIC This is a one-time SQL evaluation, not an alert. The full batch replaces Lakewatch's scheduled time window. Only the six reviewed SQL templates can run. A changed template needs review before replay.

# COMMAND ----------
reviewed = {
    "aws_cloud_trail_password_policy_discovery": "164299c4f9ec980061095e9eee47d900cd1fe2e770ef716cdf825b146228cdb7",
    "aws_cloud_trail_password_spraying": "1c369112abfd7c2d60c0aeafbeac9569cad3d6645d9ad0018b73f8e3572bde1e",
    "aws_console_root_login_failed": "90616b3ffbd36c0df2504fee026b6cf2171b455d9f1bca79b203223d66df1869",
    "aws_iam_group_read_only_events": "ed20d96c04cfd687a8e8e1e5fe0ea7212d9a706dc0b95a7884c802242bde8d05",
    "aws_macie_evasion": "19a3f8bcf312f5fb2c70d1100ec1060f4dd3c1375301fee1b0c3d46dbcc6ab0d",
    "aws_unsuccessful_mfa_attempt": "8b84aeccedc3be85bdaf2263e827d06db78ad7f7644b166f2eb1476fbc4f35ee",
}


def replay_query(name, query, table):
    if not query.startswith("FROM " + table + "\n"):
        return None
    template = query.replace(table, "{table}", 1)
    if hashlib.sha256(template.encode()).hexdigest() != reviewed.get(name):
        return None
    return query.replace("IN_TIMERANGE(time)", "time IS NOT NULL")


if dbutils.widgets.get("native") == "true":
    results = []
    table = f"`{catalog}`.`{schema}`.`aws_cloudtrail`"
    for rule in sorted(installed, key=lambda r: r.rule_name):
        if rule.rule_name not in reviewed:
            continue
        query = replay_query(rule.rule_name, rule.batch.sql.query, table)
        if query is None:
            raise ValueError(
                f"Review the SQL and source table for {rule.rule_name} before replay"
            )
        results.append(
            (rule.rule_name, spark.sql(query).count(), bool(rule.schedule.enabled))
        )
    if results:
        display(
            spark.createDataFrame(
                results, ["library_rule", "matching_rows", "schedule_enabled"]
            ).orderBy("library_rule")
        )
    missing = reviewed.keys() - {row[0] for row in results}
    if missing:
        print("Not installed in this folder:", ", ".join(sorted(missing)))
