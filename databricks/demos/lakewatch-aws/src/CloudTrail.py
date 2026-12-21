# Databricks notebook source
# MAGIC %md
# MAGIC # AWS CloudTrail → Lakewatch
# MAGIC **Synthetic events only.** Compare the source records with the output of Databricks' built-in `aws_cloudtrail` parser. No AWS account access required.

# COMMAND ----------
# ruff: noqa: F821  -- Databricks supplies spark, display and dbutils.
import hashlib
import re
import time
from contextlib import contextmanager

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
# MAGIC Reuse the same four IDs on reruns. No scheduled job is needed.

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
# MAGIC By default, check the SQL preview without scheduling anything. **native = true** uses a temporary datasource on first ingestion, then reuses its saved output.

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
        schedule=lw.Schedule(enabled=True, at_least_every="1d"),
    )


@contextmanager
def temporary_source(api, desired):
    # Lakewatch requires a cadence and starts ingestion at creation. Never adopt
    # or delete a datasource discovered by name, even after a create timeout.
    created = api.create_datasource(desired)
    try:
        print("Temporary ingestion:", created.name)
        yield
    finally:
        api.delete_datasource(created.name)
        print("Removed temporary datasource:", created.name)


def batch_ready(parsed, raw_ids):
    if not spark.catalog.tableExists(parsed):
        return False
    ids = spark.table(parsed).select("eventID")
    if ids.exceptAll(raw_ids).take(1):
        raise ValueError("Unexpected or duplicate event IDs in parsed output")
    return not raw_ids.exceptAll(ids).take(1)


native = dbutils.widgets.get("native") == "true"
if native:
    folders = w.api_client.do(
        "GET", path, query={"catalog_name": catalog, "page_size": 100}
    )
    if schema not in {f["schema_name"] for f in folders.get("folders", [])}:
        w.api_client.do(
            "POST", path, body={"catalog_name": catalog, "schema_name": schema}
        )
    desired = datasource_spec(catalog, schema, warehouse, parser)
    if any(
        d.datasource_name == desired.datasource_name
        for d in w.lakewatch.list_datasources(catalog, schema_name=schema)
    ):
        raise RuntimeError(
            f"{ns}.{desired.datasource_name} already exists and may still incur charges. Review it in Lakewatch or use a fresh schema. Nothing was stopped."
        )
    parsed = ns + ".aws_cloudtrail"
    raw_ids = spark.table(ns + ".rpw_raw").select("eventID")
    if not batch_ready(parsed, raw_ids):
        if spark.catalog.tableExists(parsed):
            raise ValueError("Incomplete existing output. Use a fresh demo schema.")
        with temporary_source(w.lakewatch, desired):
            for attempt in range(60):
                if batch_ready(parsed, raw_ids):
                    break
                time.sleep(10)
            else:
                raise TimeoutError("No complete CloudTrail batch after ten minutes")
    display(
        spark.sql(
            f"SELECT time, eventName, lw_observables FROM {parsed} ORDER BY eventName"
        )
    )
else:
    print("One-time SQL batch • no native datasource created")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4 · Check six Content Library rules once
# MAGIC Read the reviewed templates directly. No rule imports, alerts or schedules. The synthetic batch replaces the scheduled time window.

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
    # Restore only the numeric literals covered by the original fingerprints.
    thresholds = {
        "aws_cloud_trail_password_policy_discovery": 2,
        "aws_cloud_trail_password_spraying": 10,
        "aws_console_root_login_failed": 5,
        "aws_macie_evasion": 5,
        "aws_unsuccessful_mfa_attempt": 2,
    }
    if name in thresholds:
        query = query.replace("{{threshold}}", str(thresholds[name]))
    template = query.replace(table, "{table}", 1)
    if hashlib.sha256(template.encode()).hexdigest() != reviewed.get(name):
        return None
    return query.replace("IN_TIMERANGE(time)", "time IS NOT NULL")


def check_batch(api, sql, table):
    rules = {
        r.resource: r.name
        for r in api.list_content_library_rules()
        if r.resource in reviewed
    }
    missing = reviewed.keys() - rules.keys()
    if missing:
        raise ValueError("Missing Content Library rules: " + ", ".join(sorted(missing)))
    results = []
    for name in sorted(reviewed):
        template = api.get_content_library_rule(rules[name]).template
        query = replay_query(name, template.batch.sql.query, "{{table.events}}")
        if query is None:
            raise ValueError(
                f"Review changed Content Library SQL for {name} before replay"
            )
        results.append((name, sql(query.replace("{{table.events}}", table)).count()))
    return results


source = "aws_cloudtrail" if native else "rpw_preview"
results = check_batch(w.lakewatch, spark.sql, f"`{catalog}`.`{schema}`.`{source}`")
display(
    spark.createDataFrame(results, ["library_rule", "matching_rows"]).orderBy(
        "library_rule"
    )
)
