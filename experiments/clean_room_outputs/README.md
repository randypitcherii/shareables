# Clean Rooms: what gets published, and what can the next run reuse?

**Use a temporary table for work shared within one execution.** In this test, publishing a table made it readable in the runner’s workspace but did not let the next approved run read it. We found no private cross-run storage path in the locations tested.

Seven runs on December 21, 2026 · two collaborator aliases, one user and metastore · shared output off · serverless environment 4 · synthetic integer `7`. This tests task boundaries, not isolation between different organizations.

## 1. Which outputs remain visible?

![Three runs retained tables and published three schemas. Four other runs published none.](docs/publication.png)

| Check | Observation | Evidence |
|---|---|---|
| Keep tables | Three distinct output schemas, each scheduled to expire 30 days after completion | `seed`, `follow`, `persist` |
| Write nothing or drop the only table | No published schema after either successful run | `empty`, `discard` |
| Fail intentionally | No published schema for either failure. Generic errors do not establish the exact failure point. | `failure`, `afterwrite` |
| Remove a published schema from the workspace | `DROP SCHEMA … RESTRICT` returned `42501`: OpenSharing catalog is read-only | `drop_schema_restrict` |
| Count or reclaim quota slots | **Unknown.** Neither catalog listings nor expiry timestamps measure the provider’s quota counter or physical deletion. | `central_quota_slots: null` |

## 2. Can a later run reuse a result without copying it out?

![The workspace read 7, while a later run lacked permission to read the same schema.](docs/reuse.png)

| Check | Observation | Evidence |
|---|---|---|
| Reuse a temporary table and view | The self-join returned 14 and the view returned 7. Neither name resolved in the next run. | `same_run`, `later_run` |
| Pass the exact prior schema to the next run | Read, append and overwrite each failed with `42501`: missing `USE SCHEMA`. Workspace reads returned 7 before and after. | `later_run`, `workspace_before_after` |
| Store a non-output table | The task lacked `CREATE SCHEMA` in the output catalog. `main.default` returned `SCHEMA_NOT_FOUND`. | `create_schema`, `main.default` |

[Sanitized results](results/matrix_results.json) · [Notebook steps and evidence checks](scripts/README.md) · [Output tables documentation](https://docs.databricks.com/aws/en/clean-rooms/output-tables)

**What to test next:** compare provider-side quota counts before and after expiration. Test any private storage feature separately for visibility to the workspace and readability by later approved runs. No workload or performance claims follow from this one-row test.
