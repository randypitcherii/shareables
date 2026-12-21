"""Exercise the notebook's actual datasource factory without a workspace."""

import ast
import unittest
from pathlib import Path
from types import SimpleNamespace


class DatasourceTest(unittest.TestCase):
    def test_explicit_output_and_existing_rows(self):
        source = Path(__file__).parents[1] / "src" / "CloudTrail.py"
        tree = ast.parse(source.read_text())
        tree.body = [
            n
            for n in tree.body
            if isinstance(n, ast.FunctionDef) and n.name == "datasource_spec"
        ]
        ns = {
            "lw": SimpleNamespace(
                **dict.fromkeys(
                    [
                        "Datasource",
                        "ParserRef",
                        "TableName",
                        "ExistingTable",
                        "Schedule",
                    ],
                    SimpleNamespace,
                )
            )
        }
        exec(compile(tree, str(source), "exec"), ns)  # noqa: S102 - compile only the named function from the local notebook.
        ds = ns["datasource_spec"](
            "demo", "isolated", "wh", SimpleNamespace(parser_id="p", latest_version=1)
        )
        self.assertTrue(ds.existing_table.include_existing_rows)
        self.assertEqual(ds.existing_table.name, "rpw_raw")
        self.assertEqual(ds.parsers[0].version, "1")
        self.assertEqual(
            vars(ds.parsers[0].target_table),
            {
                "catalog_name": "demo",
                "schema_name": "isolated",
                "table_name": "aws_cloudtrail",
            },
        )

    def test_replay_only_accepts_reviewed_sql_on_the_demo_table(self):
        import hashlib

        source = Path(__file__).parents[1] / "src" / "CloudTrail.py"
        tree = ast.parse(source.read_text())
        tree.body = [
            n
            for n in tree.body
            if isinstance(n, ast.FunctionDef) and n.name == "replay_query"
        ]
        template = "FROM {table}\n|> WHERE IN_TIMERANGE(time)"
        ns = {
            "hashlib": hashlib,
            "reviewed": {"demo": hashlib.sha256(template.encode()).hexdigest()},
        }
        exec(compile(tree, str(source), "exec"), ns)  # noqa: S102 - compile only the named function from the local notebook.
        query = template.format(table="events")
        replay = ns["replay_query"]
        self.assertEqual(
            replay("demo", query, "events"), "FROM events\n|> WHERE time IS NOT NULL"
        )
        self.assertIsNone(replay("demo", query, "other"))
        self.assertIsNone(replay("demo", query + " LIMIT 1", "events"))
        self.assertIsNone(replay("other", query, "events"))

        name = "aws_cloud_trail_password_spraying"
        suffix = "\n|> WHERE match_count >= "
        ns["reviewed"][name] = hashlib.sha256(
            (template + suffix + "10").encode()
        ).hexdigest()
        parameterized = query + suffix + "{{threshold}}"
        literal = query + suffix + "10"
        self.assertIsNotNone(replay(name, literal, "events"))
        self.assertEqual(
            replay(name, parameterized, "events"), replay(name, literal, "events")
        )
        self.assertIsNone(replay(name, parameterized + " LIMIT 1", "events"))
        self.assertIsNone(replay(name, query + suffix + "1", "events"))


class OneTimeTest(unittest.TestCase):
    def setUp(self):
        import hashlib
        from contextlib import contextmanager
        from unittest.mock import Mock

        self.api = Mock()
        self.api.create_datasource.return_value.name = "datasources/new"
        tree = ast.parse((Path(__file__).parents[1] / "src/CloudTrail.py").read_text())
        tree.body = [
            n
            for n in tree.body
            if isinstance(n, ast.FunctionDef)
            and n.name in {"temporary_source", "check_batch", "replay_query"}
        ]
        self.query = "FROM {{table.events}}\n|> WHERE IN_TIMERANGE(time)"
        digest = hashlib.sha256(
            b"FROM {table}\n|> WHERE IN_TIMERANGE(time)"
        ).hexdigest()
        self.ns = {
            "contextmanager": contextmanager,
            "hashlib": hashlib,
            "reviewed": {"demo": digest},
        }
        exec(compile(tree, "CloudTrail.py", "exec"), self.ns)  # noqa: S102 - local functions only

    def test_remove_only_new_source_on_success(self):
        with self.ns["temporary_source"](self.api, "spec"):
            self.api.delete_datasource.assert_not_called()
        self.api.delete_datasource.assert_called_once_with("datasources/new")

    def test_timeout_still_stops_ingestion(self):
        with (
            self.assertRaises(TimeoutError),
            self.ns["temporary_source"](self.api, "spec"),
        ):
            raise TimeoutError
        self.api.delete_datasource.assert_called_once_with("datasources/new")

    def test_ambiguous_create_never_deletes_by_name(self):
        self.api.create_datasource.side_effect = TimeoutError
        with (
            self.assertRaises(TimeoutError),
            self.ns["temporary_source"](self.api, "spec"),
        ):
            self.fail("unexpected ingestion")
        self.api.delete_datasource.assert_not_called()

    def test_run_reviewed_template_without_installing_or_scheduling(self):
        self.api.list_content_library_rules.return_value = [
            SimpleNamespace(resource="demo", name="library/id")
        ]
        self.api.get_content_library_rule.return_value.template.batch.sql.query = (
            self.query
        )
        queries = []

        def sql(query):
            queries.append(query)
            return SimpleNamespace(count=lambda: 1)

        self.assertEqual(self.ns["check_batch"](self.api, sql, "events"), [("demo", 1)])
        self.assertEqual(queries, ["FROM events\n|> WHERE time IS NOT NULL"])
        self.assertEqual(
            [call[0] for call in self.api.method_calls],
            ["list_content_library_rules", "get_content_library_rule"],
        )

    def test_markdown_magic_is_first_in_cell(self):
        notebook = (Path(__file__).parents[1] / "src/CloudTrail.py").read_text()
        for cell in notebook.removeprefix("# Databricks notebook source").split(
            "# COMMAND ----------"
        ):
            if "# MAGIC %md" in cell:
                self.assertTrue(cell.strip().startswith("# MAGIC %md"))
