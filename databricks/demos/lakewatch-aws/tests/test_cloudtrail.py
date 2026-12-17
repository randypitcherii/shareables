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
