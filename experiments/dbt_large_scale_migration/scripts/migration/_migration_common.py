import json
import logging
import os
import subprocess
import time
from typing import ClassVar

import sqlglot as sg
from _common import cli
from sqlglot import exp
from sqlglot.dialects.databricks import Databricks


class Target(Databricks):
    class Generator(Databricks.Generator):
        def net(self, e):
            if not isinstance(e.this, exp.Host):
                raise TypeError("Not a host call")
            return self.func("migration_host", e.this.this)

        TRANSFORMS: ClassVar = {**Databricks.Generator.TRANSFORMS, exp.NetFunc: net}


class Capture(logging.Handler):
    def emit(self, record):
        self.warning = True


def convert(q, custom=False):
    logger = logging.getLogger("sqlglot")
    capture = Capture(logging.WARNING)
    logger.addHandler(capture)
    try:
        tree = sg.parse_one(q, read="bigquery")
        target = tree.sql(
            Target if custom else "databricks", unsupported_level=sg.ErrorLevel.RAISE
        )
        parsed = sg.parse_one(target, read="databricks")
        if getattr(capture, "warning", False):
            return "warning", None
        if tree.find(exp.Limit) and not parsed.find(exp.Limit):
            return "lost_limit", None
        if tree.find(exp.NetFunc) and not custom:
            return "host", target
        if tree.find(exp.IsInf):
            return "infinity", target
        return ("unchanged" if q == target else "rewrite"), target
    except sg.errors.SqlglotError:
        return "error", None
    finally:
        logger.removeHandler(capture)


def project(path, schema):
    for d in ["models", "tests", "macros", "seeds"]:
        (path / d).mkdir(parents=True, exist_ok=True)
    (path / "dbt_project.yml").write_text(
        "name: bench\nversion: 1.0.0\nprofile: bench\n"
    )
    (path / "profiles.yml").write_text(
        """bench:
  target: dev
  outputs:
    dev:
      type: databricks
      threads: 1
      host: "{{ env_var('BENCH_HOST') }}"
      http_path: "/sql/1.0/warehouses/{{ env_var('WAREHOUSE') }}"
      token: "{{ env_var('DBT_ENV_SECRET_BENCH') }}"
      catalog: "{{ env_var('CATALOG') }}"
      schema: """
        + schema
        + "\n"
    )


def dbt(path, *args):
    token = json.loads(cli("auth", "token"))["access_token"]
    if not token or token.startswith("dapi"):
        raise ValueError("CLI OAuth required")
    host = cli("auth", "describe").split("Host: https://")[1].splitlines()[0]
    env = dict(
        os.environ,
        DBT_ENV_SECRET_BENCH=token,
        BENCH_HOST=host,
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
        DBT_PROFILES_DIR=str(path),
    )
    start = time.perf_counter()
    rc = subprocess.call(["dbt", *args], cwd=path, env=env)
    return rc, round(time.perf_counter() - start, 3)
