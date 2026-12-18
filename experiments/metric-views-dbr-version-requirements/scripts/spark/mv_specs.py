"""Canonical SQL definitions and expected numerical outputs shared by every compute probe.

Imported locally by SQL Warehouse probes and uploaded alongside Spark job scripts so
Classic DBR 16.4 / 18 / 19, Serverless Notebook Env 3 / Env 6, and Serverless SQL
Warehouses (Current / Preview) execute byte-for-byte identical SQL.
"""

from __future__ import annotations

SEED_STATEMENTS_TEMPLATE = [
    "DROP TABLE IF EXISTS {fq}.raw_customers",
    "DROP TABLE IF EXISTS {fq}.raw_orders",
    "DROP TABLE IF EXISTS {fq}.raw_tickets",
    """
    CREATE TABLE {fq}.raw_customers (
        customer_id BIGINT,
        customer_name STRING,
        segment STRING,
        region STRING
    ) USING DELTA
    """,
    """
    INSERT INTO {fq}.raw_customers VALUES
        (1, 'Acme', 'Enterprise', 'East'),
        (2, 'Beta', 'SMB', 'East'),
        (3, 'Gamma', 'Enterprise', 'West')
    """,
    """
    CREATE TABLE {fq}.raw_orders (
        order_id BIGINT,
        customer_id BIGINT,
        region STRING,
        category STRING,
        period_idx INT,
        amount DOUBLE
    ) USING DELTA
    """,
    """
    INSERT INTO {fq}.raw_orders VALUES
        (101, 1, 'East', 'Hardware', 1, 100.0),
        (102, 1, 'East', 'Software', 2, 200.0),
        (103, 2, 'East', 'Hardware', 3, 150.0),
        (104, 3, 'West', 'Hardware', 1, 300.0),
        (105, 3, 'West', 'Software', 2, 400.0),
        (106, 3, 'West', 'Software', 3, 500.0)
    """,
    """
    CREATE TABLE {fq}.raw_tickets (
        ticket_id BIGINT,
        customer_id BIGINT,
        region STRING,
        severity STRING
    ) USING DELTA
    """,
    """
    INSERT INTO {fq}.raw_tickets VALUES
        (201, 1, 'East', 'High'),
        (202, 2, 'East', 'Low'),
        (203, 1, 'East', 'High'),
        (204, 3, 'West', 'Low'),
        (205, 3, 'West', 'High')
    """,
]


def mv_ddl_statements(fq: str, suffix: str = "") -> dict[str, str]:
    """Return CREATE OR REPLACE VIEW / ALTER VIEW statements for all tested metric view shapes.

    `suffix` isolates parallel DDL probes (e.g. `_probe_dbr16`) from the canonical shared
    views (`suffix=""`) used by all read probes.
    """
    yaml_fq = fq.replace("`", "")
    src_orders = f"{yaml_fq}.raw_orders"
    src_customers = f"{yaml_fq}.raw_customers"
    src_tickets = f"{yaml_fq}.raw_tickets"

    orders_v01 = f"{fq}.orders_mv_v01{suffix}"
    customers_v01 = f"{fq}.customers_mv_v01{suffix}"
    tickets_v01 = f"{fq}.tickets_mv_v01{suffix}"
    orders_rel = f"{fq}.orders_mv_rel{suffix}"
    orders_v11_basic = f"{fq}.orders_mv_v11_basic{suffix}"
    orders_lod = f"{fq}.orders_mv_lod{suffix}"
    orders_derived = f"{fq}.orders_mv_derived{suffix}"
    orders_numwin = f"{fq}.orders_mv_numwin{suffix}"

    constraint_name = f"orders_to_customers{suffix}".replace("-", "_")

    return {
        "create_customers_v01": f"""
CREATE OR REPLACE VIEW {customers_v01}
WITH METRICS LANGUAGE YAML AS $$
version: 0.1
source: {src_customers}
dimensions:
  - name: customer_id
    expr: customer_id
  - name: segment
    expr: segment
  - name: region
    expr: region
measures:
  - name: customer_count
    expr: COUNT(1)
$$
""".strip(),
        "create_orders_v01": f"""
CREATE OR REPLACE VIEW {orders_v01}
WITH METRICS LANGUAGE YAML AS $$
version: 0.1
source: {src_orders}
dimensions:
  - name: customer_id
    expr: customer_id
  - name: region
    expr: region
  - name: category
    expr: category
  - name: order_amount
    expr: amount
measures:
  - name: total_sales
    expr: SUM(amount)
  - name: order_count
    expr: COUNT(1)
$$
""".strip(),
        "create_tickets_v01": f"""
CREATE OR REPLACE VIEW {tickets_v01}
WITH METRICS LANGUAGE YAML AS $$
version: 0.1
source: {src_tickets}
dimensions:
  - name: customer_id
    expr: customer_id
  - name: region
    expr: region
  - name: severity
    expr: severity
measures:
  - name: ticket_count
    expr: COUNT(1)
$$
""".strip(),
        "create_orders_rel_base": f"""
CREATE OR REPLACE VIEW {orders_rel}
WITH METRICS LANGUAGE YAML AS $$
version: 0.1
source: {src_orders}
dimensions:
  - name: customer_id
    expr: customer_id
  - name: region
    expr: region
  - name: category
    expr: category
measures:
  - name: total_sales
    expr: SUM(amount)
  - name: order_count
    expr: COUNT(1)
$$
""".strip(),
        "alter_add_relationship": f"""
ALTER VIEW {orders_rel}
ADD CONSTRAINT {constraint_name}
MANY TO ONE RELATIONSHIP TO {customers_v01}
USING (customer_id)
""".strip(),
        "create_v11_basic": f"""
CREATE OR REPLACE VIEW {orders_v11_basic}
WITH METRICS LANGUAGE YAML AS $$
version: 1.1
comment: "YAML 1.1 baseline (DBR 17.3+)"
source: {src_orders}
fields:
  - name: region
    expr: source.region
  - name: category
    expr: source.category
measures:
  - name: total_sales
    expr: SUM(amount)
$$
""".strip(),
        "create_lod": f"""
CREATE OR REPLACE VIEW {orders_lod}
WITH METRICS LANGUAGE YAML AS $$
version: 1.1
comment: "DBR 19+ finer and coarser level of detail measures"
source: {src_orders}
fields:
  - name: region
    expr: source.region
  - name: category
    expr: source.category
  - name: customer_id
    expr: source.customer_id
measures:
  - name: total_sales
    expr: SUM(amount)
  - name: sales_all_categories
    expr: SUM(amount)
    partition:
      exclude: [category]
  - name: avg_customer_spend
    expr: SUM(amount)
    partition:
      include: [customer_id]
      outer_aggregate: AVG
$$
""".strip(),
        "create_derived_names": f"""
CREATE OR REPLACE VIEW {orders_derived}
WITH METRICS LANGUAGE YAML AS $$
version: 1.1
comment: "DBR 19+ derived column names"
source: {src_orders}
fields:
  - expr: source.region
measures:
  - expr: SUM(amount)
$$
""".strip(),
        "create_numeric_window": f"""
CREATE OR REPLACE VIEW {orders_numwin}
WITH METRICS LANGUAGE YAML AS $$
version: 1.1
comment: "DBR 19+ unitless numeric offset and range on consecutive integer index"
source: {src_orders}
fields:
  - name: region
    expr: source.region
  - name: period_idx
    expr: source.period_idx
measures:
  - name: total_sales
    expr: SUM(amount)
  - name: prior_period_sales
    expr: SUM(amount)
    window:
      - order: period_idx
        range: current
        offset: -1
  - name: trailing_2_periods_sales
    expr: SUM(amount)
    window:
      - order: period_idx
        range: trailing 2 inclusive
$$
""".strip(),
    }


def mv_read_queries(fq: str) -> dict[str, str]:
    """Return read & query-time join SQL statements against the canonical shared metric views."""
    return {
        "read_v01_basic": f"""
SELECT region, MEASURE(total_sales) AS sales, MEASURE(order_count) AS orders
FROM {fq}.orders_mv_v01
GROUP BY region
ORDER BY region
""".strip(),
        "read_v01_with_relationship": f"""
SELECT region, MEASURE(total_sales) AS sales, MEASURE(order_count) AS orders
FROM {fq}.orders_mv_rel
GROUP BY region
ORDER BY region
""".strip(),
        "describe_mv_with_relationship": f"DESCRIBE TABLE EXTENDED {fq}.orders_mv_rel",
        "read_v11_basic": f"""
SELECT region, MEASURE(total_sales) AS sales
FROM {fq}.orders_mv_v11_basic
GROUP BY region
ORDER BY region
""".strip(),
        "read_lod_basic_measure_only": f"""
SELECT region, MEASURE(total_sales) AS sales
FROM {fq}.orders_mv_lod
GROUP BY region
ORDER BY region
""".strip(),
        "read_lod_coarser": f"""
SELECT region, category,
       MEASURE(total_sales) AS cat_sales,
       MEASURE(sales_all_categories) AS region_sales
FROM {fq}.orders_mv_lod
GROUP BY region, category
ORDER BY region, category
""".strip(),
        "read_lod_finer": f"""
SELECT region,
       MEASURE(total_sales) AS sales,
       MEASURE(avg_customer_spend) AS avg_cust_spend
FROM {fq}.orders_mv_lod
GROUP BY region
ORDER BY region
""".strip(),
        "read_derived_names": f"""
SELECT region, MEASURE(`SUM(amount)`) AS sales
FROM {fq}.orders_mv_derived
GROUP BY region
ORDER BY region
""".strip(),
        "read_numeric_window": f"""
SELECT region, period_idx,
       MEASURE(total_sales) AS sales,
       MEASURE(prior_period_sales) AS prior_sales,
       MEASURE(trailing_2_periods_sales) AS trailing_2
FROM {fq}.orders_mv_numwin
GROUP BY region, period_idx
ORDER BY region, period_idx
""".strip(),
        "query_time_join_v01": f"""
SELECT o.region,
       SUM(o.order_amount) AS naive_sum_orders,
       MEASURE(o.total_sales) AS sales,
       MEASURE(o.order_count) AS order_count,
       MEASURE(t.ticket_count) AS ticket_count,
       COUNT(*) AS joined_rows
FROM {fq}.orders_mv_v01 o
JOIN {fq}.tickets_mv_v01 t ON o.region = t.region
GROUP BY o.region
ORDER BY o.region
""".strip(),
    }


def ctas_statements(fq: str, suffix: str) -> dict[str, str]:
    """Return CTAS bridge statements tested per compute."""
    return {
        "ctas_from_v01": f"""
CREATE OR REPLACE TABLE {fq}.ctas_v01{suffix} USING DELTA AS
SELECT region, MEASURE(total_sales) AS sales, MEASURE(order_count) AS orders
FROM {fq}.orders_mv_v01
GROUP BY region
""".strip(),
        "ctas_from_rel": f"""
CREATE OR REPLACE TABLE {fq}.ctas_rel{suffix} USING DELTA AS
SELECT region, MEASURE(total_sales) AS sales, MEASURE(order_count) AS orders
FROM {fq}.orders_mv_rel
GROUP BY region
""".strip(),
        "ctas_from_lod": f"""
CREATE OR REPLACE TABLE {fq}.ctas_lod{suffix} USING DELTA AS
SELECT region, MEASURE(total_sales) AS sales, MEASURE(avg_customer_spend) AS avg_cust_spend
FROM {fq}.orders_mv_lod
GROUP BY region
""".strip(),
        "ctas_from_query_time_join": f"""
CREATE OR REPLACE TABLE {fq}.ctas_qtj{suffix} USING DELTA AS
SELECT o.region,
       MEASURE(o.total_sales) AS sales,
       MEASURE(o.order_count) AS order_count,
       MEASURE(t.ticket_count) AS ticket_count
FROM {fq}.orders_mv_v01 o
JOIN {fq}.tickets_mv_v01 t ON o.region = t.region
GROUP BY o.region
""".strip(),
    }


MUTATION_STATEMENTS_TEMPLATE = [
    "INSERT INTO {fq}.raw_orders VALUES (107, 2, 'East', 'Software', 4, 250.0)",
    "UPDATE {fq}.raw_orders SET amount = 125.0 WHERE order_id = 101",
    """
    MERGE INTO {fq}.raw_orders AS tgt
    USING (
        SELECT 104L AS order_id, 3L AS customer_id, 'West' AS region, 'Hardware' AS category, 1 AS period_idx, 350.0 AS amount
        UNION ALL
        SELECT 108L AS order_id, 3L AS customer_id, 'West' AS region, 'Hardware' AS category, 4 AS period_idx, 100.0 AS amount
    ) AS src
    ON tgt.order_id = src.order_id
    WHEN MATCHED THEN UPDATE SET tgt.amount = src.amount
    WHEN NOT MATCHED THEN INSERT *
    """,
    "DELETE FROM {fq}.raw_tickets WHERE ticket_id = 202",
]


EXPECTED_INITIAL = {
    "v01_by_region": {"East": (450.0, 3), "West": (1200.0, 3)},
    "lod_coarser": {
        ("East", "Hardware"): (250.0, 450.0),
        ("East", "Software"): (200.0, 450.0),
        ("West", "Hardware"): (300.0, 1200.0),
        ("West", "Software"): (900.0, 1200.0),
    },
    "lod_finer": {"East": (450.0, 225.0), "West": (1200.0, 1200.0)},
    "numwin": {
        ("East", 1): (100.0, None, 100.0),
        ("East", 2): (200.0, 100.0, 300.0),
        ("East", 3): (150.0, 200.0, 350.0),
        ("West", 1): (300.0, None, 300.0),
        ("West", 2): (400.0, 300.0, 700.0),
        ("West", 3): (500.0, 400.0, 900.0),
    },
    "query_time_join": {
        # region: (naive_sum_orders, measure_sales, measure_orders, measure_tickets, joined_rows)
        "East": (1350.0, 450.0, 3, 3, 9),
        "West": (2400.0, 1200.0, 3, 2, 6),
    },
}

EXPECTED_POST_MUTATION = {
    "v01_by_region": {"East": (725.0, 4), "West": (1350.0, 4)},
    "lod_finer": {
        # East: cust 1 = 125+200=325, cust 2 = 150+250=400 -> avg = 362.5
        # West: cust 3 = 350+400+500+100=1350 -> avg = 1350.0
        "East": (725.0, 362.5),
        "West": (1350.0, 1350.0),
    },
    "query_time_join": {
        # East: 4 orders * 2 tickets = 8 joined rows; naive = 725*2 = 1450.0; true = 725.0
        # West: 4 orders * 2 tickets = 8 joined rows; naive = 1350*2 = 2700.0; true = 1350.0
        "East": (1450.0, 725.0, 4, 2, 8),
        "West": (2700.0, 1350.0, 4, 2, 8),
    },
}
