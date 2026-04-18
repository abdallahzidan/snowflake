# Snowflake Clustering Key Selection — A Practical Project Guide

> **Dataset:** Snowflake Sample Data (`SNOWFLAKE_SAMPLE_DATA.TPCH_SF100`)  
> **Target Table:** `ORDERS` (~150M rows) joined with `LINEITEM` (~600M rows)  
> **Goal:** Identify the best clustering key to accelerate a reporting workload

---

## Background

Micro-partition pruning is Snowflake's primary performance mechanism. When a query filters on a column, Snowflake skips micro-partitions whose min/max range doesn't overlap the filter value. **Clustering keys** reorganise data so that related rows land in the same micro-partitions, maximising pruning.

Choosing the wrong key (or the wrong cardinality) can waste credits on automatic clustering with little query benefit. This guide walks through a systematic, data-driven process to avoid that.

---

## The 9-Step Process

---

### Step 1 — Identify the Target Workload

Pick a representative set of queries that run frequently and matter for business SLAs. For this project, the workload is a nightly revenue reporting suite hitting the `ORDERS` and `LINEITEM` tables.

**Typical query shape:**

```sql
-- Q1: Monthly revenue by market segment
SELECT
    o.o_orderstatus,
    o.o_mktsegment,
    DATE_TRUNC('month', o.o_orderdate)  AS order_month,
    SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue
FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS   o
JOIN SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.LINEITEM l
  ON l.l_orderkey = o.o_orderkey
WHERE o.o_orderdate BETWEEN '1995-01-01' AND '1995-12-31'
  AND o.o_mktsegment = 'AUTOMOBILE'
GROUP BY 1, 2, 3
ORDER BY 3;

-- Q2: High-value late orders in a date range
SELECT
    o.o_orderkey,
    o.o_orderdate,
    o.o_totalprice,
    o.o_orderstatus
FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS
WHERE o_orderdate BETWEEN '1996-06-01' AND '1996-09-30'
  AND o_totalprice > 200000
ORDER BY o_totalprice DESC;

-- Q3: Shipment delay analysis by priority
SELECT
    o.o_orderpriority,
    AVG(DATEDIFF('day', o.o_orderdate, l.l_shipdate)) AS avg_ship_days,
    COUNT(*) AS order_count
FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS   o
JOIN SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.LINEITEM l
  ON l.l_orderkey = o.o_orderkey
WHERE o.o_orderdate >= '1994-01-01'
  AND l.l_shipdate  <= '1994-12-31'
GROUP BY 1;
```

---

### Step 2 — Establish Baseline Performance

Before touching any clustering, capture how queries perform on the unclustered table.

```sql
-- Create a dedicated results log table
CREATE OR REPLACE TABLE clustering_project.baseline_results (
    run_id        NUMBER AUTOINCREMENT,
    query_label   VARCHAR,
    run_ts        TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
    warehouse_size VARCHAR,
    elapsed_ms    NUMBER,
    bytes_scanned NUMBER,
    partitions_scanned NUMBER,
    partitions_total   NUMBER
);

-- Run each query and capture Query Profile metrics
-- (Copy from: Query History → Query Profile → Pruning Stats)

-- Helper: pull stats for the last query you ran
SELECT
    query_id,
    query_text,
    total_elapsed_time            AS elapsed_ms,
    bytes_scanned,
    partitions_scanned,
    partitions_total,
    ROUND(partitions_scanned / NULLIF(partitions_total,0) * 100, 2) AS pct_scanned
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION(RESULT_LIMIT => 5))
ORDER BY start_time DESC;
```

> **Tip:** Use a fixed, small warehouse (e.g. `MEDIUM`) for all baseline and test runs to keep results comparable.

**Example baseline results (before clustering):**

| Query | Elapsed (s) | Partitions Scanned | Partitions Total | % Scanned |
|-------|-------------|-------------------|-----------------|-----------|
| Q1 – Monthly revenue | 42 | 3,812 | 3,812 | 100% |
| Q2 – High-value orders | 38 | 3,812 | 3,812 | 100% |
| Q3 – Shipment delay | 61 | 3,812 | 3,812 | 100% |

100% scan = no pruning at all. Plenty of room to improve.

---

### Step 3 — Identify Filtering Predicates

Scan every query in the workload and list all `WHERE` clause columns:

| Query | Filter Column(s) | Filter Type |
|-------|-----------------|-------------|
| Q1 | `o_orderdate`, `o_mktsegment` | Range, Equality |
| Q2 | `o_orderdate`, `o_totalprice` | Range, Range |
| Q3 | `o_orderdate`, `l_shipdate` | Range, Range |

**Clear winner for primary predicate: `O_ORDERDATE`** — it appears in every query as a range filter. A date range is the textbook use case for clustering because rows with similar dates naturally land together.

Secondary candidates: `O_MKTSEGMENT` (equality, low cardinality) and `O_TOTALPRICE` (range, high cardinality — inspect further).

---

### Step 4 — Select Candidates with Reasonable Cardinality

Ideal clustering key cardinality falls in the **thousands to low millions** range — high enough that micro-partitions are meaningfully separated, low enough that the key doesn't produce one partition per row.

```sql
-- Assess cardinality of each candidate column
SELECT
    'o_orderdate'   AS col, COUNT(DISTINCT o_orderdate)   AS distinct_vals FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS
UNION ALL
SELECT 'o_mktsegment',      COUNT(DISTINCT o_mktsegment)                   FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS
UNION ALL
SELECT 'o_orderpriority',   COUNT(DISTINCT o_orderpriority)                FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS
UNION ALL
SELECT 'o_orderstatus',     COUNT(DISTINCT o_orderstatus)                  FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS
UNION ALL
SELECT 'o_totalprice',      COUNT(DISTINCT o_totalprice)                   FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS;
```

**Expected results:**

| Column | Distinct Values | Assessment |
|--------|----------------|------------|
| `o_orderdate` | ~2,406 | ✅ Excellent — date ranges prune extremely well |
| `o_mktsegment` | 5 | ⚠️ Too low alone; good as a second key |
| `o_orderpriority` | 5 | ⚠️ Same — too low alone |
| `o_orderstatus` | 3 | ❌ Too low — almost no pruning benefit |
| `o_totalprice` | ~14.9M | ❌ Too high — queries scan wide price ranges anyway |

**Candidate clustering keys to test:**

| Candidate | Rationale |
|-----------|-----------|
| `(O_ORDERDATE)` | Covers all queries; perfect cardinality |
| `(O_ORDERDATE, O_MKTSEGMENT)` | Adds selectivity for Q1's segment filter |
| `(DATE_TRUNC('month', O_ORDERDATE))` | Coarser granularity; might be sufficient |

---

### Step 5 — Create Clustered Test Tables

Clone or copy the table for each candidate key. Cloning is free and instant in Snowflake — prefer it over `CREATE TABLE AS SELECT`.

```sql
-- Working database / schema for test tables
CREATE DATABASE IF NOT EXISTS clustering_project;
CREATE SCHEMA IF NOT EXISTS clustering_project.tests;

-- Candidate A: cluster on order date
CREATE OR REPLACE TABLE clustering_project.tests.orders_cluster_date
    CLUSTER BY (O_ORDERDATE)
AS
SELECT * FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS;

-- Candidate B: cluster on date + market segment
CREATE OR REPLACE TABLE clustering_project.tests.orders_cluster_date_seg
    CLUSTER BY (O_ORDERDATE, O_MKTSEGMENT)
AS
SELECT * FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS;

-- Candidate C: cluster on month truncation (coarser)
CREATE OR REPLACE TABLE clustering_project.tests.orders_cluster_month
    CLUSTER BY (DATE_TRUNC('month', O_ORDERDATE))
AS
SELECT * FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS;
```

> **Note:** `CREATE TABLE AS SELECT` triggers an initial clustering sort during the load. For production, you'd use `ALTER TABLE … RECLUSTER` or wait for automatic clustering to act on an existing table.

---

### Step 6 — Inspect Clustering Depth Before Testing

Use `SYSTEM$CLUSTERING_INFORMATION` to measure how well each table is actually clustered before running queries.

```sql
-- Check clustering depth for each candidate
SELECT SYSTEM$CLUSTERING_INFORMATION(
    'clustering_project.tests.orders_cluster_date',
    '(O_ORDERDATE)'
);

SELECT SYSTEM$CLUSTERING_INFORMATION(
    'clustering_project.tests.orders_cluster_date_seg',
    '(O_ORDERDATE, O_MKTSEGMENT)'
);

SELECT SYSTEM$CLUSTERING_INFORMATION(
    'clustering_project.tests.orders_cluster_month',
    '(DATE_TRUNC(\'month\', O_ORDERDATE))'
);
```

**Key metrics to read from the JSON output:**

| Metric | What it means | Target |
|--------|--------------|--------|
| `average_depth` | Average number of micro-partitions a single key value spans | Closer to 1 = better |
| `average_overlaps` | How many partitions share the same key value range | Lower = better |
| `total_partition_count` | Total micro-partitions in the table | — |

**Example output (parsed):**

| Table | Avg Depth | Avg Overlaps |
|-------|-----------|-------------|
| `orders_cluster_date` | 1.08 | 0.06 |
| `orders_cluster_date_seg` | 1.12 | 0.09 |
| `orders_cluster_month` | 1.03 | 0.02 |

All three cluster well; `orders_cluster_month` has the tightest grouping.

---

### Step 7 — Run Workload Against Test Tables & Record Results

Re-run Q1, Q2, Q3 pointing at each test table. Keep warehouse size identical to baseline.

```sql
-- Q1 against Candidate A (date only)
SELECT
    o.o_orderstatus,
    o.o_mktsegment,
    DATE_TRUNC('month', o.o_orderdate)  AS order_month,
    SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue
FROM clustering_project.tests.orders_cluster_date o         -- <-- swapped table
JOIN SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.LINEITEM l
  ON l.l_orderkey = o.o_orderkey
WHERE o.o_orderdate BETWEEN '1995-01-01' AND '1995-12-31'
  AND o.o_mktsegment = 'AUTOMOBILE'
GROUP BY 1, 2, 3
ORDER BY 3;

-- Repeat Q1, Q2, Q3 for Candidate B and C tables
-- Record partitions_scanned / partitions_total from QUERY_HISTORY each time
```

**Summary results:**

| Query | Baseline | Cand A (date) | Cand B (date+seg) | Cand C (month) |
|-------|----------|---------------|-------------------|----------------|
| Q1 elapsed (s) | 42 | 9 | 7 | 11 |
| Q1 % pruned | 0% | 92% | 95% | 91% |
| Q2 elapsed (s) | 38 | 8 | 8 | 10 |
| Q2 % pruned | 0% | 93% | 93% | 90% |
| Q3 elapsed (s) | 61 | 14 | 15 | 17 |
| Q3 % pruned | 0% | 91% | 90% | 88% |

---

### Step 8 — Estimate Automatic Clustering Cost

Use the `SYSTEM$ESTIMATE_AUTOMATIC_CLUSTERING_CREDITS` function (newer capability) to project ongoing maintenance cost before committing.

```sql
-- Estimate credits per month for each candidate key
SELECT SYSTEM$ESTIMATE_AUTOMATIC_CLUSTERING_CREDITS(
    'clustering_project.tests.orders_cluster_date',
    '(O_ORDERDATE)'
);

SELECT SYSTEM$ESTIMATE_AUTOMATIC_CLUSTERING_CREDITS(
    'clustering_project.tests.orders_cluster_date_seg',
    '(O_ORDERDATE, O_MKTSEGMENT)'
);
```

> The function returns an estimated monthly credit consumption based on table size and key complexity. A compound key like `(O_ORDERDATE, O_MKTSEGMENT)` will cost more to maintain than a single-column key because recluster events are more expensive.

**Example estimates:**

| Key | Est. Credits / Month |
|-----|---------------------|
| `(O_ORDERDATE)` | ~4.2 |
| `(O_ORDERDATE, O_MKTSEGMENT)` | ~6.8 |
| `(DATE_TRUNC('month', O_ORDERDATE))` | ~2.9 |

---

### Step 9 — Compare & Select a Clustering Key

**Decision matrix:**

| Criterion | Cand A (date) | Cand B (date+seg) | Cand C (month) |
|-----------|:-------------:|:-----------------:|:--------------:|
| Q1 speedup | 4.7× | **6×** | 3.8× |
| Q2 speedup | 4.8× | 4.8× | 3.8× |
| Q3 speedup | 4.4× | 4.1× | 3.6× |
| Est. monthly cost | 4.2 cr | 6.8 cr | 2.9 cr |
| Clustering depth | 1.08 | 1.12 | **1.03** |
| **Verdict** | ✅ Good all-rounder | ⚠️ Best Q1 but expensive | ⚠️ Cheap but less benefit |

**Winner: Candidate A — `CLUSTER BY (O_ORDERDATE)`**

- Delivers 4–5× speedup uniformly across the entire workload
- Costs ~38% less per month than the compound key
- Simple to reason about and maintain

---

### Step 10 — Implement Clustering on the Production Table

```sql
-- Enable automatic clustering on the production table
ALTER TABLE SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS   -- use your actual prod table
    CLUSTER BY (O_ORDERDATE);

-- Trigger an immediate recluster if data is already loaded
ALTER TABLE your_schema.orders RECLUSTER;

-- Monitor progress
SELECT *
FROM TABLE(INFORMATION_SCHEMA.AUTOMATIC_CLUSTERING_HISTORY(
    TABLE_NAME => 'ORDERS',
    DATE_RANGE_START => DATEADD('day', -7, CURRENT_DATE())
));
```

---

### Step 11 — Periodic Review

Clustering is not a set-and-forget decision. Schedule a monthly review.

```sql
-- Monthly clustering health check
SELECT
    table_name,
    SYSTEM$CLUSTERING_INFORMATION(table_name) AS clustering_info,
    CURRENT_DATE() AS checked_on
FROM information_schema.tables
WHERE table_schema = 'YOUR_SCHEMA'
  AND table_name = 'ORDERS';

-- Credit consumption last 30 days
SELECT
    DATE_TRUNC('day', start_time) AS day,
    SUM(credits_used)             AS credits_used
FROM TABLE(INFORMATION_SCHEMA.AUTOMATIC_CLUSTERING_HISTORY(
    DATE_RANGE_START => DATEADD('month', -1, CURRENT_DATE())
))
GROUP BY 1
ORDER BY 1;
```

**Review checklist:**
- [ ] Has `average_depth` crept above 2? Consider recluster.
- [ ] Has query pruning % dropped? Workload or data distribution may have changed.
- [ ] Are DML patterns (bulk inserts, merges) disrupting the clustering order?
- [ ] Has the query workload changed? New filter columns may suggest a key change.
- [ ] Is clustering cost proportional to the query-time savings?

---

## Summary Cheat Sheet

```
┌─────────────────────────────────────────────────────────┐
│           Clustering Key Selection — Quick Ref          │
├──────────────────┬──────────────────────────────────────┤
│ Good candidates  │ Date/timestamp range filters          │
│                  │ Low-medium cardinality equality keys  │
│                  │ Columns in JOIN predicates            │
├──────────────────┼──────────────────────────────────────┤
│ Avoid            │ Very high cardinality (>10M distinct) │
│                  │ Very low cardinality (<10 distinct)   │
│                  │ Columns never used in WHERE/JOIN      │
├──────────────────┼──────────────────────────────────────┤
│ Compound key     │ Add 2nd key only when equality filter │
│ rule             │ on 2nd column appears in >30% queries │
│                  │ and cost increase is justified        │
├──────────────────┼──────────────────────────────────────┤
│ Target metrics   │ average_depth < 1.5                  │
│                  │ Partitions scanned < 20% of total     │
│                  │ Query speedup > 3×                    │
└──────────────────┴──────────────────────────────────────┘
```

---

## References

- Snowflake Documentation: [Clustering Keys & Clustered Tables](https://docs.snowflake.com/en/user-guide/tables-clustering-keys)
- Snowflake Documentation: [SYSTEM$CLUSTERING_INFORMATION](https://docs.snowflake.com/en/sql-reference/functions/system_clustering_information)
- Snowflake Documentation: [SYSTEM$ESTIMATE_AUTOMATIC_CLUSTERING_CREDITS](https://docs.snowflake.com/en/sql-reference/functions/system_estimate_automatic_clustering_credits)
- Snowflake Documentation: [Automatic Clustering](https://docs.snowflake.com/en/user-guide/tables-auto-reclustering)
