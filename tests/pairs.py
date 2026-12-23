"""Query changes written for this tool. Expected answers were worked out by hand from the restore rules, not by a run.

Each entry: name -> (old, new, strict verdict, verdict with allow-non-restored-state, text the report must contain).
S = SAFE, R = FLINK_WILL_REFUSE, W = SILENTLY_WRONG, C = CANNOT_TELL
"""
import re

S, R, W, C = "SAFE", "FLINK_WILL_REFUSE", "SILENTLY_WRONG", "CANNOT_TELL"

TABLES = {
    "trips": "trip_id BIGINT, driver STRING, rider STRING, fare BIGINT, tip BIGINT, km DOUBLE, state STRING, "
             "ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '10' SECOND",
    "drivers": "driver STRING, city STRING, home STRING, rating INT",
    "refunds": "trip_id BIGINT, driver STRING, fare BIGINT",
    "driver_pay": "driver STRING, amount BIGINT, PRIMARY KEY (driver) NOT ENFORCED",
    "driver_pay2": "driver STRING, amount BIGINT, n BIGINT, PRIMARY KEY (driver) NOT ENFORCED",
    "log": "trip_id BIGINT, who STRING, v BIGINT",
    "city_log": "trip_id BIGINT, city STRING",
    "hourly": "driver STRING, w TIMESTAMP(3), amount BIGINT",
    "latest": "trip_id BIGINT, driver STRING, state STRING, PRIMARY KEY (trip_id) NOT ENFORCED",
    "by_city": "city STRING, amount BIGINT, PRIMARY KEY (city) NOT ENFORCED",
    "raw_pay": "driver STRING, amount BIGINT",
}


def ddl(query, changes):
    used = [t for t in TABLES if re.search(rf"\b{t}\b", query)]
    return "".join(f"CREATE TABLE {t} ({changes.get(t, TABLES[t])}) WITH (${{{t}}});\n" for t in used)


def sql(*inserts, **changes):
    body = ";\n".join(inserts) + ";"
    if len(inserts) > 1:
        body = f"EXECUTE STATEMENT SET\nBEGIN\n{body}\nEND;"
    return ddl(body, changes) + body


PAY = "INSERT INTO driver_pay SELECT driver, SUM(fare) FROM trips WHERE state = 'DONE' GROUP BY driver"
PAY2 = "INSERT INTO driver_pay2 SELECT driver, SUM(fare), SUM(tip) FROM trips GROUP BY driver"
PASS = "INSERT INTO log SELECT trip_id, driver, fare FROM trips WHERE fare > 10"
JOIN = "INSERT INTO city_log SELECT t.trip_id, d.city FROM trips t JOIN drivers d ON t.driver = d.driver"
TOP = ("INSERT INTO log SELECT trip_id, driver, fare FROM (SELECT *, ROW_NUMBER() OVER "
       "(PARTITION BY driver ORDER BY fare DESC) AS rn FROM trips) WHERE rn <= 3")
LAST = ("INSERT INTO latest SELECT trip_id, driver, state FROM (SELECT *, ROW_NUMBER() OVER "
        "(PARTITION BY trip_id ORDER BY ts DESC) AS rn FROM trips) WHERE rn = 1")
HOUR = ("INSERT INTO hourly SELECT driver, window_start, SUM(fare) FROM TABLE(TUMBLE(TABLE trips, DESCRIPTOR(ts), "
        "INTERVAL '1' HOUR)) GROUP BY driver, window_start, window_end")
OVER = ("INSERT INTO log SELECT trip_id, driver, SUM(fare) OVER (PARTITION BY driver ORDER BY ts "
        "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) FROM trips")
NEAR = ("INSERT INTO log SELECT a.trip_id, a.driver, b.fare FROM trips a JOIN trips b ON a.driver = b.rider "
        "AND b.ts BETWEEN a.ts - INTERVAL '1' HOUR AND a.ts + INTERVAL '1' HOUR")
CITY = ("INSERT INTO by_city SELECT d.city, SUM(t.fare) FROM trips t JOIN drivers d ON t.driver = d.driver GROUP BY d.city")
NOPK = "INSERT INTO raw_pay SELECT driver, SUM(fare) FROM trips GROUP BY driver"
HAVING = "INSERT INTO driver_pay SELECT driver, SUM(fare) FROM trips GROUP BY driver HAVING SUM(fare) > 100"

T = TABLES
PAIRS = {
    # ---- nothing that matters changed
    "same_query": (sql(PAY), sql(PAY), S, S, ""),
    "alias_and_format": (sql(PAY), sql("INSERT INTO driver_pay\nSELECT x.driver AS d, SUM(x.fare) AS s -- pay\nFROM trips x "
                                       "WHERE 'DONE' = x.state GROUP BY x.driver"), S, S, ""),
    "and_order": (sql(PAY.replace("state = 'DONE'", "state = 'DONE' AND fare > 5 AND km < 100")),
                  sql(PAY.replace("state = 'DONE'", "km < 100 AND 5 < fare AND state = 'DONE'")), S, S, ""),
    "unused_source_column": (sql(PAY), sql(PAY, trips=T["trips"].replace("km DOUBLE", "km DOUBLE, car STRING")), S, S, ""),
    "count_star_and_not_null": (
        sql("INSERT INTO driver_pay SELECT driver, COUNT(*) FROM trips GROUP BY driver"),
        sql("INSERT INTO driver_pay SELECT driver, COUNT(1) FROM trips GROUP BY driver"), S, S, ""),
    "cte_instead_of_subquery": (sql(TOP), sql(
        "INSERT INTO log WITH r AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY driver ORDER BY fare DESC) AS n FROM trips) "
        "SELECT trip_id, driver, fare FROM r WHERE n <= 3"), S, S, ""),
    # ---- changes around the state
    "stateless_filter": (sql(PASS), sql(PASS.replace("> 10", "> 50")), S, S, "new rows only"),
    "stateless_formula": (sql(PASS), sql(PASS.replace("driver, fare FROM", "driver, fare + tip FROM")), S, S, "keep the old value"),
    "formula_after_sum": (sql(PAY.replace("SUM(fare)", "SUM(fare) * 2")), sql(PAY.replace("SUM(fare)", "SUM(fare) * 3")), S, S,
                          "until their key changes again"),
    "formula_after_sum_no_key": (sql(NOPK.replace("SUM(fare)", "SUM(fare) * 2")), sql(NOPK.replace("SUM(fare)", "SUM(fare) * 3")), W, W,
                                 "no primary key"),
    "having_changed": (sql(HAVING), sql(HAVING.replace("> 100", "> 500")), W, W, "stay in the table"),
    "join_formula_after": (sql(JOIN.replace("d.city", "UPPER(d.city)")), sql(JOIN.replace("d.city", "LOWER(d.city)")), S, S, ""),
    # ---- the state means something else
    "sum_to_max": (sql(PAY), sql(PAY.replace("SUM(", "MAX(")), W, W, "MAX(trips.fare)"),
    "other_column_summed": (sql(PAY), sql(PAY.replace("SUM(fare)", "SUM(tip)")), W, W, "SUM(trips.tip)"),
    "sums_swapped": (sql(PAY2), sql(PAY2.replace("SUM(fare), SUM(tip)", "SUM(tip), SUM(fare)")), W, W, "value 1"),
    "filter_changed": (sql(PAY), sql(PAY.replace("'DONE'", "'PAID'")), W, W, "filter changed"),
    "case_inside_sum": (
        sql(PAY.replace("SUM(fare)", "SUM(CASE WHEN km > 1 THEN fare ELSE 0 END)")),
        sql(PAY.replace("SUM(fare)", "SUM(CASE WHEN km > 2 THEN fare ELSE 0 END)")), W, W, "computes"),
    "group_key_changed": (
        sql(PAY), sql(PAY.replace("SELECT driver", "SELECT rider").replace("BY driver", "BY rider")), W, W, "trips.rider"),
    "agg_filter_clause": (
        sql(PAY.replace("SUM(fare)", "SUM(fare) FILTER (WHERE km > 3)")),
        sql(PAY.replace("SUM(fare)", "SUM(fare) FILTER (WHERE km > 8)")), W, W, "FILTER"),
    "join_same_type_column": (sql(JOIN), sql(JOIN.replace("d.city", "d.home")), W, W, "drivers.home"),
    "join_key_changed": (sql(JOIN), sql(JOIN.replace("t.driver =", "t.rider =")), W, W, "trips.rider"),
    "left_to_anti_like": (
        sql("INSERT INTO log SELECT trip_id, driver, fare FROM trips WHERE driver IN (SELECT driver FROM drivers)"),
        sql("INSERT INTO log SELECT trip_id, driver, fare FROM trips t WHERE NOT EXISTS (SELECT 1 FROM drivers d WHERE d.driver = t.driver)"),
        W, W, "join type"),
    "top3_to_top5": (sql(TOP), sql(TOP.replace("<= 3", "<= 5")), W, W, "never stored"),
    "top_order_flipped": (sql(TOP), sql(TOP.replace("DESC", "ASC")), W, W, "ordered by"),
    "keep_first_not_last": (sql(LAST), sql(LAST.replace("DESC", "ASC")), W, W, "first row"),
    "window_1h_to_2h": (sql(HOUR), sql(HOUR.replace("'1' HOUR", "'2' HOUR")), W, W, "PT2H"),
    "over_frame_wider": (sql(OVER), sql(OVER.replace("4 PREC", "9 PREC")), W, W, "9 PRECEDING"),
    "interval_wider": (sql(NEAR), sql(NEAR.replace("- INTERVAL '1'", "- INTERVAL '3'")), W, W, "time bounds"),
    "interval_narrower": (sql(NEAR), sql(NEAR.replace("'1' HOUR", "'30' MINUTE")), S, S, "narrower"),
    "sources_swapped": (
        sql("INSERT INTO log SELECT trip_id, driver, fare FROM refunds"),
        sql("INSERT INTO log SELECT trip_id, driver, fare FROM trips", trips="trip_id BIGINT, driver STRING, fare BIGINT"),
        W, W, "read position of refunds"),
    "watermark_delay": (sql(HOUR), sql(HOUR, trips=T["trips"].replace("'10' SECOND", "'1' MINUTE")), W, W, "late"),
    "source_filter_above_join": (
        sql(CITY.replace(" GROUP", " WHERE d.rating > 2 GROUP")), sql(CITY.replace(" GROUP", " WHERE d.rating > 4 GROUP")),
        W, W, "filter changed"),
    # ---- Flink refuses
    "aggregate_added": (sql(PAY.replace("SUM(fare)", "SUM(fare) * 1")), sql(PAY.replace("SUM(fare)", "SUM(fare) + COUNT(*)")), R, R, "layout"),
    "join_column_added": (sql(JOIN), sql(JOIN.replace("d.city", "CONCAT(d.city, d.home)")), R, R, "right-records"),
    "inner_to_left": (sql(JOIN), sql(JOIN.replace("t JOIN", "t LEFT JOIN")), R, R, ""),
    "aggregate_removed": (sql(PAY), sql("INSERT INTO log SELECT trip_id, driver, fare FROM trips WHERE state = 'DONE'"), R, W, "new output table"),
    "join_added": (sql("INSERT INTO by_city SELECT driver, SUM(fare) FROM trips GROUP BY driver"), sql(CITY), R, W, ""),
    "second_sink_added": (sql(PAY), sql(PAY, PASS), R, S, "no operator of the new job"),
    "union_branch_added": (
        sql(PAY), sql("INSERT INTO driver_pay SELECT driver, SUM(fare) FROM (SELECT driver, fare FROM trips WHERE state = 'DONE' "
                      "UNION ALL SELECT driver, fare FROM refunds) GROUP BY driver"), R, W, "starts empty"),
}

# ---- second batch: more operator kinds, rewrites that must stay quiet, several statements
T2 = dict(TABLES)
TABLES.update({
    "refund_log": "trip_id BIGINT, driver STRING, fare BIGINT",
    "pay_v2": TABLES["driver_pay"],
    "sizes": "n BIGINT, drivers BIGINT, PRIMARY KEY (n) NOT ENFORCED",
    "one_number": "total BIGINT",
    "pairs_seen": "a STRING, b STRING",
})
REF = "INSERT INTO refund_log SELECT trip_id, driver, fare FROM refunds WHERE fare > 1"
SIZES = "INSERT INTO sizes SELECT n, COUNT(*) FROM (SELECT driver, COUNT(*) AS n FROM trips GROUP BY driver) GROUP BY n"
LEFT = "INSERT INTO city_log SELECT t.trip_id, d.city FROM trips t LEFT JOIN drivers d ON t.driver = d.driver AND t.fare > d.rating"
HOP = ("INSERT INTO hourly SELECT driver, window_start, SUM(fare) FROM TABLE(HOP(TABLE trips, DESCRIPTOR(ts), INTERVAL '10' MINUTE, "
       "INTERVAL '1' HOUR)) GROUP BY driver, window_start, window_end")
MAT = "INSERT INTO by_city SELECT d.city, SUM(t.fare) FROM trips t JOIN drivers d ON t.driver = d.driver GROUP BY d.city, d.home"
MATCH = ("INSERT INTO pairs_seen SELECT x, y FROM trips MATCH_RECOGNIZE (PARTITION BY driver ORDER BY ts MEASURES A.rider AS x, "
         "B.rider AS y AFTER MATCH SKIP PAST LAST ROW PATTERN (A B) WITHIN INTERVAL '10' MINUTE DEFINE A AS A.fare > 10, B AS B.fare > 20)")
CDC = ("CREATE TABLE accounts (id BIGINT, owner STRING, balance BIGINT, PRIMARY KEY (id) NOT ENFORCED) WITH ('connector' = 'filesystem', "
       "'path' = 'file:///C:/data/accounts', 'format' = 'debezium-json');\nCREATE TABLE rich (id BIGINT, owner STRING, balance BIGINT, "
       "PRIMARY KEY (id) NOT ENFORCED) WITH ('connector' = 'capture', 'dir' = 'not-written');\n"
       "SET 'table.exec.source.cdc-events-duplicate' = 'true';\n"
       "INSERT INTO rich SELECT id, owner, balance FROM accounts WHERE balance > 100;")
MINI = "SET 'table.exec.mini-batch.enabled' = 'true';\nSET 'table.exec.mini-batch.allow-latency' = '1 s';\nSET 'table.exec.mini-batch.size' = '100';\n"
UDF = "CREATE TEMPORARY FUNCTION tidy AS 'chk.ExampleFunctions$Tidy';\nCREATE TEMPORARY FUNCTION tidy2 AS 'chk.ExampleFunctions$Tidy2';\n"
KAFKAISH = ("CREATE TABLE clicks (who STRING, n BIGINT) WITH ('connector' = 'datagen', 'rows-per-second' = '1');\n"
            "CREATE TABLE sums (who STRING, n BIGINT, PRIMARY KEY (who) NOT ENFORCED) WITH ('connector' = 'blackhole');\n"
            "INSERT INTO sums SELECT who, SUM(n) FROM clicks GROUP BY who;")

PAIRS.update({
    "between_or_two_comparisons": (sql(PAY.replace("state = 'DONE'", "fare BETWEEN 5 AND 9")), sql(PAY.replace("state = 'DONE'", "fare <= 9 AND fare >= 5")), S, S, ""),
    "in_list_or_or": (sql(PAY.replace("state = 'DONE'", "state IN ('A', 'B')")), sql(PAY.replace("state = 'DONE'", "state = 'B' OR state = 'A'")), S, S, ""),
    "above_10_or_from_11": (sql(PAY.replace("state = 'DONE'", "fare > 10")), sql(PAY.replace("state = 'DONE'", "fare >= 11")), S, S, ""),
    "extra_output_column": (sql(PASS), sql(PASS.replace("driver, fare FROM", "driver, fare, tip FROM"), log=TABLES["log"] + ", tip BIGINT"), S, S, "not written"),
    "adding_zero": (sql(PAY), sql(PAY.replace("SUM(fare)", "SUM(fare) + 0")), S, S, ""),
    "independent_pipeline_added": (sql(PASS), sql(PASS, REF), S, S, ""),
    "independent_pipeline_added_to_sum": (sql(PAY), sql(PAY, REF), R, W, "starts empty"),
    "statements_reordered": (sql(PAY, REF), sql(REF, PAY), R, W, "read position"),
    "same_statements": (sql(PAY, REF), sql(PAY, REF), S, S, ""),
    "inner_count_to_sum": (sql(SIZES), sql(SIZES.replace("COUNT(*) AS n", "SUM(fare) AS n")), R, R, "key was [BIGINT NOT NULL]"),
    "inner_count_changed": (sql(SIZES), sql(SIZES.replace("COUNT(*) AS n", "COUNT(rider) AS n")), W, W, "COUNT(trips.rider)"),
    "count_star_to_count_column": (sql(PAY.replace("SUM(fare)", "COUNT(*)")), sql(PAY.replace("SUM(fare)", "COUNT(rider)")), W, W, "COUNT(trips.rider)"),
    "left_join_condition_new_column": (sql(LEFT), sql(LEFT.replace("t.fare >", "t.tip >").replace("t.trip_id,", "t.trip_id + t.fare + t.tip,")), R, R, "left-records"),
    "left_join_condition_constant": (sql(LEFT), sql(LEFT.replace("> d.rating", "> d.rating + 1")), W, W, "match counts"),
    "distinct_pair_changed": (sql("INSERT INTO pairs_seen SELECT DISTINCT driver, rider FROM trips"),
                              sql("INSERT INTO pairs_seen SELECT DISTINCT driver, state FROM trips"), W, W, "grouped by"),
    "total_sum_to_max": (sql("INSERT INTO one_number SELECT SUM(fare) FROM trips"), sql("INSERT INTO one_number SELECT MAX(fare) FROM trips"), W, W, "MAX"),
    "hop_longer": (sql(HOP), sql(HOP.replace("INTERVAL '1' HOUR", "INTERVAL '2' HOUR")), W, W, "PT2H"),
    "hop_same": (sql(HOP), sql(HOP.replace("SUM(fare)", "SUM(fare)")), S, S, ""),
    "formula_before_sink_buffer": (sql(MAT.replace("SUM(t.fare)", "SUM(t.fare) * 2")), sql(MAT.replace("SUM(t.fare)", "SUM(t.fare) * 3")), W, W, "SinkMaterializer"),
    "output_table_renamed": (sql(PAY), sql(PAY.replace("driver_pay", "pay_v2")), W, W, "new output table"),
    "pattern_condition": (sql(MATCH), sql(MATCH.replace("B.fare > 20", "B.fare > 30")), W, W, ""),
    "pattern_same": (sql(MATCH), sql(MATCH), S, S, ""),
    "cdc_filter": (CDC, CDC.replace("> 100", "> 200"), W, W, "filter changed"),
    "cdc_same": (CDC, CDC, S, S, ""),
    "mini_batch_same": (MINI + sql(PAY), MINI + sql(PAY), S, S, ""),
    "mini_batch_sum_to_max": (MINI + sql(PAY), MINI + sql(PAY.replace("SUM(", "MAX(")), W, W, "MAX"),
    "udf_same": (UDF + sql(PAY.replace("SUM(fare)", "SUM(tidy(fare))")), UDF + sql(PAY.replace("SUM(fare)", "SUM(tidy(fare))")), S, S, "code is not compared"),
    "udf_other": (UDF + sql(PAY.replace("SUM(fare)", "SUM(tidy(fare))")), UDF + sql(PAY.replace("SUM(fare)", "SUM(tidy2(fare))")), W, W, "tidy2"),
    "other_connector_same": (KAFKAISH, KAFKAISH, S, S, ""),
    "broken_sql": (sql(PAY), sql(PAY.replace("SUM(fare)", "SUM(fair)")), C, C, "could not plan"),
})

# ---- third batch
TABLES.update({"tagged": "id BIGINT, tags ARRAY<STRING>, note STRING", "tag_log": "id BIGINT, tag STRING",
               "rates": "city STRING, rate BIGINT, since TIMESTAMP(3), WATERMARK FOR since AS since, PRIMARY KEY (city) NOT ENFORCED",
               "sales": "city STRING, amount BIGINT, ts TIMESTAMP(3), WATERMARK FOR ts AS ts",
               "money": "city STRING, amount BIGINT", "bonuses": TABLES["refunds"]})
UNION = ("INSERT INTO raw_pay SELECT driver, SUM(fare) FROM (SELECT driver, fare FROM refunds UNION ALL "
         "SELECT driver, rating FROM drivers) GROUP BY driver")
UNION_SWAPPED = ("INSERT INTO raw_pay SELECT driver, SUM(fare) FROM (SELECT driver, CAST(rating AS BIGINT) AS fare FROM drivers UNION ALL "
                 "SELECT driver, fare FROM refunds) GROUP BY driver")
UNNEST = "INSERT INTO tag_log SELECT id, tag FROM tagged CROSS JOIN UNNEST(tags) AS x (tag) WHERE note = 'a'"
TEMPORAL = ("INSERT INTO money SELECT s.city, s.amount * r.rate FROM sales s JOIN rates FOR SYSTEM_TIME AS OF s.ts AS r ON s.city = r.city")
SPLIT = MINI + "SET 'table.optimizer.distinct-agg.split.enabled' = 'true';\n"
UNIQUE = "INSERT INTO driver_pay SELECT driver, COUNT(DISTINCT rider) FROM trips GROUP BY driver"
SETS = "INSERT INTO pairs_seen SELECT driver, CAST(COUNT(*) AS STRING) FROM trips GROUP BY GROUPING SETS ((driver), (driver, state))"
VIEW = "CREATE VIEW done AS SELECT driver, fare FROM trips WHERE state = 'DONE';\n"

PAIRS.update({
    "union_order": (sql(UNION.replace("driver, rating", "driver, CAST(rating AS BIGINT)")), sql(UNION_SWAPPED), R, W, ""),
    "union_order_same_shape": (sql(UNION.replace("driver, rating FROM drivers", "driver, fare FROM bonuses")),
                               sql(UNION.replace("driver, fare FROM refunds", "driver, fare FROM bonuses").replace("driver, rating FROM drivers", "driver, fare FROM refunds")),
                               W, W, "read position"),
    "unnest_filter": (sql(UNNEST), sql(UNNEST.replace("'a'", "'b'")), S, S, "new rows only"),
    "temporal_same_other_output": (sql(TEMPORAL), sql(TEMPORAL.replace("s.amount * r.rate", "s.amount * r.rate + 1")), S, S, ""),
    "temporal_other_key": (sql(TEMPORAL), sql(TEMPORAL.replace("s.ts AS r", "s.ts AS r").replace("SELECT s.city, s.amount * r.rate", "SELECT s.city, s.amount")), R, R, "layout"),
    "split_distinct_same": (SPLIT + sql(UNIQUE), SPLIT + sql(UNIQUE), S, S, ""),
    "split_distinct_other_column": (SPLIT + sql(UNIQUE), SPLIT + sql(UNIQUE.replace("rider", "state")), W, W, "trips.state"),
    "distinct_same": (sql(UNIQUE), sql(UNIQUE), S, S, ""),
    "distinct_other_column": (sql(UNIQUE), sql(UNIQUE.replace("rider", "state")), W, W, "trips.state"),
    "distinct_dropped": (sql(UNIQUE), sql(UNIQUE.replace("DISTINCT ", "")), R, R, "accState"),
    "grouping_sets_changed": (sql(SETS), sql(SETS.replace("(driver, state)", "(driver, rider)")), W, W, "rider"),
    "same_through_view": (sql(PAY), "CREATE TABLE x (a INT) WITH ('connector' = 'blackhole');\n" + sql(PAY).replace("INSERT INTO", VIEW + "INSERT INTO").replace(
        "FROM trips WHERE state = 'DONE' GROUP", "FROM done GROUP"), S, S, ""),
    "ttl_hint_added": (sql(JOIN), sql(JOIN.replace("SELECT t.", "SELECT /*+ STATE_TTL('t' = '1d', 'd' = '1d') */ t.")), S, S, "TTL"),
    "output_key_changed": (sql(NOPK.replace("raw_pay", "driver_pay2").replace("SUM(fare)", "SUM(fare), COUNT(*)")),
                           sql(NOPK.replace("raw_pay", "driver_pay2").replace("SUM(fare)", "SUM(fare), COUNT(*)"),
                               driver_pay2="driver STRING, amount BIGINT, n BIGINT, PRIMARY KEY (driver, amount) NOT ENFORCED"), W, W, "primary key was"),
    "time_zone_setting": (sql(HOUR), "SET 'table.local-time-zone' = 'Asia/Tokyo';\n" + sql(HOUR), C, C, "time-zone"),
    "column_renamed_in_ddl": (sql(PAY), sql(PAY.replace("fare", "price"), trips=TABLES["trips"].replace("fare", "price")), "CANNOT_TELL", "CANNOT_TELL", "--renamed trips.fare=price"),  # v1 said SILENTLY_WRONG
    "aggregate_two_of_three_same": (sql(PAY2), sql(PAY2.replace("SUM(tip)", "MIN(tip)")), W, W, "value 2"),
})

FILES = ("CREATE TABLE c (who STRING, n BIGINT) WITH ('connector' = 'datagen', 'rows-per-second' = '1');\n"
         "CREATE TABLE f (who STRING, n BIGINT) WITH ('connector' = 'filesystem', 'path' = 'file:///C:/data/a', 'format' = 'json');\n"
         "INSERT INTO f SELECT who, n FROM c;")
PAIRS.update({
    "pattern_other_output": (sql(MATCH), sql(MATCH.replace("A.rider AS x", "A.state AS x")), S, S, "FINAL(A.trips.state)"),
    "file_sink_same": (FILES, FILES, S, S, ""),
    "file_sink_other_folder": (FILES, FILES.replace("data/a", "data/b"), W, W, "pending writes"),
})

# ---- harmless rewrites: the tool must stay quiet
DONE = "state = 'DONE'"


def pay(a, b):
    return sql(PAY.replace(*a)), sql(PAY.replace(*b))


REWRITES = {
    "if_or_case": pay(("SUM(fare)", "SUM(CASE WHEN km > 1 THEN fare ELSE 0 END)"), ("SUM(fare)", "SUM(IF(km > 1, fare, 0))")),
    "factor_order": pay(("SUM(fare)", "SUM(fare * 2)"), ("SUM(fare)", "SUM(2 * fare)")),
    "coalesce_or_ifnull": pay(("SUM(fare)", "SUM(COALESCE(fare, 0))"), ("SUM(fare)", "SUM(IFNULL(fare, 0))")),
    "not_equal": pay((DONE, "NOT (state = 'X')"), (DONE, "state <> 'X'")),
    "not_below": pay((DONE, "NOT (fare <= 10)"), (DONE, "fare > 10")),
    "cast_literal": pay((DONE, "fare > 10"), (DONE, "fare > CAST(10 AS BIGINT)")),
    "decimal_zeros": pay((DONE, "km > 1.5"), (DONE, "km > 1.50")),
    "redundant_condition": pay((DONE, "fare > 10"), (DONE, "fare > 10 AND fare > 5")),
    "subquery_around_source": pay(("FROM trips WHERE", "FROM (SELECT driver, fare, state FROM trips) WHERE"), ("", "")),
    "distinct_or_group": (sql("INSERT INTO pairs_seen SELECT DISTINCT driver, rider FROM trips"),
                          sql("INSERT INTO pairs_seen SELECT driver, rider FROM trips GROUP BY driver, rider")),
    "in_or_exists": (sql("INSERT INTO log SELECT trip_id, driver, fare FROM trips WHERE driver IN (SELECT driver FROM drivers)"),
                     sql("INSERT INTO log SELECT trip_id, driver, fare FROM trips t WHERE EXISTS (SELECT 1 FROM drivers d WHERE d.driver = t.driver)")),
    "having_or_where_on_key": (sql("INSERT INTO driver_pay SELECT driver, SUM(fare) FROM trips GROUP BY driver HAVING driver <> 'x'"),
                               sql("INSERT INTO driver_pay SELECT driver, SUM(fare) FROM trips WHERE driver <> 'x' GROUP BY driver")),
    "comma_join": (sql(JOIN), sql("INSERT INTO city_log SELECT t.trip_id, d.city FROM trips t, drivers d WHERE t.driver = d.driver")),
    "hour_or_60_minutes": (sql(HOUR), sql(HOUR.replace("INTERVAL '1' HOUR", "INTERVAL '60' MINUTE"))),
}
PAIRS.update({"rewrite_" + k: v + (S, S, "") for k, v in REWRITES.items()})

# Harmless rewrites that the tool still reports. Kept here so that the false alarms stay visible.
PAIRS.update({
    "false_alarm_case_or_filter": pay(("SUM(fare)", "SUM(CASE WHEN km > 1 THEN fare END)"), ("SUM(fare)", "SUM(fare) FILTER (WHERE km > 1)")) + (W, W, ""),
    "false_alarm_like_or_equal": pay((DONE, "state LIKE 'DONE'"), (DONE, DONE)) + (W, W, ""),
    # Not a false alarm, although it looks harmless: the columns of the stored rows really change places.
    "join_subquery_columns_reordered": (sql(JOIN), sql(JOIN.replace("JOIN drivers d", "JOIN (SELECT city, driver FROM drivers) d")), W, W, "column 1 was"),
})
