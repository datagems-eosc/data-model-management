import asyncio
from pathlib import Path
import re

import duckdb
import httpx
import pytest
from fastapi.testclient import TestClient
from structlog.testing import capture_logs

import dmm_api.resources.security as security
from dmm_api.main import app
from dmm_api.resources import dataset

DATASET_ID = "8930240b-a0e8-46e7-ace8-aab2b42fcc01"


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT a FROM t WHERE b > 1",
        "WITH s AS (SELECT 1 AS a) SELECT a FROM s",
        "SELECT 1 UNION SELECT 2",
    ],
)
def test_a_single_query_runs(sql):
    dataset._require_one_query(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "COPY (SELECT 1) TO 'x.csv'",
        "ATTACH 'x.db'",
        "SELECT 1; SELECT 2",
        "PRAGMA version",
        "INSTALL httpfs",
        "LOAD httpfs",
        "SET enable_external_access = true",
        "SELECT FROM WHERE",
    ],
)
def test_anything_but_a_single_query_is_refused(sql):
    with pytest.raises(ValueError):
        dataset._require_one_query(sql)


def test_a_csv_url_maps_to_the_dataset_mount():
    assert dataset._dataset_csv_path("s3://dataset/d1/x.csv") == "/s3/dataset/d1/x.csv"
    assert (
        dataset._dataset_csv_path("s3://dataset/d1/it's.csv")
        == "/s3/dataset/d1/it''s.csv"
    )


def test_a_mounted_csv_path_maps_to_itself():
    assert dataset._dataset_csv_path("/s3/dataset/d1/x.csv") == "/s3/dataset/d1/x.csv"
    assert (
        dataset._dataset_csv_path("/s3/dataset/d1/it's.csv")
        == "/s3/dataset/d1/it''s.csv"
    )


@pytest.mark.parametrize(
    "url",
    [
        "/tmp/x.csv",
        "s3://dataset/../scratchpad/x.csv",
        "s3://dataset/d1/../../x.csv",
        "s3://other-bucket/x.csv",
        "https://example.org/x.csv",
        "",
        "/s3/dataset/../scratchpad/x.csv",
        "/s3/dataset/d1/../../x.csv",
        "/s3/dataset_staging/d1/x.csv",
        "/s3/scratchpad/x.csv",
    ],
)
def test_any_other_csv_url_is_refused(url):
    with pytest.raises(ValueError):
        dataset._dataset_csv_path(url)


@pytest.mark.parametrize("name", ["zoo", "Zoo_2024", "_x"])
def test_a_database_name_is_accepted(name):
    assert dataset._postgres_db_name(name) == name


@pytest.mark.parametrize(
    "name", [None, 42, "", "zoo db", "zoo-db", "a.b", "x' AS y (TYPE postgres); COPY"]
)
def test_any_other_database_name_is_refused(name):
    with pytest.raises(dataset._QueryRefused):
        dataset._postgres_db_name(name)


@pytest.fixture
def mount(tmp_path, monkeypatch):
    (tmp_path / "dataset" / "d1").mkdir(parents=True)
    (tmp_path / "dataset" / "d1" / "x.csv").write_text("a,b\n1,2\n")
    (tmp_path / "outside.csv").write_text("secret\n42\n")
    monkeypatch.setattr(dataset, "DATASET_MOUNT", f"{tmp_path}/dataset/")
    return tmp_path


def test_a_restricted_connection_reads_only_the_datasets(mount):
    con = duckdb.connect(database=":memory:", config=dataset.DUCKDB_CONFIG)
    dataset._restrict_to_datasets(con)
    con.sql(f"CREATE VIEW v AS SELECT * FROM read_csv_auto('{mount}/dataset/d1/x.csv')")

    assert con.sql("SELECT * FROM v").fetchall() == [(1, 2)]
    for sql in [
        f"SELECT * FROM read_csv_auto('{mount}/outside.csv')",
        f"SELECT * FROM read_text('{mount}/dataset/../outside.csv')",
    ]:
        with pytest.raises(duckdb.PermissionException):
            con.sql(sql).fetchall()
    with pytest.raises(duckdb.InvalidInputException):
        con.sql("SET enable_external_access = true")


def mixed_query(query, argname="arg1", content_url="s3://dataset/d1/x.csv"):
    return dataset.execute_query_mixed(
        {
            "query": query,
            "args_map": {argname: {"mimeType": "text/csv", "contentUrl": content_url}},
        }
    )


def test_a_mixed_query_reads_its_csv(mount):
    assert mixed_query("SELECT t.a, t.b FROM {{arg1}} as t").values.tolist() == [[1, 2]]


def test_a_mixed_query_reads_its_csv_by_its_mounted_path(mount):
    result = mixed_query(
        "SELECT t.a, t.b FROM {{arg1}} as t", content_url=f"{mount}/dataset/d1/x.csv"
    )

    assert result.values.tolist() == [[1, 2]]


def test_an_argument_name_never_reaches_sql(mount):
    argname = (
        f"x AS SELECT 1; COPY (SELECT 1) TO '{mount}/escaped.csv'; CREATE VIEW tail"
    )

    assert mixed_query("SELECT 1 AS a", argname)["a"].tolist() == [1]
    assert not (mount / "escaped.csv").exists()


def test_a_second_statement_is_refused(mount):
    with pytest.raises(Exception, match="single SELECT"):
        mixed_query("SELECT t.a FROM {{arg1}} as t; PRAGMA version")


@pytest.fixture
def named_select(mount):
    (mount / "dataset" / "d1" / "y.csv").write_text("a,selected\n1,x\n3,y\n")
    return "s3://dataset/d1/y.csv"


# Issue #75, item 1: the word "select" in a name or a string is not a second
# SELECT.
@pytest.mark.parametrize(
    ("query", "rows"),
    [
        ("SELECT t.selected FROM {{arg1}} AS t ORDER BY t.a", [["x"], ["y"]]),
        ("SELECT t.a FROM {{arg1}} AS t WHERE t.selected = 'y'", [[3]]),
        ("SELECT 'select' AS w FROM {{arg1}} AS t WHERE t.a = 1", [["select"]]),
    ],
)
def test_select_in_a_name_or_a_string_runs(named_select, query, rows):
    assert mixed_query(query, content_url=named_select).values.tolist() == rows


@pytest.mark.parametrize(
    ("query", "rows"),
    [
        (
            "SELECT t.a FROM {{arg1}} AS t "
            "WHERE t.a IN (SELECT t.a FROM {{arg1}} AS t WHERE t.a > 1)",
            [[3]],
        ),
        (
            "SELECT t.a FROM {{arg1}} AS t WHERE t.a < 3 "
            "UNION SELECT t.a FROM {{arg1}} AS t WHERE t.a > 1 ORDER BY a",
            [[1], [3]],
        ),
        (
            "WITH s AS (SELECT t.a FROM {{arg1}} AS t WHERE t.a = 1) "
            "SELECT s.a FROM s",
            [[1]],
        ),
        (
            "WITH csv_0 AS (SELECT 2 AS a) "
            "SELECT a FROM {{arg1}} UNION ALL SELECT a FROM csv_0 ORDER BY a",
            [[1], [2], [3]],
        ),
        (
            'WITH s AS (SELECT a FROM "{{arg1}}") SELECT a FROM s ORDER BY a',
            [[1], [3]],
        ),
        (
            "SELECT s.a FROM (SELECT t.a FROM {{arg1}} AS t WHERE t.a = 3) AS s",
            [[3]],
        ),
        (
            "SELECT t.a FROM {{arg1}} AS t WHERE EXISTS "
            "(SELECT 1 FROM {{arg1}} AS u WHERE u.a < t.a)",
            [[3]],
        ),
        (
            "SELECT t.a FROM {{arg1}} AS t WHERE t.a > "
            "(SELECT MIN(u.a) FROM {{arg1}} AS u WHERE u.a IN "
            "(SELECT v.a FROM {{arg1}} AS v))",
            [[3]],
        ),
    ],
)
def test_a_mixed_query_with_multiple_scopes_returns_the_correct_rows(
    named_select, query, rows
):
    assert mixed_query(query, content_url=named_select).values.tolist() == rows


SELF_JOIN = "SELECT x.a AS l, y.a AS r FROM {{arg1}} AS x CROSS JOIN {{arg1}} AS y"


# Both sides of a self-join read the same view: a filter on one side must not
# reach the other.
@pytest.mark.parametrize(
    ("query", "rows"),
    [
        (SELF_JOIN + " WHERE y.a = 3 ORDER BY l", [[1, 3], [3, 3]]),
        (SELF_JOIN + " WHERE x.a = 1 ORDER BY r", [[1, 1], [1, 3]]),
        (SELF_JOIN + " WHERE x.a = 1 AND y.a = 3", [[1, 3]]),
    ],
)
def test_a_self_join_keeps_the_rows_of_both_sides(named_select, query, rows):
    assert mixed_query(query, content_url=named_select).values.tolist() == rows


JOIN = "SELECT x.a, z.c FROM {{arg1}} AS x "


# A filter pushed into a view runs before the join. On the side an outer or
# anti join keeps, or on the side it fills with NULL, that changes the rows.
# The expected rows are what DuckDB returns for the same query on the files.
@pytest.mark.parametrize(
    ("query", "rows"),
    [
        (
            JOIN + "LEFT JOIN {{arg2}} AS z ON x.a = z.a AND x.a = 3 ORDER BY x.a",
            [[1, None], [3, None]],
        ),
        (
            JOIN + "LEFT JOIN {{arg2}} AS z ON x.a = z.a AND z.c = 'p' "
            "WHERE z.c IS NULL ORDER BY x.a",
            [[3, None]],
        ),
        (
            "SELECT z.a, x.selected FROM {{arg1}} AS x RIGHT JOIN {{arg2}} AS z "
            "ON x.a = z.a AND z.a = 1 ORDER BY z.a",
            [[1, "x"], [3, None]],
        ),
        (
            JOIN + "FULL JOIN {{arg2}} AS z ON x.a = z.a AND x.a = 1 "
            "ORDER BY x.a NULLS LAST",
            [[1, "p"], [3, None], [None, None]],
        ),
        (
            "SELECT x.a FROM {{arg1}} AS x ANTI JOIN {{arg2}} AS z "
            "ON x.a = z.a AND x.a = 3",
            [[1]],
        ),
        (
            "SELECT x.a FROM {{arg1}} AS x SEMI JOIN {{arg2}} AS z "
            "ON x.a = z.a AND x.a = 3",
            [[3]],
        ),
        (
            JOIN + "JOIN {{arg2}} AS z ON x.a = z.a WHERE x.a = 1 AND z.c = 'p'",
            [[1, "p"]],
        ),
    ],
)
def test_a_join_returns_the_rows_duckdb_returns(mount, named_select, query, rows):
    (mount / "dataset" / "d1" / "z.csv").write_text("a,c\n1,p\n3,\n")
    result = dataset.execute_query_mixed(
        {
            "query": query,
            "args_map": {
                "arg1": {"mimeType": "text/csv", "contentUrl": named_select},
                "arg2": {"mimeType": "text/csv", "contentUrl": "s3://dataset/d1/z.csv"},
            },
        }
    )

    # A NULL in a number column comes back as NA: compare it as None.
    assert result.astype(object).where(result.notna(), None).values.tolist() == rows


def test_an_asof_join_matches_the_nearest_row_before_the_filter(mount, named_select):
    # A filter pushed into the right side would remove the nearest row for
    # x.a = 3, which would then match z.a = 1 instead. The data holds no NULL:
    # DuckDB 1.3.1 skips a NULL when it picks the nearest row of a small table.
    (mount / "dataset" / "d1" / "z.csv").write_text("a,c\n1,p\n3,q\n")
    result = dataset.execute_query_mixed(
        {
            "query": JOIN + "ASOF JOIN {{arg2}} AS z ON x.a >= z.a WHERE z.c = 'p'",
            "args_map": {
                "arg1": {"mimeType": "text/csv", "contentUrl": named_select},
                "arg2": {"mimeType": "text/csv", "contentUrl": "s3://dataset/d1/z.csv"},
            },
        }
    )

    assert result.values.tolist() == [[1, "p"]]


# Issue #116: sqlglot's optimizer, which finds the filters to push into the
# views, refuses queries DuckDB runs. Such a query runs without pushing
# filters.
@pytest.mark.parametrize(
    ("query", "rows"),
    [
        ("SELECT a FROM {{arg1}} WHERE a > 1", [[3]]),
        ("SELECT * FROM {{arg1}} AS t WHERE t.a = 3", [[3, "y"]]),
    ],
)
def test_a_query_the_optimizer_refuses_returns_its_rows(named_select, query, rows):
    assert mixed_query(query, content_url=named_select).values.tolist() == rows


# A query over mixed sources is DuckDB SQL. A filter pushed into a source's
# view is written in that source's SQL: DuckDB's for a CSV file, PostgreSQL's
# for a table.
@pytest.mark.parametrize(
    "query",
    [
        "SELECT t.a FROM {{arg1}} AS t WHERE list_contains([3], t.a)",
        "SELECT t.a FROM {{arg1}} AS t WHERE t.a // 2 = 1",
    ],
)
def test_duckdb_syntax_in_a_filter_on_a_csv_runs(named_select, query):
    assert mixed_query(query, content_url=named_select).values.tolist() == [[3]]


def test_a_filter_pushed_to_postgresql_is_written_in_its_sql():
    args = {
        "arg1": {
            "mimeType": "text/sql",
            "contentUrl": "db.public.m",
            "dbConnection": {"name": "db"},
            "view_name": "pg_0",
            "alias": "p",
        }
    }
    dataset.write_views_minimal_extraction(
        'SELECT p."Temp" FROM pg_0 AS p '
        'WHERE list_contains([1, 2], p.a) AND p.a // 2 = 1 AND p."Temp" > 3',
        args,
    )

    pg_sql = (
        'SELECT * FROM db.public.m WHERE "Temp" > 3 AND DIV("a", 2) = 1 AND '
        'CASE WHEN "a" IS NULL THEN NULL '
        'ELSE COALESCE("a" = ANY(ARRAY[1, 2]), FALSE) END'
    )
    assert "'" + pg_sql.replace("'", "''") + "'" in args["arg1"]["view"]


# PostgreSQL's semantics decide a filter on one of its tables: text compares by
# the database's collation, where DuckDB compares bytes ('apple' < 'Banana' is
# true in PostgreSQL with en_US.utf8, false in DuckDB). A filter pushed to
# PostgreSQL leaves the query DuckDB runs; one pushed into a CSV file's view
# stays in both.
def test_postgresql_alone_applies_a_filter_pushed_to_it():
    args = {
        "arg1": {
            "mimeType": "text/sql",
            "contentUrl": "db.public.m",
            "dbConnection": {"name": "db"},
            "view_name": "pg_0",
            "alias": "p",
        },
        "arg2": {
            "mimeType": "text/csv",
            "contentUrl": "s3://dataset/d1/x.csv",
            "view_name": "csv_1",
            "alias": "c",
        },
    }
    _, query = dataset.write_views_minimal_extraction(
        "SELECT p.a, c.b FROM pg_0 AS p JOIN csv_1 AS c ON p.a = c.a AND c.b > 1 "
        "WHERE p.name < 'Banana'",
        args,
    )

    assert "WHERE \"name\" < ''Banana''" in args["arg1"]["view"]
    assert args["arg2"]["view"].endswith(' WHERE "b" > 1;')
    assert query == (
        'SELECT "p"."a" AS "a", "c"."b" AS "b" FROM "pg_0" AS "p" '
        'JOIN "csv_1" AS "c" ON "c"."a" = "p"."a" AND "c"."b" > 1 WHERE TRUE'
    )


@pytest.mark.parametrize("push_filters", [True, False])
def test_a_table_without_a_connection_node_is_read_from_its_content_url_database(
    push_filters,
):
    # The AP has no dbConnection when the table has no contained_in edge: the
    # database is then the first part of contentUrl, as when it is attached.
    args = {
        "arg1": {
            "mimeType": "text/sql",
            "contentUrl": "db.public.m",
            "dbConnection": None,
            "view_name": "pg_0",
            "alias": "p",
        }
    }
    dataset.write_views_minimal_extraction(
        "SELECT p.a FROM pg_0 AS p WHERE p.a > 1", args, push_filters=push_filters
    )

    assert re.search(r"postgres_query\(\s*'db',", args["arg1"]["view"])


def test_a_pushed_filter_keeps_a_string_that_looks_like_its_alias():
    args = {
        "arg1": {
            "mimeType": "text/sql",
            "contentUrl": "db.public.m",
            "dbConnection": {"name": "db"},
            "view_name": "pg_0",
            "alias": "p",
        },
        "arg2": {
            "mimeType": "text/csv",
            "contentUrl": "s3://dataset/d1/x.csv",
            "view_name": "csv_1",
            "alias": "c",
        },
    }
    dataset.write_views_minimal_extraction(
        "SELECT p.a FROM pg_0 AS p JOIN csv_1 AS c ON p.a = c.a "
        "WHERE p.s = 'a\"p\".b' AND c.s = 'a\"c\".b'",
        args,
    )

    assert "WHERE \"s\" = ''a\"p\".b'''" in args["arg1"]["view"]
    assert args["arg2"]["view"].endswith(' WHERE "s" = \'a"c".b\';')


@pytest.fixture
def client():
    yield TestClient(app)
    app.dependency_overrides.clear()


@pytest.fixture
def logged_in():
    app.dependency_overrides[security.require_app_scope] = lambda: {}


@pytest.fixture
def scratchpad(tmp_path, monkeypatch):
    monkeypatch.setenv("SCRATCHPAD_DIR", str(tmp_path / "scratchpad"))
    return tmp_path


def upload(client, dataset_id, file_name):
    return client.post(
        "/api/v1/data-workflow",
        data={"dataset_id": dataset_id, "file_name": file_name},
        files={"file": ("upload.csv", b"a,b\n1,2\n")},
    )


def test_data_workflow_needs_a_login(client, scratchpad):
    assert upload(client, DATASET_ID, "x.csv").status_code == 401
    assert list(scratchpad.iterdir()) == []


def test_data_workflow_writes_under_the_scratchpad(client, logged_in, scratchpad):
    response = upload(client, DATASET_ID, "x.csv")

    assert response.status_code == 200
    written = scratchpad / "scratchpad" / DATASET_ID / "x.csv"
    assert written.read_text() == "a,b\n1,2\n"


@pytest.mark.parametrize(
    "dataset_id, file_name",
    [
        ("../d1", "x.csv"),
        ("not-a-uuid", "x.csv"),
        (DATASET_ID, "../x.csv"),
        (DATASET_ID, "d2/x.csv"),
        (DATASET_ID, "/tmp/x.csv"),
        (DATASET_ID, ".."),
    ],
)
def test_data_workflow_refuses_a_path(
    client, logged_in, scratchpad, dataset_id, file_name
):
    assert upload(client, dataset_id, file_name).status_code == 400
    assert list(scratchpad.iterdir()) == []


QUERY_MIXED = (Path(__file__).parent / "query" / "query_mixed.json").read_text()
FILE_OBJECT_ID = "5f0c2a1e-7b3d-4c8e-9a6f-2d1b0e4c7a93"


def polyglot_query(client, monkeypatch, query, content_url):
    async def query_builder(ap_payload, token):
        return {
            "query": query,
            "software": "DuckDB Query Operator",
            "type": "mixed",
            "args_map": {
                "arg1": {
                    "id": FILE_OBJECT_ID,
                    "mimeType": "text/csv",
                    "contentUrl": content_url,
                    "name": content_url.rsplit("/", 1)[-1],
                }
            },
        }

    # MoMa would supply the query and its sources, and Grafeo record the run;
    # no test may reach them.
    monkeypatch.setattr(dataset, "extract_query_from_AP", query_builder)
    monkeypatch.setattr(dataset, "store_AP_in_grafeo", lambda ap: None)
    return client.post(
        "/api/v1/polyglot/query",
        content=QUERY_MIXED,
        headers={"Content-Type": "application/json", "Authorization": "Bearer t"},
    )


@pytest.mark.parametrize(
    "query, content_url, reason",
    [
        (
            "SELECT t.a FROM {{arg1}} as t",
            "/tmp/x.csv",
            "A CSV contentUrl must be a file under s3://dataset/",
        ),
        (
            "SELECT t.a FROM {{arg1}} as t; PRAGMA version",
            "s3://dataset/d1/x.csv",
            "Only a single SELECT query is supported for mixed sources.",
        ),
        (
            "SELECT t.a FROM {{arg1}} as t UNION SELECT t.b FROM {{arg1}} as t",
            "/tmp/x.csv",
            "A CSV contentUrl must be a file under s3://dataset/",
        ),
        (
            "SELECT t.a FROM {{arg1}} as t UNION SELECT t.b FROM {{arg1}} as t; "
            "SELECT 1",
            "s3://dataset/d1/x.csv",
            "Only a single SELECT query is supported for mixed sources.",
        ),
        (
            "SELECT FROM WHERE",
            "s3://dataset/d1/x.csv",
            "The SQL query has invalid syntax.",
        ),
        (
            "SELECT DATE '2024-01-01' * 2 FROM {{arg1}}",
            "s3://dataset/d1/x.csv",
            "The SQL query uses an unsupported operator or operand types "
            "that the operator does not accept.",
        ),
        (
            "SELECT lower(t.a) FROM {{arg1}} AS t",
            "s3://dataset/d1/x.csv",
            "The SQL query contains an unresolved name or incompatible types.",
        ),
        # Errors in a filter pushed into a view: DuckDB finds them when it
        # creates the view.
        (
            "SELECT t.a FROM {{arg1}} AS t WHERE t.nope = 1",
            "s3://dataset/d1/x.csv",
            "The SQL query contains an unresolved name or incompatible types.",
        ),
        (
            "SELECT t.a FROM {{arg1}} AS t WHERE lower(t.a) = 'x'",
            "s3://dataset/d1/x.csv",
            "The SQL query contains an unresolved name or incompatible types.",
        ),
        (
            "SELECT t.a FROM {{arg1}} AS t",
            "s3://dataset/d1/missing.csv",
            f"The file of argument arg1, FileObject {FILE_OBJECT_ID} (missing.csv), "
            "does not exist.",
        ),
    ],
)
def test_a_refused_mixed_query_answers_400_with_its_reason(
    client, logged_in, mount, monkeypatch, query, content_url, reason
):
    response = polyglot_query(client, monkeypatch, query, content_url)

    assert response.status_code == 400
    assert response.json()["code"] == "QUERY_REFUSED"
    assert response.json()["error"] == reason


def test_each_query_argument_carries_its_file_object_id(monkeypatch):
    async def properties(node_id, token):
        return {"encodingFormat": "text/csv", "contentUrl": "s3://dataset/d1/x.csv"}

    # MoMa would supply each node's properties; no test may reach it.
    monkeypatch.setattr(dataset, "get_node_properties", properties)
    ap = dataset.WrappedAPRequest.model_validate_json(QUERY_MIXED).ap
    query_builder = asyncio.run(dataset.extract_query_from_AP(ap, token="t"))

    assert {name: arg["id"] for name, arg in query_builder["args_map"].items()} == {
        "arg1": "796fd7f6-0e10-41f0-b524-4ea100b534a6",
        "arg2": "0a367485-14f2-449f-b76d-e76eecf247c5",
    }


def test_a_missing_csv_file_is_logged_with_where_it_was_looked_for(
    client, logged_in, mount, monkeypatch
):
    with capture_logs() as logs:
        polyglot_query(
            client,
            monkeypatch,
            "SELECT t.a FROM {{arg1}} AS t",
            "s3://dataset/d1/no.csv",
        )

    assert [
        {k: entry[k] for k in ("argument", "file_object_id", "path")}
        for entry in logs
        if entry["event"] == "CSV file not found"
    ] == [
        {
            "argument": "arg1",
            "file_object_id": FILE_OBJECT_ID,
            "path": f"{mount}/dataset/d1/no.csv",
        }
    ]


def test_a_csv_type_mismatch_reports_a_safe_reason(
    client, logged_in, named_select, monkeypatch
):
    response = polyglot_query(
        client,
        monkeypatch,
        "SELECT CAST(t.selected AS INTEGER) FROM {{arg1}} AS t",
        named_select,
    )

    assert response.status_code == 400
    assert response.json()["code"] == "QUERY_REFUSED"
    assert response.json()["error"] == (
        "A value in the query or CSV data cannot be converted to the required type."
    )


def test_polyglot_saves_results_for_a_mixed_query_with_multiple_scopes(
    client, logged_in, named_select, monkeypatch
):
    results = []

    def upload_csv(content, dataset_id):
        results.append(content)
        return f"s3://results/{dataset_id}", dataset_id

    monkeypatch.setattr(dataset, "upload_csv_to_results", upload_csv)
    monkeypatch.setattr(dataset, "upload_ap_to_results", lambda *args: None)
    response = polyglot_query(
        client,
        monkeypatch,
        "WITH s AS (SELECT a FROM {{arg1}}) SELECT a FROM s ORDER BY a",
        named_select,
    )

    assert response.status_code == 200
    assert results == [b"a\n1\n3\n"]


def test_a_query_result_needs_a_valid_token(client, monkeypatch):
    async def no_keys():
        return {}

    monkeypatch.setattr(security, "_get_jwks", no_keys)
    response = client.get(
        f"/api/v1/polyglot/query/result/{DATASET_ID}",
        headers={"Authorization": "Bearer not-a-token"},
    )

    assert response.status_code == 401


ZOO_ID = "c893daaf-680f-4947-88e5-03fd61900795"
ZOO_LOAD = (Path(__file__).parent / "load" / "zoo.json").read_text()


@pytest.fixture
def bucket(tmp_path, monkeypatch):
    """A bucket mount with the zoo dataset in the scratchpad and in the
    staging folder, an empty dataset folder, and MoMa saying the dataset
    exists."""

    async def exists(*args, **kwargs):
        return True, {"nodes": [], "edges": []}

    async def no_moma(self, url, **kwargs):
        raise AssertionError(f"the test reached MoMa: {url}")

    # A load that passes the checks updates MoMa next; no test may reach it.
    monkeypatch.setattr(httpx.AsyncClient, "patch", no_moma)
    monkeypatch.setattr(dataset, "S3_MOUNT", tmp_path)
    monkeypatch.setenv("SCRATCHPAD_DIR", str(tmp_path / "scratchpad"))
    monkeypatch.setenv("DATASET_STAGING_DIR", str(tmp_path / "dataset_staging"))
    monkeypatch.setenv("DATASET_DIR", str(tmp_path / "dataset"))
    monkeypatch.setattr(dataset, "get_dataset_metadata", exists)
    for folder in ["scratchpad", "dataset_staging"]:
        (tmp_path / folder / ZOO_ID).mkdir(parents=True)
        (tmp_path / folder / ZOO_ID / "zoo.csv").write_text("a\n1\n")
    (tmp_path / "dataset").mkdir()
    (tmp_path / "logs").mkdir()
    (tmp_path / "logs" / "kept.log").write_text("x\n")
    return tmp_path


def load(client, archived_at, force=False, dataset_id=ZOO_ID):
    body = (
        ZOO_LOAD.replace(f"s3://scratchpad/{ZOO_ID}", "ARCHIVED_AT")
        .replace(ZOO_ID, dataset_id)
        .replace("ARCHIVED_AT", archived_at)
    )
    return client.put(
        "/api/v1/dataset/load",
        params={"force": force},
        content=body,
        headers={"Content-Type": "application/json", "Authorization": "Bearer t"},
    )


@pytest.mark.parametrize(
    "archived_at, force",
    [
        ("s3://scratchpad/../logs", False),
        ("s3://logs", False),
        ("s3://scratchpad", False),
        ("s3://dataset_staging", False),
        ("s3://dataset_staging/../logs", False),
        (f"s3://dataset/{ZOO_ID}", False),
        ("s3://scratchpad/../logs", True),
    ],
)
def test_load_moves_nothing_from_outside_the_source_folders(
    client, logged_in, bucket, archived_at, force
):
    response = load(client, archived_at, force)

    assert response.status_code == 400
    assert (bucket / "logs" / "kept.log").exists()
    assert list((bucket / "dataset").iterdir()) == []


@pytest.mark.parametrize("dataset_id", ["../x", "a/b", "ABSOLUTE"])
def test_load_refuses_a_dataset_id_that_names_a_path(
    client, logged_in, bucket, dataset_id
):
    if dataset_id == "ABSOLUTE":
        # Inside DATASET_DIR once resolved, but it would also replace the
        # catalogue's root.
        dataset_id = str(bucket / "dataset" / "example")
    response = load(client, f"s3://scratchpad/{ZOO_ID}", dataset_id=dataset_id)

    assert response.status_code == 400
    assert (bucket / "scratchpad" / ZOO_ID / "zoo.csv").exists()
    assert list((bucket / "dataset").iterdir()) == []


def test_load_names_a_missing_source_as_sent(client, logged_in, bucket):
    response = load(client, "s3://scratchpad/missing")

    assert response.status_code == 404
    assert response.json()["error"] == "No folder at s3://scratchpad/missing"


def test_load_names_a_loaded_dataset_by_its_id(client, logged_in, bucket):
    (bucket / "dataset" / ZOO_ID).mkdir()
    response = load(client, f"s3://scratchpad/{ZOO_ID}")

    assert response.status_code == 409
    assert response.json()["error"] == f"Dataset {ZOO_ID} is already loaded"
    assert (bucket / "scratchpad" / ZOO_ID / "zoo.csv").exists()


def test_load_refuses_a_file_as_its_source(client, logged_in, bucket):
    response = load(client, f"s3://scratchpad/{ZOO_ID}/zoo.csv")

    assert response.status_code == 400
    assert (bucket / "scratchpad" / ZOO_ID / "zoo.csv").exists()
    assert list((bucket / "dataset").iterdir()) == []


@pytest.mark.parametrize("folder", ["scratchpad", "dataset_staging"])
def test_load_takes_a_folder_from_a_source_folder(
    client, logged_in, bucket, monkeypatch, folder
):
    async def moma_fails(self, url, **kwargs):
        return httpx.Response(500, request=httpx.Request("PATCH", url))

    # The move passes the check; MoMa's failure then rolls it back.
    monkeypatch.setattr(httpx.AsyncClient, "patch", moma_fails)
    response = load(client, f"s3://{folder}/{ZOO_ID}")

    assert response.status_code == 502
    assert (bucket / folder / ZOO_ID / "zoo.csv").exists()
