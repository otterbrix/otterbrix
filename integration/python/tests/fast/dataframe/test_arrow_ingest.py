import pytest

import otterbrix


def test_polars_dataframe_round_trips_through_arrow(conn):
    pl = pytest.importorskip("polars")

    pldf = pl.DataFrame(
        {
            "id": [1, 2, 3, 4],
            "name": ["a", "b", "c", "d"],
            "score": [1.5, 2.5, 3.5, 4.5],
        }
    )

    rel = conn.from_df(pldf)

    assert rel.columns == ["id", "name", "score"]
    result = rel.df()
    assert list(result["id"]) == [1, 2, 3, 4]
    assert list(result["name"]) == ["a", "b", "c", "d"]
    assert list(result["score"]) == [1.5, 2.5, 3.5, 4.5]


def test_polars_arrow_path_supports_filter(conn):
    pl = pytest.importorskip("polars")

    pldf = pl.DataFrame({"id": [1, 2, 3, 4, 5], "v": [10, 20, 30, 40, 50]})

    rel = conn.from_df(pldf)
    id_col = otterbrix.ColumnExpression("id", conn)
    threshold = otterbrix.ConstantExpression(3, conn)
    filtered = rel.filter(id_col > threshold)

    result = filtered.df()
    assert sorted(result["id"]) == [4, 5]


def test_pyarrow_backed_pandas_round_trips_through_arrow(conn):
    pd = pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")

    # A pyarrow-backed pandas DataFrame (every column is an ArrowDtype) must route through the
    # core arrow path (components::vector::arrow::data_chunks_from_arrow), not the numpy scanner.
    pdf = pd.DataFrame(
        {"id": [1, 2, 3], "name": ["x", "y", "z"]}
    ).convert_dtypes(dtype_backend="pyarrow")

    rel = conn.from_df(pdf)

    assert rel.columns == ["id", "name"]
    result = rel.df()
    assert list(result["id"]) == [1, 2, 3]
    assert list(result["name"]) == ["x", "y", "z"]


def test_pyarrow_table_round_trips_through_arrow(conn):
    pa = pytest.importorskip("pyarrow")

    table = pa.table({"id": [7, 8, 9], "label": ["p", "q", "r"]})

    rel = conn.from_df(table)

    assert rel.columns == ["id", "label"]
    result = rel.df()
    assert list(result["id"]) == [7, 8, 9]
    assert list(result["label"]) == ["p", "q", "r"]


@pytest.mark.parametrize("with_null", [False, True])
@pytest.mark.parametrize("layout", ["binary", "large_binary", "binary_view", "fixed"])
def test_pyarrow_binary_column(conn, layout, with_null):
    pa = pytest.importorskip("pyarrow")

    arrow_type = pa.binary(16) if layout == "fixed" else getattr(pa, layout)()
    values = [bytes(16), b"a\x00b\xff" * 4] + ([None] if with_null else [])
    result = conn.from_object(pa.table({"v": pa.array(values, type=arrow_type)})).df()
    assert list(result["v"]) == values


def test_pandas_and_polars_binary_column(conn):
    pa = pytest.importorskip("pyarrow")
    pd = pytest.importorskip("pandas")
    pl = pytest.importorskip("polars")

    values = [b"a\x00b", b"", None]
    arrow_backed = pd.array(values, dtype=pd.ArrowDtype(pa.binary()))
    frames = [
        pd.DataFrame({"v": values}),
        pd.DataFrame({"v": arrow_backed}),
        pl.DataFrame({"v": values}, schema={"v": pl.Binary}),
    ]
    for frame in frames:
        assert list(conn.from_df(frame).df()["v"]) == values


def test_pyarrow_record_batch_longer_than_a_vector(conn):
    pa = pytest.importorskip("pyarrow")

    # One record batch of 3.4 vectors: the engine takes it as several chunks
    rows = int(1024 * 3.4)
    ids = list(range(rows))
    labels = [None if row % 7 == 0 else "label_%d" % row for row in ids]
    table = pa.table({"id": ids, "label": labels})
    assert len(table.to_batches()) == 1

    result = conn.from_df(table).df()
    assert list(result["id"]) == ids
    assert [None if value is None or value != value else value for value in result["label"]] == labels
