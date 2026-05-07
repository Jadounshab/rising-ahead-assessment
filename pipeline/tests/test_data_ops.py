from pipeline.utils.data_ops import add_row_hash, normalize_columns


def test_normalize_columns():
    import pandas as pd

    df = pd.DataFrame({"Client ID": [1], "Credit Score": [700]})
    got = normalize_columns(df)
    assert list(got.columns) == ["client_id", "credit_score"]


def test_add_row_hash_is_stable():
    import pandas as pd

    df = pd.DataFrame([{"id": 1, "name": "A"}, {"id": 2, "name": "B"}])
    out1 = add_row_hash(df, ["id", "name"])
    out2 = add_row_hash(df, ["id", "name"])
    assert out1["row_hash"].tolist() == out2["row_hash"].tolist()
