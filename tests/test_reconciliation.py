import pandas as pd

from zer0share.reconciliation import dataframe_fingerprint


def test_dataframe_fingerprint_is_order_independent_and_tracks_schema():
    first = pd.DataFrame({"code": ["B", "A"], "value": [None, 1.0]})
    reordered = first.loc[::-1, ["value", "code"]].reset_index(drop=True)
    different_schema = first.rename(columns={"value": "amount"})

    assert dataframe_fingerprint(first) == dataframe_fingerprint(reordered)
    assert dataframe_fingerprint(first) != dataframe_fingerprint(different_schema)
