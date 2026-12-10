"""What makes two rows the same reading is written once, and the schema agrees.

`collect/observations.py` asked "is this the same reading" in five statements,
each with its own copy of the six-column comparison, and named the same
columns a sixth time as the insert's conflict target. A column added to the
identity in five of the six would make an equal reading look different, or a
different one equal, with nothing to say so.
"""

from __future__ import annotations

import pathlib
import re

import pytest

pytest.importorskip("sqlalchemy", reason="the collect layer needs the [app] extra")

import mirobody
from mirobody.collect import observations

_SCHEMA = pathlib.Path(mirobody.__file__).resolve().parent / "schema" / "30_observations.sql"


def _flat(sql: str) -> str:
    return " ".join(sql.split())


def test_the_conflict_target_is_the_schemas_unique_index():
    index = re.search(r"uq_th_observation_identity\s+ON th_observation \((.+?)\);", _SCHEMA.read_text(encoding="utf-8"), re.S)
    assert index, "the identity index is gone from 30_observations.sql"
    assert _flat(index.group(1)) == observations._CONFLICT_TARGET
    assert f"ON CONFLICT ({observations._CONFLICT_TARGET}) DO NOTHING" in observations._INSERT_OBSERVATION


def test_a_reading_is_compared_on_the_index_columns_without_the_chain_order():
    """`amends` orders the rows of one reading; it is not part of which reading."""
    bound = observations._same_reading("o")
    for column in observations._READING_KEY:
        assert f"o.{column} = :{column}" in bound
    for column, null in observations._READING_KEY_NULLABLE:
        assert f"COALESCE(o.{column}, {null}) = COALESCE(:{column}, {null})" in bound
    assert "amends" not in bound and "user_id" not in bound
    assert observations._same_reading("w", "l").count("l.") == len(observations._READING_KEY) + len(observations._READING_KEY_NULLABLE)


@pytest.mark.parametrize("name", ["_SELECT_CURRENT", "_SELECT_EQUAL", "_SELECT_UNTOUCHED", "_SELECT_RETRACTED"])
def test_every_lookup_by_identity_uses_the_one_comparison(name):
    statement = _flat(getattr(observations, name))
    assert f"o.user_id = :user_id AND {observations._same_reading('o')}" in statement


def test_the_chain_count_and_the_account_merge_compare_row_to_row():
    assert observations._same_reading("c", "o") in _flat(observations._SELECT_UNTOUCHED)
    assert observations._same_reading("w", "l") in _flat(observations._MERGE_DROP_HELD)
