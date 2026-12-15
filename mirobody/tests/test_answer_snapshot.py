"""Every name the vocabulary is written with answers what it answered
when `standardize_build/answer_snapshot.tsv` was last accepted.

The 2026-12 cut moved `头围` to a fetal weight formula, `TNF-α` to a CD4
stimulation ratio and `菌落计数` to the CD115 cell count, and no test
failed: the benchmark has no case from the families the cut brought back.
A change here is either a fix, accepted with `--write` so the reviewer reads
it as a diff of the snapshot, or the next such move.
"""

from __future__ import annotations

from standardize_build import answer_snapshot


def test_every_vocabulary_name_answers_as_the_snapshot_says():
    expected = answer_snapshot.read()
    now = {name: answer_snapshot.answer(name) for name in expected}
    moved = answer_snapshot.changes(expected, now)
    assert not moved, (
        f"{len(moved)} names changed answer; review with `python -m standardize_build.answer_snapshot`, "
        f"accept with `--write`: {moved[:20]}"
    )


def test_the_snapshot_answers_every_vocabulary_name():
    """A name added to an alias source or the overrides is in the snapshot,
    so the next move of it shows."""
    missing = sorted(set(answer_snapshot.names()) - answer_snapshot.read().keys())
    assert not missing, missing[:20]
