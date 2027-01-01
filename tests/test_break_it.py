"""Break-it tests: feed the manifest reader and the row checks inputs a real sender might produce.

They add no behaviour. Each one pins what the existing code does today, including two
documented limits (plausibility and spreadsheet-saved manifests). The data is invented.
"""

import pytest
from conftest import line
from test_checks import check

from quality_lakehouse.manifest import ManifestError, read_manifest

HEADER = "split,engine,last_cycle\n"


def manifest(tmp_path, text, encoding="utf-8"):
    path = tmp_path / "manifest.csv"
    path.write_text(text, encoding=encoding)
    return path


@pytest.mark.parametrize(
    "text",
    [
        HEADER + "train,-1,3\n",
        HEADER + "train,1,-3\n",
        HEADER + "train,1.0,3\n",
        HEADER + "train,1,3.5\n",
        HEADER + "train,1,3\n\ntrain,2,4\n",
        "split, engine, last_cycle\ntrain,1,3\n",
        "SPLIT,ENGINE,LAST_CYCLE\ntrain,1,3\n",
    ],
    ids=["negative engine", "negative cycles", "decimal engine", "decimal cycles",
         "blank line", "spaces in header", "upper-case header"],
)  # fmt: skip
def test_more_manifests_it_refuses(tmp_path, text):
    with pytest.raises(ManifestError):
        read_manifest(manifest(tmp_path, text))


def test_a_manifest_saved_with_a_byte_order_mark_is_refused(tmp_path):
    # Documented limit: Excel's "CSV UTF-8" adds a byte order mark, so the header does not match.
    # Refusing is the safe outcome; the error names the expected header.
    with pytest.raises(ManifestError, match="split,engine,last_cycle"):
        read_manifest(manifest(tmp_path, HEADER + "train,1,3\n", encoding="utf-8-sig"))


def test_split_names_are_case_sensitive(tmp_path):
    # "train" and "Train" are read as two different splits, not a duplicate.
    assert len(read_manifest(manifest(tmp_path, HEADER + "train,1,3\nTrain,1,3\n"))) == 2


def test_windows_line_endings_are_read_the_same(tmp_path):
    path = tmp_path / "manifest.csv"
    path.write_bytes(b"split,engine,last_cycle\r\ntrain,1,3\r\n")
    assert read_manifest(path) == [("train", 1, 3)]


def test_an_implausible_but_numeric_reading_is_accepted(spark):
    # Documented limit in the README: the checks cover structure, not plausibility.
    lines = [("train", line(1, 1, sensor_1="9999"))]
    assert check(spark, lines, [("train", 1, 1)]) == (set(), {("train", 1): "accepted"})


@pytest.mark.parametrize("value", ["", "1,5", "1.5.5", "--1", "NaN", "Infinity", "-inf", "1e999"])
def test_malformed_numbers_hold_the_engine(spark, value):
    lines = [("train", line(1, 1, sensor_1=value))]
    findings, status = check(spark, lines, [("train", 1, 1)])
    assert status == {("train", 1): "held"}
    assert findings


def test_cycle_zero_is_not_a_valid_first_cycle(spark):
    lines = [("train", line(1, 0)), ("train", line(1, 1))]
    findings, status = check(spark, lines, [("train", 1, 1)])
    assert status == {("train", 1): "held"}
