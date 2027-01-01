import pytest

from quality_lakehouse.manifest import ManifestError, read_manifest

HEADER = "split,engine,last_cycle\n"


def test_reads_each_expected_engine(tmp_path):
    path = tmp_path / "manifest.csv"
    path.write_text(HEADER + "train,1,3\ntest,1,2\n")
    assert read_manifest(path) == [("train", 1, 3), ("test", 1, 2)]


@pytest.mark.parametrize(
    "text",
    [
        "",
        HEADER,
        "engine,split,last_cycle\n1,train,3\n",
        HEADER + "train,1\n",
        HEADER + "train,1,3,9\n",
        HEADER + "train,one,3\n",
        HEADER + "train,1,0\n",
        HEADER + ",1,3\n",
        HEADER + "train,1,3\ntrain,1,4\n",
    ],
    ids=[
        "empty file", "no engines", "wrong header", "too few values", "too many values",
        "not a number", "zero cycles", "no split", "engine listed twice",
    ],
)  # fmt: skip
def test_refuses_a_manifest_it_cannot_trust(tmp_path, text):
    path = tmp_path / "manifest.csv"
    path.write_text(text)
    with pytest.raises(ManifestError):
        read_manifest(path)
