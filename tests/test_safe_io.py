import pytest

from safe_io import check_size, read_json_limited, safe_join


def test_safe_join_accepts_plain_child(tmp_path):
    (tmp_path / "logs.csv").write_text("x")
    assert safe_join(tmp_path, "logs.csv") == tmp_path / "logs.csv"


@pytest.mark.parametrize("bad", ["../secret.txt", "a/../../secret.txt"])
def test_safe_join_rejects_parent_escape(tmp_path, bad):
    with pytest.raises(ValueError):
        safe_join(tmp_path, bad)


def test_safe_join_rejects_absolute(tmp_path):
    with pytest.raises(ValueError):
        safe_join(tmp_path, str(tmp_path.resolve() / "logs.csv"))


def test_check_size_rejects_large_file(tmp_path):
    f = tmp_path / "big.bin"
    f.write_bytes(b"x" * 20)
    with pytest.raises(ValueError):
        check_size(f, 10)


def test_read_json_limited(tmp_path):
    f = tmp_path / "t.json"
    f.write_text('{"a": 1}')
    assert read_json_limited(f) == {"a": 1}
    with pytest.raises(ValueError):
        read_json_limited(f, limit=3)


def test_safe_join_rejects_symlinked_subdirectory(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "logs.csv").write_text("x")
    base = tmp_path / "case"
    base.mkdir()
    link = base / "sub"
    try:
        link.symlink_to(outside, target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not permitted on this platform/user")
    with pytest.raises(ValueError):
        safe_join(base, "sub/logs.csv")


def test_read_bytes_limited_never_reads_past_limit(tmp_path):
    from safe_io import read_bytes_limited
    f = tmp_path / "grow.bin"
    f.write_bytes(b"x" * 11)
    assert read_bytes_limited(f, 11) == b"x" * 11
    with pytest.raises(ValueError):
        read_bytes_limited(f, 10)
