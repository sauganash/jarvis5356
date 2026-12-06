import os

import pytest

from jarvis.secretstore import SecretError, SecretStore


def test_roundtrip_and_permissions(tmp_path):
    st = SecretStore(tmp_path / "s")
    st.write("pg_app_password", "hunter2-long")
    path = tmp_path / "s" / "pg_app_password"
    assert oct(path.stat().st_mode & 0o777) == "0o600"
    assert st.read("pg_app_password") == "hunter2-long"


def test_no_overwrite_by_default(tmp_path):
    st = SecretStore(tmp_path)
    st.write("k", "a")
    with pytest.raises(SecretError):
        st.write("k", "b")
    st.write("k", "b", overwrite=True)
    assert st.read("k") == "b"


@pytest.mark.parametrize(
    "name", ["../etc/passwd", "a/b", "UPPER", "", ".hidden", "x" * 80, "name.txt"]
)
def test_rejects_bad_names(tmp_path, name):
    with pytest.raises(SecretError):
        SecretStore(tmp_path).read(name)


def test_rejects_world_readable(tmp_path):
    st = SecretStore(tmp_path)
    st.write("k", "v")
    os.chmod(tmp_path / "k", 0o644)
    with pytest.raises(SecretError, match="other users"):
        st.read("k")


def test_rejects_symlink_escape(tmp_path):
    outside = tmp_path / "outside"
    outside.write_text("x")
    base = tmp_path / "s"
    base.mkdir()
    (base / "link").symlink_to(outside)
    with pytest.raises(SecretError, match="outside"):
        SecretStore(base).read("link")


def test_error_never_contains_value(tmp_path):
    st = SecretStore(tmp_path)
    st.write("k", "super-secret-value")
    os.chmod(tmp_path / "k", 0o604)
    with pytest.raises(SecretError) as exc:
        st.read("k")
    assert "super-secret-value" not in str(exc.value)
