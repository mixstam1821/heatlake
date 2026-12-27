import pytest

from heatlake.java import find_java


def install(root, version):
    (root / f"java-{version}/bin").mkdir(parents=True)
    (root / f"java-{version}/bin/java").touch()
    (root / f"java-{version}/release").write_text(f'JAVA_VERSION="{version}.0.1"\n')
    return str(root / f"java-{version}")


def test_skips_a_java_home_that_is_too_new(tmp_path, monkeypatch):
    monkeypatch.setenv("JAVA_HOME", install(tmp_path, 25))
    install(tmp_path, 21)
    good = install(tmp_path, 17)
    assert find_java((f"{tmp_path}/*",)) == good


def test_says_what_to_install(tmp_path, monkeypatch):
    monkeypatch.setenv("JAVA_HOME", install(tmp_path, 25))
    with pytest.raises(SystemExit, match=r"Installed: \[25\]"):
        find_java((f"{tmp_path}/*",))
