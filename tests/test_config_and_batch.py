"""Config parsing, batch files, and the per-directory comparison."""

import pytest
from conftest import REPO, load_script

import config


@pytest.fixture()
def migrate():
    return load_script(REPO / "migrate.py", "migrate")


@pytest.fixture()
def compare():
    return load_script(REPO / "compare.py", "compare")


def test_the_example_config_parses():
    cfg = config.load(str(REPO / "migration.example.toml"))
    assert cfg.namespace and cfg.source_context and cfg.target_context


def test_a_config_needs_a_namespace():
    with pytest.raises(SystemExit):
        config.parse({})


def test_an_unknown_setting_is_refused():
    with pytest.raises(SystemExit, match="namspace"):
        config.parse({"namespace": "ns", "namspace": "typo"})


def test_a_targets_rule_needs_a_pattern():
    with pytest.raises(SystemExit):
        config.parse({"namespace": "ns", "targets": [{"size": "1Gi"}]})


def test_the_first_matching_rule_wins():
    cfg = config.parse(
        {
            "namespace": "ns",
            "targets": [{"match": "a-*", "size": "1Gi"}, {"match": "*", "size": "2Gi"}],
        }
    )
    assert cfg.target_rule("a-1")["size"] == "1Gi"
    assert cfg.target_rule("b")["size"] == "2Gi"


def test_batch_lines_name_a_volume_and_maybe_a_directory(migrate, tmp_path):
    f = tmp_path / "list"
    f.write_text("# volumes\nv1\n\nv2 users/a  # one directory\nv1\nv2 users/a/\n")
    assert migrate.batch_lines(str(f)) == [("v1", ""), ("v2", "users/a")]


def test_a_batch_passes_the_other_options_through(migrate):
    argv = ["--batch", "f", "--parallel=3", "--execute", "--exclude-node", "n1"]
    assert migrate.without(argv, {"--batch", "--parallel"}) == [
        "--execute",
        "--exclude-node",
        "n1",
    ]


def d(path, rbytes, rentries=1, uid=1, mode="0o755", rctime=0.0):
    return {
        "path": path,
        "uid": uid,
        "gid": 1,
        "mode": mode,
        "rbytes": rbytes,
        "rentries": rentries,
        "rctime": rctime,
    }


def test_directory_statuses(compare):
    listings = {
        "source": {"dirs": [d("u/a", 10), d("u/b", 10), d("u/c", 10), d("u/d", 10)]},
        "target": {"dirs": [d("u/a", 10), d("u/b", 10), d("u/c", 9), d("u/e", 1)]},
    }
    rows = compare.dir_rows(listings, {"u/a": "t"}, 86400.0 * 10)
    assert {r["path"]: r["status"] for r in rows} == {
        "u/a": "synced",
        "u/b": "unverified",
        "u/c": "differs",
        "u/d": "missing",
        "u/e": "target-only",
    }
    assert rows[0]["idle_days"] == 10


def test_a_verified_directory_whose_owner_changed_differs(compare):
    listings = {
        "source": {"dirs": [d("u/a", 10)]},
        "target": {"dirs": [d("u/a", 10, uid=2)]},
    }
    assert compare.dir_rows(listings, {"u/a": "t"}, 0.0)[0]["status"] == "differs"


def test_every_byte_is_in_a_listed_directory_or_a_loose_entry(compare):
    listing = {
        "root": {"rbytes": 30},
        "dirs": [d("u/a", 10), d("u/b", 15)],
        "loose": [{"path": "", "entries": 1, "bytes": 5}],
    }
    assert compare.unaccounted(listing) == 0
    listing["dirs"].pop()
    assert compare.unaccounted(listing) == 15


def test_the_directory_lister_reaches_its_depth(tmp_path):
    dirs = load_script(REPO / "dirs.py", "dirs")
    (tmp_path / "users" / "a" / "deep").mkdir(parents=True)
    (tmp_path / "users" / "b").mkdir()
    (tmp_path / "users" / "f").write_text("12345")
    out = dirs.listing(str(tmp_path), 2)
    assert [r["path"] for r in out["dirs"]] == ["users/a", "users/b"]
    assert out["loose"] == [{"path": "users", "entries": 1, "bytes": 5}]
