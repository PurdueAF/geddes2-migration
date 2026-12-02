"""Config parsing, batch files, and the per-directory comparison."""

import json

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


def fake_clusters(migrate, monkeypatch, replies):
    """kubectl answering from `replies[ctx]`, one reply per call: an exception or stdout."""
    migrate.CFG = config.Config(namespace="ns")
    monkeypatch.setattr(migrate, "CLEANUP_WAITS", (0, 0, 0))
    monkeypatch.setattr(migrate.time, "sleep", lambda s: None)

    def kubectl(ctx, *args, input_=None, check=True):
        r = replies[ctx].pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    monkeypatch.setattr(migrate, "kubectl", kubectl)


def test_cleanup_retries_a_cluster_it_cannot_reach(migrate, monkeypatch, capsys):
    down = RuntimeError("geddes: Unable to connect to the server")
    fake_clusters(migrate, monkeypatch, {"geddes": [down, "", ""], "geddes2": ["", ""]})
    assert migrate.cleanup("r1")
    assert "removed run r1" in capsys.readouterr().out


def test_cleanup_that_cannot_confirm_says_what_is_left(migrate, monkeypatch, capsys):
    down = RuntimeError("geddes2: Unable to connect to the server")
    fake_clusters(
        migrate,
        monkeypatch,
        {"geddes": ["", ""], "geddes2": [down, down, down]},
    )
    assert not migrate.cleanup("r1")
    out = capsys.readouterr().out
    assert "removed run" not in out
    assert "LEFT BEHIND on geddes2" in out
    assert "kubectl --context geddes2 -n ns delete" in out


def test_objects_still_listed_after_deletion_are_left_behind(
    migrate, monkeypatch, capsys
):
    job = "job.batch/pvcmig-r1-link\n"
    fake_clusters(
        migrate,
        monkeypatch,
        {"geddes": ["", ""], "geddes2": ["", job, "", job, "", job]},
    )
    assert not migrate.cleanup("r1")
    assert "pvcmig-r1-link" in capsys.readouterr().out


def test_a_batch_does_not_rerun_a_run_that_left_objects_behind(
    migrate, monkeypatch, tmp_path
):
    monkeypatch.setattr(migrate, "OUT", tmp_path)
    (tmp_path / "list").write_text("v1\nv2\n")
    runs = []

    def fake_run(argv, stdout, stderr):
        runs.append(argv[3])
        stdout.write(
            "LEFT BEHIND on geddes2: ...\n" if argv[3] == "v1" else "FAILED: x\n"
        )
        return type("P", (), {"returncode": 1})()

    monkeypatch.setattr(migrate.subprocess, "run", fake_run)
    with pytest.raises(SystemExit):
        migrate.batch(str(tmp_path / "list"), 1, [])
    assert sorted(runs) == ["v1", "v2", "v2"]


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
    rows = compare.dir_rows(listings, {"u/a": "committed"}, 86400.0 * 10)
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
    assert (
        compare.dir_rows(listings, {"u/a": "committed"}, 0.0)[0]["status"] == "differs"
    )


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


def test_a_staged_directory_shows_as_staged_whatever_its_totals(compare):
    listings = {
        "source": {"dirs": [d("u/a", 10)]},
        "target": {"dirs": [d("u/a", 3, uid=0)]},
    }
    assert compare.dir_rows(listings, {"u/a": "staged"}, 0.0)[0]["status"] == "staged"


def test_the_latest_run_of_a_target_sets_its_state(compare):
    def run(**kw):
        return json.dumps({"pvc": "v", "subpath": "", **kw})

    lines = [
        run(commit=True, result="ok"),
        run(commit=False, result="staged"),
        run(commit=True, result="failed: x"),
    ]
    assert compare.ledger_states(lines) == {("v", ""): "staged"}
    aborted = lines + [run(abort=True, result={"aborted": True})]
    assert compare.ledger_states(aborted) == {}
    recommitted = lines + [run(commit=True, result="ok")]
    assert compare.ledger_states(recommitted) == {("v", ""): "committed"}


def test_a_metadata_fingerprint_reads_no_contents(tmp_path, monkeypatch):
    scan = load_script(REPO / "scan.py", "scan_meta")
    monkeypatch.setattr(scan, "META", True)
    f = tmp_path / "f"
    f.write_text("aaaa")
    st = f.stat()
    key = scan.content_key(str(f), st)
    assert key == f"m:{st.st_size}:{st.st_mtime_ns}"
    f.chmod(0)  # unreadable, yet keyed: nothing is opened
    assert scan.content_key(str(f), f.stat()) == key


def test_a_scan_pod_mounts_only_the_directory_it_checks(compare):
    compare.CFG = config.Config(namespace="ns")
    pod = compare.pod_manifest("n", "vol", None, subpath="users/a")
    assert pod["spec"]["containers"][0]["volumeMounts"][0]["subPath"] == "users/a"
    whole = compare.pod_manifest("n", "vol", None)
    assert "subPath" not in whole["spec"]["containers"][0]["volumeMounts"][0]


def test_paths_are_fingerprinted_one_by_one_on_both_sides(
    compare, monkeypatch, tmp_path
):
    import argparse

    compare.CFG = config.Config(namespace="ns")
    monkeypatch.setattr(compare, "OUT", tmp_path)
    vol = {"vol": {"nodes": [], "accessMode": "ReadWriteMany", "capacity": 1}}
    monkeypatch.setattr(compare, "inventory", lambda side: vol)
    hashes = {
        ("source", "u/a"): "h1",
        ("target", "u/a"): "h1",
        ("source", "u/b"): "h2",
        ("target", "u/b"): "h3",
    }
    seen = []

    def fake_scan(side, pvc, info, owner=None, env=None, subpath=""):
        seen.append((side, subpath, env))
        return {
            "hash": hashes[(side, subpath)],
            "complete": True,
            "files": 1,
            "unreadable": 0,
        }

    monkeypatch.setattr(compare, "scan", fake_scan)
    args = argparse.Namespace(
        paths=["vol", "u/a", "u/b/"], meta=True, parallel=2, out=None, merge=False
    )
    compare.compare_paths(args)
    doc = json.loads((tmp_path / "paths-vol.json").read_text())
    assert {r["path"]: r["status"] for r in doc["rows"]} == {
        "u/a": "synced",
        "u/b": "differs",
    }
    assert len(seen) == 4


@pytest.mark.parametrize("path", ["/users/a", "users/../etc", ""])
def test_a_checked_path_stays_inside_the_volume(compare, path):
    with pytest.raises(SystemExit):
        compare.check_dir(path)


def test_meta_reaches_every_scan_pod(compare, monkeypatch):
    compare.CFG = config.Config(namespace="ns")
    monkeypatch.setattr(compare, "META", True)
    applied = []
    monkeypatch.setattr(
        compare,
        "kubectl",
        lambda side, *a, input_=None, check=True: applied.append(input_) or "Succeeded",
    )
    compare.scan("source", "vol", {"nodes": [], "accessMode": "ReadWriteMany"})
    env = json.loads(applied[0])["spec"]["containers"][0]["env"]
    assert {"name": "META", "value": "1"} in env
