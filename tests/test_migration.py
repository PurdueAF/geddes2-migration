"""The migration agent and the scanner agree on what a volume's fingerprint is,
staged metadata reads back as rsync wrote it, the pods the orchestrator creates
carry what Geddes2 admits, and the comparison reports what it should."""

import json
import os
import stat

import pytest
from conftest import REPO, load_script

import config as config_module

MIGRATION = REPO
linux_only = pytest.mark.skipif(
    not hasattr(os, "setxattr"), reason="extended attributes are Linux-only"
)


@pytest.fixture()
def agent():
    return load_script(MIGRATION / "agent.py", "migration_agent")


@pytest.fixture()
def scan():
    return load_script(MIGRATION / "scan.py", "migration_scan")


@pytest.fixture()
def cfg():
    return config_module.Config(namespace="ns")


@pytest.fixture()
def migrate(cfg):
    m = load_script(MIGRATION / "migrate.py", "migrate")
    m.CFG = cfg
    return m


@pytest.fixture()
def compare(cfg):
    m = load_script(MIGRATION / "compare.py", "compare")
    m.CFG = cfg
    return m


@pytest.fixture()
def tree(tmp_path):
    root = tmp_path / "vol"
    (root / "users" / "a" / "private").mkdir(parents=True)
    (root / "users" / "a" / "notes").write_text("n")
    (root / "users" / "a" / "private" / "secret").write_text("s")
    (root / "users" / "a" / "private" / "secret").chmod(0o600)
    (root / "README").write_text("r")
    (root / "users" / "link").symlink_to("a/notes")
    big = root / "users" / "a" / "big"
    big.write_bytes(os.urandom(1024) * 1024 * 3)
    return root


def scan_hash(scan, root):
    scan.ROOT = str(root)
    records = sorted(rec for _, rec, _, _ in map(scan.record, scan.walk()))
    return scan.hashlib.sha256(
        b"".join(r.encode() + b"\n" for r in records)
    ).hexdigest()


def test_the_agent_and_the_scanner_fingerprint_a_tree_alike(agent, scan, tree):
    records, _ = agent.walk(str(tree), "", set(), False)
    assert agent.digest(records) == scan_hash(scan, tree)


def test_sampled_large_files_agree_too(agent, scan, tree):
    agent.FULL_BYTES = scan.FULL_BYTES = 1 << 20
    records, _ = agent.walk(str(tree), "", set(), False)
    assert any("\0s:" in r for r in records)
    assert agent.digest(records) == scan_hash(scan, tree)


def test_shards_and_skeleton_cover_every_entry_once(agent, tree):
    whole, _ = agent.walk(str(tree), "", set(), False)
    skeleton, _ = agent.walk(str(tree), "", {"users/a"}, False)
    shard, _ = agent.walk(str(tree), "users/a", set(), False)
    assert sorted(skeleton + shard) == sorted(whole)


def test_an_owner_or_mode_change_changes_the_fingerprint(agent, tree):
    before = agent.digest(agent.walk(str(tree), "", set(), False)[0])
    (tree / "README").chmod(0o640)
    assert agent.digest(agent.walk(str(tree), "", set(), False)[0]) != before


@linux_only
def test_staged_metadata_reads_back_as_rsync_wrote_it(agent, tmp_path):
    staged = tmp_path / "f"
    staged.write_text("x")
    try:
        os.setxattr(staged, agent.XATTR, b"100640 0,0 1001:100")
    except OSError:
        pytest.skip("this filesystem refuses user extended attributes")
    assert agent.fake_meta(str(staged)) == (stat.S_IFREG | 0o640, 1001, 100)


@linux_only
def test_an_entry_rsync_stored_nothing_for_reads_its_real_metadata(agent, tmp_path):
    plain = tmp_path / "f"
    plain.write_text("x")
    st = plain.lstat()
    assert agent.fake_meta(str(plain)) == (st.st_mode, st.st_uid, st.st_gid)


def test_target_pods_ask_only_for_capabilities_geddes2_admits(migrate):
    spec = migrate.pod_spec(
        "r", "copy", "v", "/dst", False, None, [], caps=migrate.DST_CAPS
    )
    added = set(spec["containers"][0]["securityContext"]["capabilities"]["add"])
    assert added <= {
        "CHOWN",
        "FOWNER",
        "FSETID",
        "SETUID",
        "SETGID",
        "NET_BIND_SERVICE",
        "KILL",
        "SYS_CHROOT",
    }


def test_a_single_node_volume_in_use_is_read_on_its_node(migrate):
    info = {
        "mode": "ReadWriteOnce",
        "mounters": [{"node": "n1", "pod": "p", "readOnly": False}],
    }
    spec = migrate.pod_spec("r", "copy", "v", "/dst", False, migrate.pin_node(info), [])
    assert spec["nodeName"] == "n1"
    assert (
        migrate.pin_node({"mode": "ReadWriteMany", "mounters": info["mounters"]})
        is None
    )


def test_excluded_nodes_are_kept_out(migrate):
    migrate.EXCLUDE_NODES[:] = ["bad"]
    spec = migrate.pod_spec("r", "copy", "v", "/dst", False, None, [])
    term = spec["affinity"]["nodeAffinity"][
        "requiredDuringSchedulingIgnoredDuringExecution"
    ]["nodeSelectorTerms"][0]
    assert term["matchExpressions"] == [
        {"key": "kubernetes.io/hostname", "operator": "NotIn", "values": ["bad"]}
    ]


def test_a_subpath_run_mounts_only_that_directory(migrate, monkeypatch):
    monkeypatch.setattr(migrate, "SUBPATH", migrate.check_subpath("users/a/"))
    spec = migrate.pod_spec("r", "copy", "v", "/dst", False, None, [])
    assert spec["containers"][0]["volumeMounts"][0]["subPath"] == "users/a"


@pytest.mark.parametrize("path", ["/users/a", "users/../etc", ".."])
def test_a_subpath_stays_inside_the_volume(migrate, path):
    with pytest.raises(SystemExit):
        migrate.check_subpath(path)


def test_parallel_jobs_are_indexed(migrate):
    assert migrate.job("r", "copy", {}, 4)["spec"]["completionMode"] == "Indexed"
    assert "completionMode" not in migrate.job("r", "commit", {})["spec"]


def side(hash_, unreadable=0, files=1):
    return {
        "scan": {
            "hash": hash_,
            "complete": True,
            "unreadable": unreadable,
            "files": files,
        }
    }


@pytest.mark.parametrize(
    ("source", "target", "expected"),
    [
        (side("a"), side("a"), "synced"),
        (side("a"), side("b"), "differs"),
        (side("a"), None, "missing"),
        (side("a", unreadable=1), side("a", unreadable=1), "unverified"),
    ],
)
def test_sync_status(compare, source, target, expected):
    assert compare.status({"source": source, "target": target})[0] == expected


def test_skipped_volumes_match_by_pattern(cfg):
    cfg.skip = ["cache-*", "scratch"]
    assert [cfg.skipped(n) for n in ("cache-a", "scratch", "data")] == [
        True,
        True,
        False,
    ]


def test_a_flat_row_carries_both_sides(compare):
    side = {"scan": {"files": 3, "hash": "h", "complete": True}}
    doc = {
        "rows": [
            {
                "pvc": "v1",
                "status": "synced",
                "statusText": "In sync",
                "scannedAt": "t",
                "source": {"storageClass": "a", **side},
                "target": {"storageClass": "b", **side},
            }
        ]
    }
    (row,) = compare.flat_rows(doc)
    assert set(row) == set(compare.COLUMNS)
    assert (row["source_class"], row["target_class"], row["target_hash"]) == (
        "a",
        "b",
        "h",
    )


HOME_PVC = {
    "metadata": {
        "name": "claim-u1",
        "namespace": "ns",
        "uid": "abc",
        "resourceVersion": "1",
        "labels": {"component": "singleuser-storage", "hub.jupyter.org/username": "u1"},
        "annotations": {
            "hub.jupyter.org/username": "u1",
            "pv.kubernetes.io/bind-completed": "yes",
            "volume.beta.kubernetes.io/storage-provisioner": "rook-ceph.cephfs.csi.ceph.com",
            "volume.beta.kubernetes.io/storage-class": "geddes-standard-multinode",
        },
    },
    "spec": {
        "accessModes": ["ReadWriteMany"],
        "resources": {"requests": {"storage": "25Gi"}},
        "storageClassName": "geddes-standard-multinode",
        "volumeMode": "Filesystem",
        "volumeName": "pvc-123",
    },
    "status": {"phase": "Bound"},
}


def test_a_target_pvc_is_the_source_unbound(migrate):
    t = migrate.target_pvc(HOME_PVC)
    assert t["metadata"] == {
        "name": "claim-u1",
        "namespace": "ns",
        "labels": HOME_PVC["metadata"]["labels"],
        "annotations": {"hub.jupyter.org/username": "u1"},
    }
    assert t["spec"] == {
        "accessModes": ["ReadWriteMany"],
        "resources": {"requests": {"storage": "25Gi"}},
        "storageClassName": "geddes-standard-multinode",
        "volumeMode": "Filesystem",
    }
    assert "status" not in t


def test_a_targets_rule_sets_size_class_and_modes(migrate, cfg):
    cfg.targets = [
        {
            "match": "claim-*",
            "size": "25Gi",
            "storage_class": "multi",
            "access_modes": ["ReadWriteMany"],
        }
    ]
    grown = {
        **HOME_PVC,
        "spec": {
            **HOME_PVC["spec"],
            "storageClassName": "single",
            "accessModes": ["ReadWriteOnce"],
            "resources": {"requests": {"storage": "26Gi"}},
        },
    }
    spec = migrate.target_pvc(grown)["spec"]
    assert spec["resources"]["requests"]["storage"] == "25Gi"
    assert (spec["storageClassName"], spec["accessModes"]) == (
        "multi",
        ["ReadWriteMany"],
    )


def test_without_a_rule_a_pvc_keeps_its_size_and_maps_its_class(migrate, cfg):
    cfg.targets = [{"match": "claim-*", "size": "25Gi"}]
    cfg.storage_classes = {"geddes-standard-multinode": "other"}
    vol = {
        **HOME_PVC,
        "metadata": {**HOME_PVC["metadata"], "name": "data"},
        "spec": {**HOME_PVC["spec"], "resources": {"requests": {"storage": "26Gi"}}},
    }
    spec = migrate.target_pvc(vol)["spec"]
    assert spec["resources"]["requests"]["storage"] == "26Gi"
    assert spec["storageClassName"] == "other"


def test_a_pvc_without_a_storage_class_is_not_cloned(migrate):
    static = {**HOME_PVC, "spec": {**HOME_PVC["spec"], "storageClassName": ""}}
    with pytest.raises(ValueError):
        migrate.target_pvc(static)


def test_an_empty_copy_of_a_volume_with_data_is_red(compare):
    probed = {"scan": {"probe": True, "complete": False}}
    empty = {"scan": {"complete": True, "files": 0, "dirs": 0, "hash": "e3b0"}}
    assert compare.status({"source": probed, "target": empty}) == (
        "missing",
        "Empty on Geddes2",
    )


def test_a_probe_walks_only_an_empty_volume(scan, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(scan, "PROBE", True)
    monkeypatch.setattr(scan, "ROOT", str(tmp_path))
    scan.main()
    empty = json.loads(
        capsys.readouterr().out.split("BEGIN-SCAN")[1].split("END-SCAN")[0]
    )
    assert empty["complete"] and empty["files"] == 0
    (tmp_path / "f").write_text("x")
    scan.main()
    held = json.loads(
        capsys.readouterr().out.split("BEGIN-SCAN")[1].split("END-SCAN")[0]
    )
    assert held["probe"] and not held["complete"]


def test_the_scanner_names_the_owner_of_what_it_could_not_read(scan, tree):
    if os.geteuid() == 0:
        pytest.skip("root reads private directories")
    private = tree / "users" / "a" / "private"
    private.chmod(0)
    try:
        scan.ROOT, scan.blocked[:] = str(tree), []
        list(map(scan.record, scan.walk()))
    finally:
        private.chmod(0o700)
    st = private.lstat()
    assert scan.blocked == [(st.st_uid, st.st_gid)]


def test_a_volume_is_rescanned_as_the_owner_of_its_private_entries(compare):
    root_owned = {"root_uid": 0, "root_gid": 0}
    assert compare.rescan_owner({**root_owned, "blocked_owner": [1001, 100]}) == [
        1001,
        100,
    ]
    assert compare.rescan_owner({**root_owned, "blocked_owner": None}) is None
    assert compare.rescan_owner({"root_uid": 1001, "root_gid": 100}) == [1001, 100]


def test_fifos_are_left_out_of_both_fingerprints(agent, scan, tree):
    before = agent.digest(agent.walk(str(tree), "", set(), False)[0])
    os.mkfifo(tree / "users" / "a" / "fifo")
    records, _ = agent.walk(str(tree), "", set(), False)
    assert agent.digest(records) == before == scan_hash(scan, tree)


def test_a_split_hard_link_changes_both_fingerprints(agent, scan, tree):
    os.link(tree / "users" / "a" / "notes", tree / "README-link")
    linked = agent.digest(agent.walk(str(tree), "", set(), False)[0])
    assert linked == scan_hash(scan, tree)
    (tree / "README-link").unlink()
    (tree / "README-link").write_text("n")
    split = agent.digest(agent.walk(str(tree), "", set(), False)[0])
    assert split != linked and split == scan_hash(scan, tree)


def test_staging_is_not_part_of_the_scanned_volume(scan, tree):
    before = scan_hash(scan, tree)
    (tree / ".pvc-migrate" / "staging").mkdir(parents=True)
    (tree / ".pvc-migrate" / "staging" / "f").write_text("x")
    assert scan_hash(scan, tree) == before


@pytest.mark.parametrize(("code", "ok"), [(0, True), (24, True), (23, False)])
def test_rsync_accepts_files_that_vanished_mid_copy(agent, monkeypatch, code, ok):
    done = agent.subprocess.CompletedProcess(
        [], code, "Total transferred file size: 5 bytes\n", ""
    )
    monkeypatch.setattr(agent.subprocess, "run", lambda *a, **k: done)
    if ok:
        assert agent.rsync([]) == 5
    else:
        with pytest.raises(RuntimeError):
            agent.rsync([])


def test_a_target_pvc_leaves_out_the_source_clusters_flux_labels(migrate):
    flux = {
        **HOME_PVC,
        "metadata": {
            **HOME_PVC["metadata"],
            "labels": {"app": "x", "kustomize.toolkit.fluxcd.io/name": "root"},
        },
    }
    assert migrate.target_pvc(flux)["metadata"]["labels"] == {"app": "x"}
