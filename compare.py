"""Show which PVCs, or which directories of one PVC, already match on Geddes2.

    compare.py                          # every PVC in the namespace
    compare.py --only NAME ... --merge  # some PVCs, keeping the other rows
    compare.py --directories NAME       # each directory of one CephFS PVC
    compare.py --paths NAME DIR ...     # fingerprint chosen directories of one PVC

A PVC on both clusters gets one short-lived read-only pod per side, placed on
the node of the pod already using it, so single-node volumes attach. Writes
out/compare.json (full results) and out/compare.csv (one row per PVC).
"""

import argparse
import concurrent.futures as cf
import csv
import datetime as dt
import json
import pathlib
import secrets
import subprocess
import sys
import time
from typing import Any

import config

HERE = pathlib.Path(__file__).parent
OUT = HERE / "out"
SIDES = ("source", "target")
CFG = config.Config(namespace="")
EXCLUDE_NODES: list[str] = []
META = False  # --meta: every scan keys files by size and modification time
TOO_LARGE = 1 << 40  # capacity at or above this is listed, not walked
DEADLINE_S = 600


def contexts() -> dict[str, str]:
    return {"source": CFG.source_context, "target": CFG.target_context}


def kubectl(
    side: str, *args: str, input_: str | None = None, check: bool = True
) -> str:
    p = subprocess.run(
        ["kubectl", "--context", contexts()[side], "-n", CFG.namespace, *args],
        input=input_,
        capture_output=True,
        text=True,
    )
    if check and p.returncode:
        raise RuntimeError(
            f"{contexts()[side]} kubectl {' '.join(args[:3])}: {p.stderr.strip()}"
        )
    return p.stdout


def quantity(q: str | None) -> int | None:
    if not q:
        return None
    units = {"Ki": 1 << 10, "Mi": 1 << 20, "Gi": 1 << 30, "Ti": 1 << 40, "Pi": 1 << 50}
    for u, m in units.items():
        if q.endswith(u):
            return int(float(q[:-2]) * m)
    return int(float(q))


def inventory(side: str) -> dict[str, Any]:
    pvcs = json.loads(kubectl(side, "get", "pvc", "-o", "json"))["items"]
    pods = json.loads(kubectl(side, "get", "pod", "-o", "json"))["items"]
    out = {}
    nodes: dict[str, set[str]] = {}
    for p in pods:
        if p["status"].get("phase") != "Running":
            continue
        for v in p["spec"].get("volumes", []):
            c = v.get("persistentVolumeClaim")
            if c:
                nodes.setdefault(c["claimName"], set()).add(p["spec"]["nodeName"])
    for pvc in pvcs:
        name = pvc["metadata"]["name"]
        if CFG.skipped(name):
            continue
        out[name] = {
            "storageClass": pvc["spec"].get("storageClassName") or "(static)",
            "capacity": quantity(
                pvc.get("status", {}).get("capacity", {}).get("storage")
            ),
            "accessMode": (pvc["spec"].get("accessModes") or ["?"])[0],
            "phase": pvc["status"].get("phase"),
            "nodes": sorted(nodes.get(name, [])),
        }
    return out


def pod_manifest(
    name: str,
    pvc: str,
    node: str | None,
    probe: bool = False,
    owner: tuple[int, int] | None = None,
    script: str = "scan.py",
    env: dict[str, str] | None = None,
    subpath: str = "",
) -> dict[str, Any]:
    spec: dict[str, Any] = {
        "restartPolicy": "Never",
        "terminationGracePeriodSeconds": 0,
        "tolerations": CFG.tolerations,
        "containers": [
            {
                "name": "scan",
                "image": CFG.scan_image,
                "command": [
                    "python3",
                    "-I",
                    "-c",
                    "import os; exec(os.environ['SCAN_PY'])",
                ],
                "env": [
                    {"name": "SCAN_PY", "value": (HERE / script).read_text()},
                    {"name": "SCAN_ROOT", "value": "/data"},
                    {"name": "DEADLINE_S", "value": str(DEADLINE_S)},
                    {"name": "PROBE", "value": "1" if probe else "0"},
                    *({"name": k, "value": v} for k, v in (env or {}).items()),
                ],
                # Geddes keeps root's default DAC_OVERRIDE; Geddes2 admission strips it.
                "securityContext": {
                    "runAsUser": owner[0] if owner else 0,
                    **({"runAsGroup": owner[1]} if owner else {}),
                    "allowPrivilegeEscalation": False,
                },
                "resources": {
                    "requests": {"cpu": "250m", "memory": "256Mi"},
                    "limits": {"cpu": "2", "memory": "1Gi"},
                },
                "volumeMounts": [
                    {
                        "name": "data",
                        "mountPath": "/data",
                        "readOnly": True,
                        **({"subPath": subpath} if subpath else {}),
                    }
                ],
            }
        ],
        "volumes": [
            {
                "name": "data",
                "persistentVolumeClaim": {"claimName": pvc, "readOnly": True},
            }
        ],
    }
    if node:
        spec["nodeName"] = node
    else:
        if CFG.node_selector:
            spec["nodeSelector"] = CFG.node_selector
        if EXCLUDE_NODES:
            spec["affinity"] = {
                "nodeAffinity": {
                    "requiredDuringSchedulingIgnoredDuringExecution": {
                        "nodeSelectorTerms": [
                            {
                                "matchExpressions": [
                                    {
                                        "key": "kubernetes.io/hostname",
                                        "operator": "NotIn",
                                        "values": EXCLUDE_NODES,
                                    }
                                ]
                            }
                        ]
                    }
                }
            }
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": name,
            "namespace": CFG.namespace,
            "labels": {"app": "pvc-compare-scan"},
        },
        "spec": spec,
    }


def scan(
    side: str,
    pvc: str,
    info: dict[str, Any],
    probe: bool = False,
    owner: tuple[int, int] | None = None,
    script: str = "scan.py",
    env: dict[str, str] | None = None,
    subpath: str = "",
) -> dict[str, Any]:
    name = f"pvc-compare-{pvc[:36].rstrip('-')}-{secrets.token_hex(3)}"
    if META:
        env = {**(env or {}), "META": "1"}
    # Only a single-node volume in use must be read on its node.
    node = (
        info["nodes"][0]
        if info["nodes"] and info["accessMode"] == "ReadWriteOnce"
        else None
    )
    kubectl(
        side,
        "apply",
        "-f",
        "-",
        input_=json.dumps(
            pod_manifest(name, pvc, node, probe, owner, script, env, subpath)
        ),
    )
    try:
        end = time.time() + DEADLINE_S + 300
        phase = ""
        while time.time() < end:
            phase = kubectl(
                side, "get", "pod", name, "-o", "jsonpath={.status.phase}", check=False
            )
            if phase in ("Succeeded", "Failed"):
                break
            waiting = kubectl(
                side,
                "get",
                "pod",
                name,
                "-o",
                "jsonpath={.status.containerStatuses[0].state.waiting.reason} {.spec.nodeName}",
                check=False,
            )
            if waiting.startswith(("ErrImagePull", "ImagePullBackOff")):
                return {
                    "error": f"cannot pull the image on node {waiting.split()[-1]}; use --exclude-node"
                }
            if waiting.startswith("CreateContainerConfigError"):
                return {
                    "error": f"cannot mount {subpath or 'the volume'}: is it there?"
                }
            time.sleep(5)
        logs = kubectl(side, "logs", name, check=False)
        if "BEGIN-SCAN" in logs:
            body = logs.split("BEGIN-SCAN", 1)[1].split("END-SCAN", 1)[0]
            parsed: dict[str, Any] = json.loads(body)
            return parsed
        why = kubectl(
            side,
            "get",
            "events",
            "--field-selector",
            f"involvedObject.name={name}",
            "-o",
            "jsonpath={.items[-1:].message}",
            check=False,
        )
        return {"error": f"pod {phase or 'pending'}: {(why or logs).strip()[-200:]}"}
    finally:
        kubectl(side, "delete", "pod", name, "--wait=false", check=False)


def rescan_owner(scan: dict[str, Any]) -> list[int] | None:
    owner = scan.get("blocked_owner") or [scan.get("root_uid"), scan.get("root_gid")]
    return owner if owner[0] else None


def status(row: dict[str, Any]) -> tuple[str, str]:
    a, b = row["source"], row["target"]
    if not a:
        return "target-only", "Only on Geddes2"
    if not b:
        return "missing", "No PVC on Geddes2"
    sa, sb = a.get("scan") or {}, b.get("scan") or {}
    if sa.get("probe") and empty_copy(b):
        return "missing", "Empty on Geddes2"
    if not sa or not sb:
        return "unscanned", "Not scanned (too large)" if a.get("tooLarge") or b.get(
            "tooLarge"
        ) else "Not scanned"
    if "error" in sa or "error" in sb:
        return "error", "Scan failed"
    if not (sa.get("complete") and sb.get("complete")):
        return "incomplete", "Scan ran out of time"
    if sa.get("unreadable") or sb.get("unreadable"):
        if sa["hash"] == sb["hash"] or not sb.get("files"):
            n = (sa.get("unreadable") or 0) + (sb.get("unreadable") or 0)
            return ("unverified" if sb.get("files") else "differs"), (
                f"Can't verify ({n} unreadable)" if sb.get("files") else "Differs"
            )
        return "differs", "Differs"
    if sa["hash"] == sb["hash"]:
        return "synced", "In sync"
    return "differs", "Differs"


COLUMNS = ["pvc", "status", "status_text", "scanned_at"] + [
    f"{side}_{k}"
    for side in SIDES
    for k in ("class", "capacity", "files", "bytes", "unreadable", "hash")
]


def flat_rows(doc: dict[str, Any]) -> list[dict[str, Any]]:
    """One flat row per PVC, as compare.csv holds it."""
    rows = []
    for r in doc["rows"]:
        row: dict[str, Any] = {
            "pvc": r["pvc"],
            "status": r["status"],
            "status_text": r["statusText"],
            "scanned_at": r["scannedAt"],
        }
        for side in SIDES:
            info = r.get(side) or {}
            s = info.get("scan") or {}
            row[f"{side}_class"] = info.get("storageClass")
            row[f"{side}_capacity"] = info.get("capacity")
            row[f"{side}_files"] = s.get("files")
            row[f"{side}_bytes"] = s.get("bytes")
            row[f"{side}_unreadable"] = s.get("unreadable")
            row[f"{side}_hash"] = s.get("hash") if s.get("complete") else None
        rows.append(row)
    return rows


def walk_targets(
    inv: dict[str, dict[str, Any]], names: list[str]
) -> list[tuple[str, str, dict[str, Any]]]:
    """(side, pvc, info) to fingerprint: only volumes on both clusters can match."""
    jobs = []
    for n in names:
        if not all(n in inv[side] for side in SIDES):
            continue
        for side in SIDES:
            info = inv[side][n]
            if (info["capacity"] or 0) >= TOO_LARGE:
                info["tooLarge"] = True
                continue
            jobs.append((side, n, info))
    return jobs


def empty_copy(info: dict[str, Any]) -> bool:
    s = info.get("scan") or {}
    return bool(s.get("complete")) and not s.get("files") and not s.get("dirs")


def compare_volumes(args: argparse.Namespace) -> None:
    inv = {side: inventory(side) for side in SIDES}
    names = sorted(set(inv["source"]) | set(inv["target"]))
    if args.only:
        names = [n for n in names if n in args.only]
    jobs = walk_targets(inv, names)

    def run(batch: list[tuple[Any, ...]]) -> None:
        with cf.ThreadPoolExecutor(args.parallel) as pool:
            futs = {pool.submit(scan, *j): j for j in batch}
            for f in cf.as_completed(futs):
                side, n, info = futs[f][:3]
                try:
                    info["scan"] = f.result()
                except Exception as e:  # noqa: BLE001
                    info["scan"] = {"error": str(e)[-200:]}
                s = info["scan"]
                what = (
                    "probe"
                    if s.get("probe")
                    else s.get("hash", s.get("error", ""))[:16]
                )
                print(
                    f"{contexts()[side]:10} {n:32} {what} files={s.get('files')} "
                    f"unreadable={s.get('unreadable')} {s.get('seconds')}s",
                    file=sys.stderr,
                )

    # Geddes2 first: a Geddes volume whose copy is empty is only probed, not walked.
    run([(c, n, i, False) for c, n, i in jobs if c == "target"])
    # Root on Geddes2 has no DAC_READ_SEARCH: a volume with private entries is read
    # again as the owner of most of them.
    run(
        [
            (c, n, i, False, tuple(owner))
            for c, n, i in jobs
            if c == "target"
            and (i.get("scan") or {}).get("unreadable")
            and (owner := rescan_owner(i["scan"]))
        ]
    )
    run([(c, n, i, empty_copy(inv["target"][n])) for c, n, i in jobs if c == "source"])

    out_path = pathlib.Path(args.out or OUT / "compare.json")
    rows = {}
    if args.merge and out_path.exists():
        rows = {r["pvc"]: r for r in json.loads(out_path.read_text())["rows"]}
    now = dt.datetime.now(dt.UTC).isoformat(timespec="seconds")
    states = read_ledger()
    for n in names:
        row = {
            "pvc": n,
            "source": inv["source"].get(n),
            "target": inv["target"].get(n),
            "scannedAt": now,
        }
        row["status"], row["statusText"] = status(row)
        if states.get((n, "")) == "staged" and row["status"] != "synced":
            row["status"], row["statusText"] = (
                "staged",
                "Staged; a commit puts it in place",
            )
        rows[n] = row
    doc: dict[str, Any] = {
        "generatedAt": now,
        "contexts": contexts(),
        "rows": [rows[k] for k in sorted(rows)],
    }
    write(out_path, doc, flat_rows(doc), COLUMNS)
    summarize(r["status"] for r in doc["rows"])


def ledger_states(lines: list[str]) -> dict[tuple[str, str], str]:
    """{(pvc, subpath): "committed" | "staged"} from the ledger's latest run of each target.

    A committed run that verified is "committed"; a run without --commit that
    finished copying is "staged" until a commit, an abort or a reset follows."""
    out: dict[tuple[str, str], str] = {}
    for line in lines:
        r = json.loads(line)
        target = (r.get("pvc", ""), r.get("subpath", ""))
        res = r.get("result")
        if isinstance(res, str) and res.startswith("failed"):
            continue
        if r.get("abort"):
            out.pop(target, None)
        elif r.get("commit") and res == "ok":
            out[target] = "committed"
        elif not r.get("commit") and res in ("ok", "staged"):
            out[target] = "staged"
    return out


def read_ledger() -> dict[tuple[str, str], str]:
    ledger = OUT / "migrations.jsonl"
    return ledger_states(ledger.read_text().splitlines()) if ledger.exists() else {}


DIR_COLUMNS = ["path", "status", "status_text", "idle_days"] + [
    f"{side}_{k}" for side in SIDES for k in ("bytes", "entries", "owner", "mode")
]


def dir_rows(
    listings: dict[str, dict[str, Any]], states: dict[str, str], now: float
) -> list[dict[str, Any]]:
    """One row per directory at the listing depth, on either cluster.

    A directory is in sync when a committed migrate.py --subpath run verified
    it and its totals, owner and mode still agree on both clusters. One whose
    latest run copied without committing is staged."""
    by = {side: {d["path"]: d for d in listings[side]["dirs"]} for side in SIDES}
    rows = []
    for path in sorted(set(by["source"]) | set(by["target"])):
        a, b = by["source"].get(path), by["target"].get(path)

        def key(d: dict[str, Any]) -> tuple[Any, ...]:
            return (d.get("rbytes"), d.get("rentries"), d["uid"], d["gid"], d["mode"])

        if not a:
            st, text = "target-only", "Only on Geddes2"
        elif not b:
            st, text = "missing", "Missing on Geddes2"
        elif states.get(path) == "staged":
            st, text = "staged", "Staged; a commit puts it in place"
        elif "error" in a or "error" in b:
            st, text = "error", (a.get("error") or b.get("error"))
        elif key(a) != key(b):
            st, text = "differs", "Differs"
        elif states.get(path) == "committed":
            st, text = "synced", "In sync"
        else:
            st, text = "unverified", "Same totals, not verified by a migration"
        row: dict[str, Any] = {
            "path": path,
            "status": st,
            "status_text": text,
            "idle_days": round((now - a["rctime"]) / 86400)
            if a and "rctime" in a
            else None,
        }
        for side, d in (("source", a), ("target", b)):
            row[f"{side}_bytes"] = d.get("rbytes") if d else None
            row[f"{side}_entries"] = d.get("rentries") if d else None
            row[f"{side}_owner"] = f"{d['uid']}:{d['gid']}" if d else None
            row[f"{side}_mode"] = d["mode"] if d else None
        rows.append(row)
    return rows


def unaccounted(listing: dict[str, Any]) -> int:
    """Bytes under the volume root that no listed directory or loose entry holds."""
    held = sum(d.get("rbytes", 0) for d in listing["dirs"]) + sum(
        e["bytes"] for e in listing["loose"]
    )
    return int(listing["root"].get("rbytes", 0)) - held


def compare_directories(args: argparse.Namespace) -> None:
    pvc = args.directories
    inv = {side: inventory(side) for side in SIDES}
    listings: dict[str, dict[str, Any]] = {}
    for side in SIDES:
        if pvc not in inv[side]:
            listings[side] = {"root": {}, "dirs": [], "loose": [], "errors": []}
            continue
        r = scan(
            side, pvc, inv[side][pvc], script="dirs.py", env={"DEPTH": str(args.depth)}
        )
        if "error" in r:
            sys.exit(f"{contexts()[side]}: {r['error']}")
        listings[side] = r
    states = {sub: s for (p, sub), s in read_ledger().items() if p == pvc and sub}
    rows = dir_rows(listings, states, time.time())
    now = dt.datetime.now(dt.UTC).isoformat(timespec="seconds")
    doc = {
        "generatedAt": now,
        "pvc": pvc,
        "depth": args.depth,
        "contexts": contexts(),
        "listings": listings,
        "rows": rows,
    }
    write(
        pathlib.Path(args.out or OUT / f"directories-{pvc}.json"),
        doc,
        rows,
        DIR_COLUMNS,
    )
    for side in SIDES:
        lst = listings[side]
        if lst["root"]:
            print(
                f"{contexts()[side]}: {len(lst['dirs'])} directories at depth {args.depth}, "
                f"{lst['root'].get('rbytes', 0) / 2**30:,.1f} GiB; bytes outside them: {unaccounted(lst):,}; "
                f"unreadable: {len(lst['errors'])}",
                file=sys.stderr,
            )
    summarize(r["status"] for r in rows)


def write(
    path: pathlib.Path,
    doc: dict[str, Any],
    rows: list[dict[str, Any]],
    columns: list[str],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, indent=1))
    with path.with_suffix(".csv").open("w", newline="") as f:
        w = csv.DictWriter(f, columns)
        w.writeheader()
        w.writerows(rows)
    print(path)
    print(path.with_suffix(".csv"))


def summarize(statuses: Any) -> None:
    counts: dict[str, int] = {}
    for s in statuses:
        counts[s] = counts.get(s, 0) + 1
    print(
        ", ".join(f"{k}: {v}" for k, v in sorted(counts.items())) or "nothing found",
        file=sys.stderr,
    )


PATH_COLUMNS = ["path", "status", "status_text", "scanned_at"] + [
    f"{side}_{k}" for side in SIDES for k in ("files", "bytes", "unreadable", "hash")
]


def compare_paths(args: argparse.Namespace) -> None:
    """Fingerprint chosen directories of one PVC on both clusters, each by itself."""
    pvc, dirs = args.paths[0], [check_dir(d) for d in args.paths[1:]]
    inv = {side: inventory(side) for side in SIDES}
    for side in SIDES:
        if pvc not in inv[side]:
            sys.exit(f"{contexts()[side]}: no PVC {pvc}")
    env: dict[str, str] = {}
    jobs = [(side, d) for d in dirs for side in SIDES]
    found: dict[tuple[str, str], dict[str, Any]] = {}

    def one(side: str, d: str, owner: tuple[int, int] | None = None) -> None:
        try:
            found[(side, d)] = scan(
                side, pvc, inv[side][pvc], owner=owner, env=env, subpath=d
            )
        except Exception as e:  # noqa: BLE001
            found[(side, d)] = {"error": str(e)[-200:]}

    with cf.ThreadPoolExecutor(args.parallel) as pool:
        list(pool.map(lambda j: one(*j), jobs))
        # Root on Geddes2 has no DAC_READ_SEARCH: read private entries as their owner.
        again = [
            (d, tuple(owner))
            for d in dirs
            if (found[("target", d)] or {}).get("unreadable")
            and (owner := rescan_owner(found[("target", d)]))
        ]
        list(pool.map(lambda j: one("target", j[0], j[1]), again))

    now = dt.datetime.now(dt.UTC).isoformat(timespec="seconds")
    out_path = pathlib.Path(args.out or OUT / f"paths-{pvc}.json")
    rows: dict[str, dict[str, Any]] = {}
    if args.merge and out_path.exists():
        rows = {r["path"]: r for r in json.loads(out_path.read_text())["rows"]}
    for d in dirs:
        a, b = found[("source", d)], found[("target", d)]
        st, text = status({"source": {"scan": a}, "target": {"scan": b}})
        row: dict[str, Any] = {
            "path": d,
            "status": st,
            "status_text": text,
            "scanned_at": now,
        }
        for side, s in (("source", a), ("target", b)):
            row[f"{side}_files"] = s.get("files")
            row[f"{side}_bytes"] = s.get("bytes")
            row[f"{side}_unreadable"] = s.get("unreadable")
            row[f"{side}_hash"] = s.get("hash") if s.get("complete") else None
        rows[d] = row
    doc = {
        "generatedAt": now,
        "pvc": pvc,
        "meta": args.meta,
        "contexts": contexts(),
        "rows": [rows[k] for k in sorted(rows)],
    }
    write(out_path, doc, doc["rows"], PATH_COLUMNS)
    summarize(rows[d]["status"] for d in dirs)


def check_dir(path: str) -> str:
    """A directory below the volume root, normalized; refuses absolute paths and '..'."""
    parts = [p for p in path.split("/") if p not in ("", ".")]
    if path.startswith("/") or ".." in parts or not parts:
        raise SystemExit(f"directories must be relative to the volume root: {path}")
    return "/".join(parts)


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument(
        "--config",
        help=f"TOML settings (default: ${config.ENV}, else ./migration.toml)",
    )
    ap.add_argument("--only", nargs="*", help="compare only these PVCs")
    ap.add_argument(
        "--merge", action="store_true", help="keep the other rows already in --out"
    )
    ap.add_argument(
        "--directories",
        metavar="NAME",
        help="list one CephFS PVC's directories on both clusters instead",
    )
    ap.add_argument(
        "--depth",
        type=int,
        default=1,
        help="with --directories: list directories at this depth",
    )
    ap.add_argument(
        "--paths",
        nargs="+",
        metavar=("NAME", "DIR"),
        help="fingerprint these directories of one PVC on both clusters instead",
    )
    ap.add_argument(
        "--meta",
        action="store_true",
        help="key files by size and modification time, not contents: no file is read",
    )
    ap.add_argument("--out", help="the JSON to write; a CSV is written beside it")
    ap.add_argument(
        "--exclude-node",
        action="append",
        default=[],
        help="keep scan pods off this node",
    )
    ap.add_argument("--parallel", type=int, default=16, help="scan pods at a time")
    args = ap.parse_args()
    global CFG, META
    CFG = config.load(args.config)
    META = args.meta
    EXCLUDE_NODES.extend(CFG.exclude_nodes + args.exclude_node)
    if args.paths:
        if len(args.paths) < 2:
            ap.error("--paths takes a PVC and at least one directory")
        compare_paths(args)
    elif args.directories:
        compare_directories(args)
    else:
        compare_volumes(args)


if __name__ == "__main__":
    main()
