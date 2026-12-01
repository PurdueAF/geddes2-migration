"""List the directories at DEPTH of one mounted CephFS volume, with CephFS's own totals.

Runs inside a pod with the PVC mounted read-only at ROOT. CephFS keeps a
recursive byte count, entry count and last-change time on every directory
(the ceph.dir.rbytes, rentries and rctime extended attributes), so nothing
below DEPTH is walked. Entries that are not directories, at every level above
DEPTH, are totalled per parent so the listing accounts for every byte.
Prints one JSON document between BEGIN-SCAN / END-SCAN markers.
"""

import json
import os
import stat
from typing import Any

ROOT = os.environ.get("SCAN_ROOT", "/data")
DEPTH = int(os.environ.get("DEPTH", "1"))


def rstats(path: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key in ("rbytes", "rentries", "rctime"):
        try:
            raw = os.getxattr(path, "ceph.dir." + key).decode().strip("\0")  # type: ignore[attr-defined,unused-ignore]  # Linux-only
        except (OSError, AttributeError) as e:  # not CephFS, or no xattrs on this OS
            return {"error": f"ceph.dir.{key}: {getattr(e, 'strerror', None) or e}"}
        out[key] = float(raw) if key == "rctime" else int(raw)
    return out


def listing(root: str, depth: int) -> dict[str, Any]:
    dirs: list[dict[str, Any]] = []
    loose: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []
    stack = [("", 1)]
    while stack:
        rel, d = stack.pop()
        try:
            entries = list(os.scandir(os.path.join(root, rel) if rel else root))
        except OSError as err:
            errors.append({"path": rel, "error": err.strerror or str(err)})
            continue
        files = size = 0
        for e in entries:
            st = e.stat(follow_symlinks=False)
            path = f"{rel}/{e.name}" if rel else e.name
            if not stat.S_ISDIR(st.st_mode):
                files += 1
                size += st.st_size if stat.S_ISREG(st.st_mode) else 0
            elif d < depth:
                stack.append((path, d + 1))
            else:
                dirs.append(
                    {
                        "path": path,
                        "uid": st.st_uid,
                        "gid": st.st_gid,
                        "mode": oct(stat.S_IMODE(st.st_mode)),
                        **rstats(e.path),
                    }
                )
        if files:
            loose.append({"path": rel, "entries": files, "bytes": size})
    return {
        "root": rstats(root),
        "dirs": sorted(dirs, key=lambda r: r["path"]),
        "loose": loose,
        "errors": errors,
    }


if __name__ == "__main__":
    doc = listing(ROOT, DEPTH)
    print("BEGIN-SCAN")
    print(json.dumps(doc))
    print("END-SCAN", flush=True)
