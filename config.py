"""Settings shared by migrate.py and compare.py, read from a TOML file."""

import dataclasses
import fnmatch
import os
import pathlib
import tomllib
from typing import Any

REGISTRY = "geddes2-registry.rcac.purdue.edu/dockerhub-proxy-cache/library"
ENV = "GEDDES2_MIGRATION_CONFIG"


@dataclasses.dataclass
class Config:
    namespace: str
    source_context: str = "geddes"
    target_context: str = "geddes2"
    image: str = f"{REGISTRY}/alpine:3.24"
    scan_image: str = f"{REGISTRY}/python:3.12.16-slim"
    load_balancer_pool: str = "geddes-private-pool"
    node_selector: dict[str, str] = dataclasses.field(default_factory=dict)
    tolerations: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    exclude_nodes: list[str] = dataclasses.field(default_factory=list)
    skip: list[str] = dataclasses.field(default_factory=list)
    storage_classes: dict[str, str] = dataclasses.field(default_factory=dict)
    targets: list[dict[str, Any]] = dataclasses.field(default_factory=list)

    def skipped(self, pvc: str) -> bool:
        return any(fnmatch.fnmatchcase(pvc, p) for p in self.skip)

    def target_rule(self, pvc: str) -> dict[str, Any]:
        """The first [[targets]] entry whose `match` pattern names this PVC, or {}."""
        return next(
            (t for t in self.targets if fnmatch.fnmatchcase(pvc, t["match"])), {}
        )


TARGET_KEYS = {"match", "size", "storage_class", "access_modes"}


def parse(doc: dict[str, Any]) -> Config:
    known = {f.name for f in dataclasses.fields(Config)}
    unknown = sorted(set(doc) - known)
    if unknown:
        raise SystemExit(f"unknown setting(s) in the config: {', '.join(unknown)}")
    if not doc.get("namespace"):
        raise SystemExit("the config must set `namespace`")
    for t in doc.get("targets", []):
        if "match" not in t or set(t) - TARGET_KEYS:
            raise SystemExit(
                f"each [[targets]] needs `match` and only {sorted(TARGET_KEYS)}: {t}"
            )
    return Config(**doc)


def load(path: str | None) -> Config:
    """--config, else $GEDDES2_MIGRATION_CONFIG, else ./migration.toml."""
    p = pathlib.Path(path or os.environ.get(ENV) or "migration.toml")
    if not p.exists():
        raise SystemExit(
            f"no config at {p}: copy migration.example.toml there, or pass --config"
        )
    with p.open("rb") as f:
        return parse(tomllib.load(f))
