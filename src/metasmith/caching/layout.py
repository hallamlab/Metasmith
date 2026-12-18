# One definition of where a cache entry lives, for four readers that must agree:
# compile (emits a hit's path into the generated workflow), promote (writes the
# entry), telemetry (reads back `logs/`), and ops (lists and prunes). A shard
# scheme is the kind of thing that gets "improved" in one place, and the failure
# mode is a silent cache miss rather than an error.
#
# Deliberately pathlib-only, so this is safe to import at module scope from
# anywhere: `caching.store` drags in sqlite and CBOR.
#
# `imported/` is keyed by a leaf instance_id rather than a cache key and is a
# separate namespace under the same root. It only looks like the same layout.
from __future__ import annotations

from pathlib import Path

CACHE_DIR_NAME = "task_cache"

OUT_DIR_NAME = "out"
LOGS_DIR_NAME = "logs"
MANIFEST_NAME = "manifest.cbor"

IMPORTED_DIR_NAME = "imported"
STAGING_DIR_NAME = "staging"
# Touched the first time a run deletes a product from a shard (`leases.delete`),
# so a run on a store that has never lost one skips the probe pass.
GHOSTS_MARK = ".ghosts"
# Names the store's sqlite journal mode. WAL needs memory shared between every process that
# opens the store, which NFS and Docker Desktop's shared folders do not give: the drivers fail
# with "locking protocol", or the file is corrupted. A file and not an env var, because steps
# run in containers with a clean env.
JOURNAL_MODE_MARK = "journal_mode"

_SHARD_PREFIX_LEN = 2


def default_cache_root(agent_home: Path) -> Path:
    return Path(agent_home) / CACHE_DIR_NAME


def journal_mode(cache_root: Path) -> str:
    mark = Path(cache_root) / JOURNAL_MODE_MARK
    return mark.read_text().strip() if mark.exists() else "WAL"


def shard_dir(cache_root: Path, key_hex: str) -> Path:
    return (
        Path(cache_root) / key_hex[:_SHARD_PREFIX_LEN] / key_hex[_SHARD_PREFIX_LEN:]
    )


def out_dir(shard: Path) -> Path:
    return Path(shard) / OUT_DIR_NAME


def logs_dir(shard: Path) -> Path:
    return Path(shard) / LOGS_DIR_NAME


def imported_shard_dir(cache_root: Path, instance_id_hex: str) -> Path:
    return shard_dir(Path(cache_root) / IMPORTED_DIR_NAME, instance_id_hex)


def staging_dir(cache_root: Path, transform_name: str, member: str) -> Path:
    return Path(cache_root) / STAGING_DIR_NAME / transform_name / member
