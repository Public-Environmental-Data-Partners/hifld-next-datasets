"""Dagster definitions: assets, asset checks, resources, and sensors."""

from __future__ import annotations

import logging
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Iterable

from dagster import (
    Definitions,
    SensorResult,
    sensor,
)

from dagster_hifld.assets import hifld_dataset_assets
from dagster_hifld.checks import hifld_asset_checks
from dagster_hifld.mirrored_versions import MIRROR_MANIFEST_PATH, is_mirrored_version_name
from dagster_hifld.partitions import (
    PUBLISH_PARTITION_NAME,
    PUBLISH_PARTITIONS,
    SEMVER_VERSION_RE,
    build_publish_partition_key,
    parse_staging_collections,
)
from dagster_hifld.resources import (
    PublishedStorageResource,
    StagingStorageResource,
)
from dagster_hifld.source_formats import (
    CANONICAL_SOURCE_FORMAT_DIRS,
    discover_legacy_unknown_shapefile,
    discover_legacy_unknown_shapefile_keys,
)

_SOURCE_FORMAT_DIRS = CANONICAL_SOURCE_FORMAT_DIRS
_STAGED_DISCOVERY_FORMAT_DIRS = CANONICAL_SOURCE_FORMAT_DIRS | {"unknown"}
logger = logging.getLogger(__name__)
MAX_SENSOR_RUN_REQUESTS_PER_TICK = int(
    os.environ.get("HIFLD_SENSOR_MAX_RUN_REQUESTS_PER_TICK", "25")
)
MAX_SENSOR_DATASETS_PER_TICK = int(
    os.environ.get("HIFLD_SENSOR_MAX_DATASETS_PER_TICK", "100")
)
MAX_SENSOR_GCS_LIST_WORKERS = int(
    os.environ.get("HIFLD_SENSOR_GCS_LIST_WORKERS", "32")
)


def _step_resources() -> dict[str, dict[str, str]]:
    resources = {
        "requests": {
            "cpu": "4",
            "memory": "48Gi",
            "ephemeral-storage": "10Gi",
        },
        "limits": {
            "cpu": "8",
            "memory": "64Gi",
            "ephemeral-storage": "10Gi",
        },
    }
    if os.environ.get("HIFLD_SHADOW_MANUAL_ONLY") != "1":
        return resources

    env_names = {
        "requests.cpu": "HIFLD_SHADOW_STEP_CPU_REQUEST",
        "requests.memory": "HIFLD_SHADOW_STEP_MEMORY_REQUEST",
        "requests.ephemeral-storage": "HIFLD_SHADOW_STEP_EPHEMERAL_STORAGE_REQUEST",
        "limits.cpu": "HIFLD_SHADOW_STEP_CPU_LIMIT",
        "limits.memory": "HIFLD_SHADOW_STEP_MEMORY_LIMIT",
        "limits.ephemeral-storage": "HIFLD_SHADOW_STEP_EPHEMERAL_STORAGE_LIMIT",
    }
    for path, env_name in env_names.items():
        value = os.environ.get(env_name)
        if value:
            scope, key = path.split(".", 1)
            resources[scope][key] = value
    return resources


def _step_scratch_storage() -> str:
    if os.environ.get("HIFLD_SHADOW_MANUAL_ONLY") == "1":
        value = os.environ.get("HIFLD_SHADOW_STEP_SCRATCH_STORAGE")
        if value:
            return value
    # Production default remains the original inline value: "storage": "250Gi".
    return "250Gi"


def _default_executor():
    if not os.environ.get("KUBERNETES_SERVICE_HOST"):
        return None

    from dagster_k8s import k8s_job_executor

    return k8s_job_executor.configured(
        {
            "max_concurrent": 1,
            "step_k8s_config": {
                "container_config": {
                    "volume_mounts": [
                        {
                            "name": "dagster-step-scratch",
                            "mount_path": "/tmp",
                        }
                    ],
                    "resources": _step_resources(),
                },
                "pod_spec_config": {
                    "volumes": [
                        {
                            "name": "dagster-step-scratch",
                            "ephemeral": {
                                "volumeClaimTemplate": {
                                    "spec": {
                                        "accessModes": ["ReadWriteOnce"],
                                        "storageClassName": "dynamic-rwo",
                                        "resources": {
                                            "requests": {
                                                "storage": _step_scratch_storage(),
                                            }
                                        },
                                    }
                                }
                            },
                        }
                    ],
                },
                "pod_template_spec_metadata": {
                    "annotations": {
                        "cluster-autoscaler.kubernetes.io/safe-to-evict": "false",
                    },
                },
                "job_spec_config": {
                    "ttl_seconds_after_finished": 120,
                },
            },
        }
    )


def _iter_staged_version_paths(storage: StagingStorageResource):
    prefix = storage.prefix.strip("/")
    if storage.use_local or not storage.bucket:
        root = Path(storage.local_dir).resolve()
        if prefix:
            root = root / prefix
        if not root.exists():
            return
        for dataset_dir in root.iterdir():
            if not dataset_dir.is_dir():
                continue
            for file_dir in dataset_dir.iterdir():
                if not file_dir.is_dir():
                    continue
                for version_dir in file_dir.iterdir():
                    if not version_dir.is_dir():
                        continue
                    if (
                        is_mirrored_version_name(version_dir.name)
                        and (version_dir / MIRROR_MANIFEST_PATH).is_file()
                    ):
                        yield dataset_dir.name, file_dir.name, version_dir.name
                        continue
                    if not SEMVER_VERSION_RE.match(version_dir.name):
                        continue
                    format_dirs = {
                        child.name for child in version_dir.iterdir() if child.is_dir()
                    }
                    if format_dirs & _SOURCE_FORMAT_DIRS:
                        yield dataset_dir.name, file_dir.name, version_dir.name
                        continue
                    if "unknown" in format_dirs:
                        try:
                            legacy_source = discover_legacy_unknown_shapefile(
                                version_dir / "unknown"
                            )
                        except ValueError as exc:
                            logger.warning(
                                "Skipping invalid legacy source %s: %s",
                                version_dir / "unknown",
                                exc,
                            )
                            continue
                        if legacy_source is not None:
                            yield dataset_dir.name, file_dir.name, version_dir.name
        return

    yield from _iter_validated_gcs_staged_versions(
        _iter_gcs_staged_source_object_names(storage.bucket, prefix)
    )


def _iter_validated_gcs_staged_versions(
    object_names: Iterable[str],
):
    keys_by_version: dict[tuple[str, str, str], list[str]] = {}
    formats_by_version: dict[tuple[str, str, str], set[str]] = {}
    mirrored_versions: list[tuple[str, str, str]] = []
    for rel in object_names:
        parts = [part for part in rel.split("/") if part]
        if len(parts) < 5:
            continue
        dataset_slug, file_slug, version, format_dir = parts[:4]
        if "/".join(parts[3:]) == MIRROR_MANIFEST_PATH and is_mirrored_version_name(version):
            mirrored_versions.append((dataset_slug, file_slug, version))
            continue
        if not SEMVER_VERSION_RE.match(version):
            continue
        if format_dir not in _STAGED_DISCOVERY_FORMAT_DIRS:
            continue
        candidate = (dataset_slug, file_slug, version)
        keys_by_version.setdefault(candidate, []).append(rel)
        formats_by_version.setdefault(candidate, set()).add(format_dir)

    yield from dict.fromkeys(mirrored_versions)
    for candidate, formats in formats_by_version.items():
        if candidate in mirrored_versions:
            continue
        if formats & _SOURCE_FORMAT_DIRS:
            yield candidate
            continue
        try:
            legacy_keys = discover_legacy_unknown_shapefile_keys(
                key for key in keys_by_version[candidate] if "/unknown/" in key
            )
        except ValueError as exc:
            logger.warning(
                "Skipping invalid legacy source %s/%s/%s/unknown: %s",
                *candidate,
                exc,
            )
            continue
        if legacy_keys:
            yield candidate


def _discovery_globs(dataset_glob_prefix: str) -> list[str]:
    """Server-side globs for staged sources plus mirrored-version manifests."""
    return [
        *(
            f"{dataset_glob_prefix}*/v*.*.*/{format_dir}/**"
            for format_dir in sorted(_STAGED_DISCOVERY_FORMAT_DIRS)
        ),
        f"{dataset_glob_prefix}*/v*/{MIRROR_MANIFEST_PATH}",
    ]


def _iter_gcs_staged_source_object_names(bucket: str, prefix: str):
    """Yield source object names using server-side glob filters when available."""
    try:
        from google.cloud import storage as gcs_storage

        client = gcs_storage.Client()
        prefix_arg = f"{prefix.rstrip('/')}/" if prefix else None
        for glob in _discovery_globs(f"{prefix_arg or ''}*/"):
            for blob in client.list_blobs(
                bucket,
                prefix=prefix_arg,
                match_glob=glob,
            ):
                name = blob.name
                if prefix_arg and name.startswith(prefix_arg):
                    name = name[len(prefix_arg):]
                yield name.strip("/")
        return
    except TypeError:
        pass
    except Exception:
        return

    import gcsfs

    fs = gcsfs.GCSFileSystem()
    root = f"{bucket}/{prefix}" if prefix else bucket
    for path in fs.find(root, maxdepth=5):
        rel = path.replace(f"{bucket}/", "", 1).strip("/")
        if prefix and rel.startswith(prefix):
            rel = rel[len(prefix):].strip("/")
        yield rel


def _gcs_dataset_slugs(bucket: str, prefix: str) -> list[str]:
    from google.cloud import storage as gcs_storage

    client = gcs_storage.Client()
    prefix_arg = f"{prefix.rstrip('/')}/" if prefix else ""
    iterator = client.list_blobs(bucket, prefix=prefix_arg, delimiter="/")
    slugs: set[str] = set()
    for page in iterator.pages:
        for child_prefix in page.prefixes:
            rel = child_prefix
            if prefix_arg and rel.startswith(prefix_arg):
                rel = rel[len(prefix_arg):]
            slug = rel.strip("/").split("/", 1)[0]
            if slug:
                slugs.add(slug)
    return sorted(slugs)


def _iter_gcs_staged_source_object_names_for_datasets(
    bucket: str,
    prefix: str,
    dataset_slugs: list[str],
):
    from google.cloud import storage as gcs_storage

    if not dataset_slugs:
        return
    client = gcs_storage.Client()
    worker_count = max(1, min(MAX_SENSOR_GCS_LIST_WORKERS, len(dataset_slugs)))
    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        for object_names in executor.map(
            lambda dataset_slug: list(
                _iter_gcs_staged_source_object_names_for_dataset(
                    client,
                    bucket,
                    prefix,
                    dataset_slug,
                )
            ),
            dataset_slugs,
        ):
            yield from object_names


def _iter_gcs_staged_source_object_names_for_dataset(
    client,
    bucket: str,
    prefix: str,
    dataset_slug: str,
):
    prefix_arg = f"{prefix.rstrip('/')}/" if prefix else ""
    dataset_prefix = f"{prefix_arg}{dataset_slug}/"
    for glob in _discovery_globs(dataset_prefix):
        for blob in client.list_blobs(
            bucket,
            prefix=dataset_prefix,
            match_glob=glob,
        ):
            name = blob.name
            if prefix_arg and name.startswith(prefix_arg):
                name = name[len(prefix_arg):]
            yield name.strip("/")


def _iter_staged_version_paths_for_gcs_tick(
    storage: StagingStorageResource,
    cursor: str | None,
) -> tuple[list[tuple[str, str, str]], str]:
    prefix = storage.prefix.strip("/")
    dataset_slugs = _gcs_dataset_slugs(storage.bucket or "", prefix)
    if not dataset_slugs:
        return [], "0"
    start = int(cursor or "0")
    if start >= len(dataset_slugs):
        start = 0
    end = min(start + MAX_SENSOR_DATASETS_PER_TICK, len(dataset_slugs))
    next_cursor = "0" if end >= len(dataset_slugs) else str(end)
    selected_slugs = dataset_slugs[start:end]

    versions = list(
        _iter_validated_gcs_staged_versions(
            _iter_gcs_staged_source_object_names_for_datasets(
                storage.bucket or "",
                prefix,
                selected_slugs,
            )
        )
    )
    return versions, next_cursor


@sensor(name="version_discovery_sensor", minimum_interval_seconds=300)
def version_discovery_sensor(context):
    staging_storage = StagingStorageResource.from_env()
    configured = os.environ.get("HIFLD_STAGING_COLLECTIONS")
    collections = list(parse_staging_collections(configured)) if configured else [None]
    staged_versions: list[tuple[str, str, str, str | None]] = []
    next_cursor = context.cursor
    if len(collections) > 1 and not staging_storage.use_local and staging_storage.bucket:
        cursor_parts = (context.cursor or "").split(":")
        if len(cursor_parts) == 3 and cursor_parts[0] == "collections":
            try:
                collection_index = int(cursor_parts[1])
                dataset_offset = int(cursor_parts[2])
                if collection_index < 0 or dataset_offset < 0:
                    raise ValueError("Negative collection cursor")
                dataset_cursor = str(dataset_offset)
            except ValueError:
                collection_index, dataset_cursor = 0, "0"
        else:
            collection_index, dataset_cursor = 0, "0"
        if collection_index >= len(collections):
            collection_index, dataset_cursor = 0, "0"
        collection = collections[collection_index]
        scoped_storage = staging_storage.model_copy(update={"prefix": collection})
        versions, next_dataset_cursor = _iter_staged_version_paths_for_gcs_tick(
            scoped_storage, dataset_cursor
        )
        staged_versions.extend((*version, collection) for version in versions)
        next_collection_index = (
            (collection_index + 1) % len(collections)
            if next_dataset_cursor == "0"
            else collection_index
        )
        next_cursor = f"collections:{next_collection_index}:{next_dataset_cursor}"
        collections = []
    for collection in collections:
        scoped_storage = (
            staging_storage.model_copy(update={"prefix": collection})
            if collection is not None
            else staging_storage
        )
        if not scoped_storage.use_local and scoped_storage.bucket:
            scan_cursor = context.cursor
            if scan_cursor is not None and not scan_cursor.isdigit():
                scan_cursor = "0"
            versions, next_cursor = _iter_staged_version_paths_for_gcs_tick(
                scoped_storage, scan_cursor
            )
        else:
            versions = list(_iter_staged_version_paths(scoped_storage) or [])
        staged_versions.extend((*version, collection) for version in versions)

    existing_partition_keys = set(
        context.instance.get_dynamic_partitions(PUBLISH_PARTITION_NAME)
    )
    partition_keys_to_add: list[str] = []
    for dataset_slug, file_slug, version, collection in staged_versions:
        partition_key = build_publish_partition_key(
            dataset_slug, file_slug, version, collection=collection
        )
        if partition_key not in existing_partition_keys:
            partition_keys_to_add.append(partition_key)

    dynamic_partitions_requests = (
        [PUBLISH_PARTITIONS.build_add_request(partition_keys_to_add)]
        if partition_keys_to_add
        else []
    )
    return SensorResult(
        skip_reason=f"Discovered {len(partition_keys_to_add)} new publish partitions.",
        dynamic_partitions_requests=dynamic_partitions_requests,
        cursor=next_cursor,
    )


def _configured_sensors():
    if os.environ.get("HIFLD_SHADOW_MANUAL_ONLY") == "1":
        return []
    return [version_discovery_sensor]


defs = Definitions(
    assets=hifld_dataset_assets,
    asset_checks=hifld_asset_checks,
    sensors=_configured_sensors(),
    executor=_default_executor(),
    resources={
        "staging_storage": StagingStorageResource.from_env(),
        "published_storage": PublishedStorageResource.from_env(),
    },
)
