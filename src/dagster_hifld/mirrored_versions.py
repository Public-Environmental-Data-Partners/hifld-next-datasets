"""Versions mirrored verbatim from an upstream immutable object store.

A mirrored version keeps its upstream file layout and version ID. Its ingest
writes `metadata/mirror_manifest.json` after every object is copied, so the
manifest also marks a complete copy. Catalog and publish read only what they
need from such versions and never delete or rewrite upstream files.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
from collections import Counter
from pathlib import Path, PurePosixPath
from typing import Any, Iterable, Mapping
from urllib.parse import unquote, urlparse

from google.cloud import storage as gcs_storage
from PIL import Image

from dagster_hifld.partitions import SEMVER_VERSION_RE, TIMESTAMP_VERSION_RE
from dagster_hifld.resources import StagingStorageResource, _gcs_client

MIRROR_MANIFEST_PATH = "metadata/mirror_manifest.json"
UPSTREAM_STATUS_PATH = "metadata/upstream_status.json"
HIFLD_MANAGED_VERSION_PATHS = frozenset(
    {
        MIRROR_MANIFEST_PATH,
        UPSTREAM_STATUS_PATH,
        "metadata/quality_manifest.json",
        "metadata/data_dictionary.json",
        "metadata/geoparquet_layout.json",
    }
)
ARCHIVE_ONLY_SKIP_REASON = "archive_only_version"
ALLOW_UNPUBLISHABLE_ENV = "HIFLD_PUBLISH_UNPUBLISHABLE_MIRRORS"
ARCHIVE_HEADER_SAMPLE_LIMIT = 25
UPSTREAM_STORAGE = "upstream"
_HEADER_READ_BYTES = 1024 * 1024
_ZARR_METADATA_FILES = (".zmetadata", "zarr.json")
GROUPED_ASSET_PARENTS = ("preview",)


def is_mirrored_version_name(version: str) -> bool:
    return bool(SEMVER_VERSION_RE.match(version) or TIMESTAMP_VERSION_RE.match(version))


def is_mirrored_version(
    staging: StagingStorageResource, dataset_slug: str, file_slug: str, version: str
) -> bool:
    return staging.object_exists(
        staging.build_target_location(dataset_slug, file_slug, version, MIRROR_MANIFEST_PATH)
    )


def read_version_json(
    staging: StagingStorageResource,
    dataset_slug: str,
    file_slug: str,
    version: str,
    relative_path: str,
) -> dict[str, Any] | None:
    key = staging.build_target_location(dataset_slug, file_slug, version, relative_path)
    if not staging.object_exists(key):
        return None
    value = json.loads(staging.read_key(key))
    if not isinstance(value, dict):
        raise ValueError(f"{relative_path} must be a JSON object: {key}")
    return value


def version_object_sizes(
    staging: StagingStorageResource, dataset_slug: str, file_slug: str, version: str
) -> dict[str, int]:
    """Map version-relative paths to sizes from one listing, without hashing."""
    prefix = staging._ensure_prefixed(
        staging.build_target_location(dataset_slug, file_slug, version, "")
    ).rstrip("/")
    if staging.use_local or not staging.bucket:
        root = Path(staging.local_dir).resolve() / prefix
        if not root.is_dir():
            return {}
        return {
            path.relative_to(root).as_posix(): path.stat().st_size
            for path in sorted(root.rglob("*"))
            if path.is_file()
        }
    return {
        snapshot.key.removeprefix(f"{prefix}/"): snapshot.size
        for snapshot in staging.list_object_snapshots(prefix)
        if snapshot.key.startswith(f"{prefix}/")
    }


def parquet_source_keys(relative_keys: Iterable[str]) -> tuple[str, ...]:
    """Return the Parquet files a mirrored version exposes as its table source.

    A `geoparquet/` directory wins; otherwise exactly one Parquet file at the
    version root qualifies. Anything else leaves the version archive-only.
    """
    keys = sorted(relative_keys)
    geoparquet = tuple(
        key for key in keys if key.startswith("geoparquet/") and key.lower().endswith(".parquet")
    )
    if geoparquet:
        return geoparquet
    root = tuple(key for key in keys if "/" not in key and key.lower().endswith(".parquet"))
    return root if len(root) == 1 else ()


def require_publishable_mirror(
    staging: StagingStorageResource, dataset_slug: str, file_slug: str, version: str
) -> None:
    """Refuse to publish a mirrored version its upstream has not released."""
    if not is_mirrored_version(staging, dataset_slug, file_slug, version):
        return
    if os.environ.get(ALLOW_UNPUBLISHABLE_ENV) == "1":
        return
    status = read_version_json(staging, dataset_slug, file_slug, version, UPSTREAM_STATUS_PATH) or {}
    if status.get("publishable") is not True:
        raise ValueError(
            f"Upstream has not released {dataset_slug}/{file_slug}/{version} for publication "
            f"(release_publishable={status.get('release_publishable')!r}, "
            f"release_status={status.get('release_status')!r}, "
            f"publication_status={status.get('publication_status')!r}). "
            f"Re-run ingest after upstream review, or set {ALLOW_UNPUBLISHABLE_ENV}=1 "
            "to publish anyway."
        )


def is_upstream_object(item: Mapping[str, Any]) -> bool:
    """Whether a mirror-manifest object stays in the upstream bucket."""
    return item.get("storage") == UPSTREAM_STORAGE


def asset_group_path(relative_path: str) -> str | None:
    """Directory published as one catalog asset for a mirrored object, if any.

    A Zarr store is one asset rooted at its `*.zarr` directory. Each directory
    below one of GROUPED_ASSET_PARENTS (such as FRI's per-tract
    `preview/profiles/` and per-field `preview/fields/`) is one asset too,
    so fanned-out previews do not become thousands of assets.
    """
    parts = PurePosixPath(relative_path).parts
    for index, part in enumerate(parts[:-1]):
        if part.lower().endswith(".zarr"):
            return "/".join(parts[: index + 1])
    if len(parts) > 2 and parts[0] in GROUPED_ASSET_PARENTS:
        return "/".join(parts[:2])
    return None


def read_upstream_range(source: Mapping[str, Any], item: Mapping[str, Any], length: int) -> bytes:
    """Read the first bytes of a referenced object at its recorded generation."""
    uri = str(item["source_uri"])
    parsed = urlparse(uri)
    if parsed.scheme == "file":
        with Path(unquote(parsed.path)).open("rb") as handle:
            return handle.read(length)
    if parsed.scheme != "gs":
        raise ValueError(f"Unsupported upstream URI: {uri}")
    client = (
        gcs_storage.Client.create_anonymous_client()
        if source.get("anonymous", True)
        else _gcs_client()
    )
    generation = item.get("generation")
    blob = client.bucket(parsed.netloc).blob(
        parsed.path.lstrip("/"), generation=int(generation) if generation else None
    )
    return blob.download_as_bytes(start=0, end=max(length, 1) - 1)


def archive_format(relative_path: str) -> str:
    parts = PurePosixPath(relative_path).parts
    if any(part.lower().endswith(".zarr") for part in parts[:-1]):
        return "zarr"
    suffix = PurePosixPath(relative_path).suffix.lower()
    return {
        ".nc": "netcdf",
        ".nc4": "netcdf",
        ".tif": "geotiff",
        ".tiff": "geotiff",
        ".parquet": "parquet",
        ".pmtiles": "pmtiles",
        ".zip": "zip",
        ".json": "json",
        ".geojson": "geojson",
        ".csv": "csv",
        ".npz": "npz",
        ".md": "markdown",
        ".png": "png",
        ".xlsx": "xlsx",
    }.get(suffix, suffix.lstrip(".") or "other")


def archive_quality_manifest(
    staging: StagingStorageResource,
    dataset_slug: str,
    file_slug: str,
    version: str,
    mirror_manifest: Mapping[str, Any],
    sizes: Mapping[str, int],
) -> dict[str, Any]:
    """Inventory a mirrored file archive and read cheap format headers.

    Objects stored in HIFLD must be present with their recorded sizes. Objects
    referenced in the upstream bucket are read there with range requests.
    """
    objects = [item for item in mirror_manifest.get("objects", []) if isinstance(item, dict)]
    by_path = {str(item.get("path")): item for item in objects}
    stored = [item for item in objects if not is_upstream_object(item)]
    referenced = [item for item in objects if is_upstream_object(item)]
    missing = sorted(item["path"] for item in stored if item.get("path") not in sizes)
    size_mismatches = sorted(
        item["path"]
        for item in stored
        if item.get("path") in sizes and sizes[item["path"]] != item.get("size")
    )
    formats: dict[str, dict[str, int]] = {}
    top_level: Counter[str] = Counter()
    for item in objects:
        path = str(item.get("path", ""))
        entry = formats.setdefault(archive_format(path), {"file_count": 0, "total_bytes": 0})
        entry["file_count"] += 1
        entry["total_bytes"] += int(item.get("size") or 0)
        top_level[path.split("/", 1)[0] if "/" in path else "<root>"] += 1

    object_sizes = {path: int(item.get("size") or 0) for path, item in by_path.items()}
    source = mirror_manifest.get("source") or {}

    def read_range(path: str, length: int) -> bytes:
        item = by_path[path]
        length = min(length, object_sizes[path])
        if is_upstream_object(item):
            return read_upstream_range(source, item, length)
        key = staging.build_target_location(dataset_slug, file_slug, version, path)
        return staging.read_key_range(key, 0, length)

    present = [
        str(item["path"])
        for item in objects
        if is_upstream_object(item) or item.get("path") in sizes
    ]
    details: dict[str, list[dict[str, Any]]] = {}
    zarr_roots = sorted(
        {
            "/".join(PurePosixPath(path).parts[: index + 1])
            for path in present
            for index, part in enumerate(PurePosixPath(path).parts[:-1])
            if part.lower().endswith(".zarr")
        }
    )
    for root in zarr_roots[:ARCHIVE_HEADER_SAMPLE_LIMIT]:
        details.setdefault("zarr", []).append(
            _zarr_store_details(root, present, read_range, object_sizes)
        )
    for format_name, reader in (("netcdf", _netcdf_details), ("geotiff", _geotiff_details)):
        paths = [path for path in present if archive_format(path) == format_name]
        for path in paths[:ARCHIVE_HEADER_SAMPLE_LIMIT]:
            try:
                header = reader(read_range(path, _HEADER_READ_BYTES))
            except Exception as exc:
                header = {"header_error": f"{type(exc).__name__}: {exc}"}
            details.setdefault(format_name, []).append({"path": path, **header})

    file_count = len(objects)
    bounds, bounds_crs = _common_bounds(details.get("geotiff", []))
    return {
        "version": "v1",
        "catalog_mode": "archive",
        "storage_mode": mirror_manifest.get("storage_mode", "copied"),
        "spatial_status": "archive_only",
        "feature_count": None,
        "bounds": bounds,
        "bounds_crs": bounds_crs,
        "geometry_type": None,
        "invalid_geometry_count": 0,
        "null_geometry_count": 0,
        "quality_check_passed": file_count > 0 and not missing and not size_mismatches,
        "columns_hash": hashlib.sha256(b"[]").hexdigest(),
        "file_count": file_count,
        "total_bytes": sum(int(item.get("size") or 0) for item in objects),
        "referenced_file_count": len(referenced),
        "referenced_bytes": sum(int(item.get("size") or 0) for item in referenced),
        "formats": dict(sorted(formats.items())),
        "top_level_paths": dict(sorted(top_level.items())),
        "header_sample_limit": ARCHIVE_HEADER_SAMPLE_LIMIT,
        "file_details": details,
        "missing_objects": missing,
        "size_mismatches": size_mismatches,
    }


def _zarr_store_details(root, present, read_range, sizes) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "path": root,
        "object_count": sum(1 for path in present if path.startswith(f"{root}/")),
        "total_bytes": sum(sizes[path] for path in present if path.startswith(f"{root}/")),
    }
    for filename in _ZARR_METADATA_FILES:
        path = f"{root}/{filename}"
        if path not in sizes:
            continue
        try:
            document = json.loads(read_range(path, sizes[path]))
        except Exception as exc:
            entry["header_error"] = f"{type(exc).__name__}: {exc}"
            return entry
        entry.update(_zarr_variables(document))
        return entry
    entry["header_error"] = "no consolidated Zarr metadata"
    return entry


def _zarr_variables(document: Mapping[str, Any]) -> dict[str, Any]:
    """Summarize Zarr v2 consolidated metadata or a v3 root document."""
    if "metadata" in document and isinstance(document["metadata"], dict):
        metadata = document["metadata"]
        variables = {}
        for key, array in metadata.items():
            if not key.endswith("/.zarray") or not isinstance(array, dict):
                continue
            name = key.removesuffix("/.zarray")
            attrs = metadata.get(f"{name}/.zattrs") or {}
            variables[name] = {
                "shape": array.get("shape"),
                "dtype": array.get("dtype"),
                "chunks": array.get("chunks"),
                "dims": attrs.get("_ARRAY_DIMENSIONS"),
            }
        return {"zarr_format": 2, "variables": variables}
    consolidated = (document.get("consolidated_metadata") or {}).get("metadata") or {}
    variables = {
        name: {
            "shape": array.get("shape"),
            "dtype": array.get("data_type"),
            "dims": array.get("dimension_names"),
        }
        for name, array in consolidated.items()
        if isinstance(array, dict) and array.get("node_type") == "array"
    }
    return {"zarr_format": document.get("zarr_format", 3), "variables": variables}


def _netcdf_details(header: bytes) -> dict[str, Any]:
    if header.startswith(b"\x89HDF\r\n\x1a\n"):
        variant = "netcdf4_hdf5"
    elif header[:3] == b"CDF" and header[3:4] in {b"\x01", b"\x02", b"\x05"}:
        variant = {b"\x01": "classic", b"\x02": "64bit_offset", b"\x05": "64bit_data"}[header[3:4]]
    else:
        variant = "unrecognized"
    return {"netcdf_variant": variant, "variables": None, "variables_note": "No NetCDF/HDF5 reader installed; inventory only."}


def _geotiff_details(header: bytes) -> dict[str, Any]:
    with Image.open(io.BytesIO(header)) as image:
        tags = image.tag_v2
        width, height = image.size
        details: dict[str, Any] = {
            "width": width,
            "height": height,
            "bands": len(image.getbands()),
            "mode": image.mode,
            "bounds": None,
            **_geotiff_crs(tags.get(34735)),
        }
        scale, tiepoint = tags.get(33550), tags.get(33922)
        if scale and tiepoint and len(scale) >= 2 and len(tiepoint) >= 6:
            min_x = float(tiepoint[3]) - float(tiepoint[0]) * float(scale[0])
            max_y = float(tiepoint[4]) + float(tiepoint[1]) * float(scale[1])
            details["bounds"] = [
                round(min_x, 6),
                round(max_y - height * float(scale[1]), 6),
                round(min_x + width * float(scale[0]), 6),
                round(max_y, 6),
            ]
    return details


def _geotiff_crs(geokeys) -> dict[str, Any]:
    """Read the EPSG code from GeoKeys; user-defined projections stay unnamed."""
    if not geokeys or len(geokeys) < 4:
        return {"crs": None}
    values = [int(value) for value in geokeys]
    keys = {
        values[index]: values[index + 3]
        for index in range(4, min(len(values) - 3, 4 + 4 * values[3]), 4)
        if values[index + 1] == 0
    }
    model_type = keys.get(1024)
    projected, geographic = keys.get(3072), keys.get(2048)
    if model_type != 2 and projected and projected != 32767:
        return {"crs": f"EPSG:{projected}"}
    if model_type == 2 and geographic and geographic != 32767:
        return {"crs": f"EPSG:{geographic}"}
    note = "user-defined projected CRS" if model_type == 1 else "CRS not identified"
    if geographic and geographic != 32767:
        note += f" on geographic base EPSG:{geographic}"
    return {"crs": None, "crs_note": note}


def _common_bounds(
    geotiffs: list[dict[str, Any]],
) -> tuple[list[float] | None, str | None]:
    boxes = [item["bounds"] for item in geotiffs if item.get("bounds")]
    crs_values = {item.get("crs") for item in geotiffs if item.get("bounds")}
    if not boxes or len(crs_values) != 1:
        return None, None
    bounds = [
        min(box[0] for box in boxes),
        min(box[1] for box in boxes),
        max(box[2] for box in boxes),
        max(box[3] for box in boxes),
    ]
    return bounds, crs_values.pop()
