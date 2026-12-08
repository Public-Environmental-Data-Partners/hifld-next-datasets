"""Climate Risk Index: mirror Future Risk Index (FRI) results into HIFLD Next.

FRI publishes immutable versions under
`{FRI_RESULTS_PREFIX}/{dataset}/{file}/{vYYYYMMDDTHHMMSSZ}/` in a public GCS
bucket. Each ingest asset below mirrors exactly one FRI version of one
dataset/file pair to `climate-risk-index/{dataset}/{file}/{version}/`, keeping
FRI's relative paths and version ID as the HIFLD version and partition key.

Storage is hybrid, chosen per pair and recorded per version:

- ``copied`` (risk outputs, model inputs, baselines, boundaries, prepared Zarr
  stores, LANDFIRE tiles): every object is copied into staging with GCS
  server-side rewrites.
- ``referenced`` (raw climate NetCDF; about 196 GB): only FRI's version-root
  documents and ``metadata/`` files are copied. Data objects stay in FRI's
  bucket and are recorded with their URI, generation and checksums.

Copies are idempotent and immutable: identical staged objects are skipped and a
differing staged object fails the run. The ingest writes
`metadata/mirror_manifest.json` last; catalog and publish treat that file as
the marker of a complete mirrored version and read its ``storage_mode``.
"""

import json
import os
import tempfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote

from dagster import AssetKey, Config, MetadataValue, Output, asset
from google.api_core.exceptions import NotFound
from google.cloud import storage as gcs_storage

from dagster_hifld.mirrored_versions import (
    HIFLD_MANAGED_VERSION_PATHS,
    MIRROR_MANIFEST_PATH,
    UPSTREAM_STATUS_PATH,
)
from dagster_hifld.partitions import (
    PUBLISH_PARTITION_NAME,
    TIMESTAMP_VERSION_RE,
    build_publish_partition_key,
)
from dagster_hifld.promotion import write_immutable_object
from dagster_hifld.resources import (
    StagingStorageResource,
    StorageObjectSnapshot,
    _commit_local_temp,
    _gcs_client,
    snapshots_content_match,
)

CLIMATE_RISK_INDEX_COLLECTION = "climate-risk-index"
CLIMATE_RISK_INDEX_TITLE = "Climate Risk Index"
CLIMATE_RISK_INDEX_DESCRIPTION = (
    "Mirror of the Future Risk Index rebuild maintained by Fulton Ring and Public "
    "Environmental Data Partners: the climate source datasets and the risk outputs "
    "built from them, kept in FRI's own dataset, file and version layout. Each "
    "version documents its own baseline and methodology."
)
DEFAULT_FRI_RESULTS_BUCKET = "future-risk-index-results"
DEFAULT_FRI_RESULTS_PREFIX = "future-risk-index"
FRI_RELEASES_PREFIX = "_releases"
# Release manifests FRI may write for one version ID, primary first. The
# supplementary manifest releases files FRI added under an already released
# version ID (the split raw/prepared layout) without rewriting the primary
# manifest, whose bytes are pinned.
FRI_RELEASE_MANIFEST_NAMES = ("{version}.json", "{version}-split-layout.json")
DEFAULT_FRI_COPY_WORKERS = 16
DEFAULT_FRI_RESULTS_STORAGE_SLUG = "gcp-future-risk-index-results"
COPIED = "copied"
REFERENCED = "referenced"
REFERENCED_COPY_MAX_BYTES = 5 * 1024 * 1024

# File slug of each climate source's raw NetCDF, named by its native time
# resolution as read from the files (LOCA2 and NEX-GDDP-CMIP6 have daily time
# axes; NEX-GDDP-FWI files hold one year each, frequency "year").
FRI_RAW_FILE_SLUGS = {
    "loca2": "raw-daily",
    "nex-gddp-cmip6": "raw-daily",
    "nex-gddp-fwi": "raw-annual",
}

# (dataset_slug, file_slug, storage mode, description) in FRI's own naming.
# Raw NetCDF stays referenced in FRI's bucket; prepared Zarr stores, LANDFIRE
# tiles and model inputs are small enough to copy.
FRI_DATASET_FILES = (
    ("fri", "counties", COPIED, "Future Risk Index results for counties (output)."),
    ("fri", "tracts", COPIED, "Future Risk Index results for census tracts (output)."),
    (
        "fri",
        "model-inputs",
        COPIED,
        "Future Risk Index model inputs: county and tract climate-grid weights, "
        "fuel shares and area IDs.",
    ),
    ("nri", "counties", COPIED, "FEMA National Risk Index county baseline used by FRI."),
    ("nri", "tracts", COPIED, "FEMA National Risk Index tract baseline used by FRI."),
    ("census-boundaries", "counties", COPIED, "Census county boundaries used by FRI."),
    ("census-boundaries", "tracts", COPIED, "Census tract boundaries used by FRI."),
    (
        "loca2",
        FRI_RAW_FILE_SLUGS["loca2"],
        REFERENCED,
        "LOCA2 downscaled minimum temperature, raw NetCDF.",
    ),
    (
        "loca2",
        "prepared-histograms",
        COPIED,
        "LOCA2 minimum temperature histograms prepared by FRI (Zarr).",
    ),
    (
        "nex-gddp-cmip6",
        FRI_RAW_FILE_SLUGS["nex-gddp-cmip6"],
        REFERENCED,
        "NASA NEX-GDDP-CMIP6 temperature and precipitation, raw NetCDF.",
    ),
    (
        "nex-gddp-cmip6",
        "prepared-monthly-means",
        COPIED,
        "NASA NEX-GDDP-CMIP6 monthly means prepared by FRI (Zarr).",
    ),
    (
        "nex-gddp-fwi",
        FRI_RAW_FILE_SLUGS["nex-gddp-fwi"],
        REFERENCED,
        "NASA NEX-GDDP fire weather indices, raw NetCDF.",
    ),
    (
        "nex-gddp-fwi",
        "prepared-annual",
        COPIED,
        "NASA NEX-GDDP fire weather indices prepared by FRI (Zarr).",
    ),
    ("landfire", "fbfm40", COPIED, "LANDFIRE FBFM40 fuel model tiles (GeoTIFF)."),
)
# Pairs FRI split into the raw/prepared files above. Their published versions
# stay in FRI's bucket but are unpublished from the HIFLD catalog.
RETIRED_FRI_DATASET_FILES = (
    ("loca2", "loca2"),
    ("nex-gddp-cmip6", "nex-gddp-cmip6"),
    ("nex-gddp-fwi", "nex-gddp-fwi"),
    ("landfire", "landfire"),
)
CLIMATE_RISK_INDEX_DATASET_FILE_PAIRS = [
    (CLIMATE_RISK_INDEX_COLLECTION, dataset_slug, file_slug)
    for dataset_slug, file_slug, _mode, _description in FRI_DATASET_FILES
]


@dataclass(frozen=True)
class FriSource:
    """Read-only view of the FRI results bucket (or a local copy in tests)."""

    storage: StagingStorageResource
    prefix: str = DEFAULT_FRI_RESULTS_PREFIX
    anonymous: bool = True
    storage_slug: str = DEFAULT_FRI_RESULTS_STORAGE_SLUG

    @classmethod
    def from_env(cls) -> "FriSource":
        bucket = os.environ.get("FRI_RESULTS_BUCKET", DEFAULT_FRI_RESULTS_BUCKET)
        return cls(
            storage=StagingStorageResource(bucket=bucket, use_local=False),
            prefix=os.environ.get("FRI_RESULTS_PREFIX", DEFAULT_FRI_RESULTS_PREFIX).strip("/"),
            anonymous=os.environ.get("FRI_RESULTS_ANONYMOUS", "1") != "0",
            storage_slug=os.environ.get(
                "FRI_RESULTS_STORAGE_SLUG", DEFAULT_FRI_RESULTS_STORAGE_SLUG
            ),
        )

    @property
    def is_local(self) -> bool:
        return self.storage.use_local or not self.storage.bucket

    def key(self, *parts: str) -> str:
        return "/".join(part.strip("/") for part in (self.prefix, *parts) if part)

    def uri(self, key: str) -> str:
        if self.is_local:
            return (Path(self.storage.local_dir).resolve() / key).as_uri()
        return f"gs://{self.storage.bucket}/{key}"

    @property
    def public_base_url(self) -> str:
        if self.is_local:
            return Path(self.storage.local_dir).resolve().as_uri()
        return f"https://storage.googleapis.com/{self.storage.bucket}"

    def https_url(self, key: str) -> str:
        return f"{self.public_base_url}/{quote(key, safe='/')}"

    def _client(self) -> gcs_storage.Client:
        return gcs_storage.Client.create_anonymous_client() if self.anonymous else _gcs_client()

    def read_json(self, key: str) -> dict[str, Any] | None:
        if self.is_local:
            if not self.storage.object_exists(key):
                return None
            body = self.storage.read_key(key)
        else:
            try:
                body = self._client().bucket(self.storage.bucket).blob(key).download_as_bytes()
            except NotFound:
                return None
        value = json.loads(body)
        if not isinstance(value, dict):
            raise ValueError(f"FRI document must be a JSON object: {self.uri(key)}")
        return value

    def list_objects(self, key_prefix: str) -> list[StorageObjectSnapshot]:
        """List objects below a prefix with generation and checksums (paginated)."""
        key_prefix = key_prefix.rstrip("/")
        if self.is_local:
            return list(self.storage.list_object_snapshots(key_prefix))
        return [
            StorageObjectSnapshot(
                key=blob.name,
                size=int(blob.size or 0),
                generation=str(blob.generation),
                md5=blob.md5_hash,
                crc32c=blob.crc32c,
            )
            for blob in self._client().list_blobs(
                self.storage.bucket, prefix=f"{key_prefix}/", page_size=1000
            )
            if not blob.name.endswith("/")
        ]


    def copy_to(
        self,
        staging: StagingStorageResource,
        snapshot: StorageObjectSnapshot,
        destination_key: str,
    ) -> StorageObjectSnapshot:
        """Create one staged object from a pinned FRI generation; never overwrite."""
        staging_is_local = staging.use_local or not staging.bucket
        if self.is_local or not staging_is_local:
            return self.storage.copy_key_to_if_unchanged(
                staging,
                snapshot.key,
                destination_key,
                source_snapshot=snapshot,
                destination_snapshot=None,
            )
        root = Path(staging.local_dir).resolve()
        destination = root / staging._ensure_prefixed(destination_key)
        destination.parent.mkdir(parents=True, exist_ok=True)
        fd, temp_name = tempfile.mkstemp(dir=destination.parent)
        os.close(fd)
        temp_path = Path(temp_name)
        try:
            blob = self._client().bucket(self.storage.bucket).blob(
                snapshot.key, generation=int(snapshot.generation or 0)
            )
            blob.download_to_filename(str(temp_path), raw_download=True)
            return _commit_local_temp(temp_path, destination, None, root)
        finally:
            temp_path.unlink(missing_ok=True)


def resolve_fri_version(
    source: FriSource, dataset_slug: str, file_slug: str, version: str | None = None
) -> tuple[str, str]:
    """Return (version, how it was chosen); default to FRI's latest-version link."""
    catalog_key = source.key(dataset_slug, file_slug, "catalog.json")
    catalog = source.read_json(catalog_key)
    if catalog is None:
        raise ValueError(f"FRI catalog not found: {source.uri(catalog_key)}")
    links = [link for link in catalog.get("links", []) if isinstance(link, dict)]
    listed = {
        str(link.get("href", "")).split("/", 1)[0]
        for link in links
        if link.get("rel") in {"child", "latest-version"}
    }
    resolved_from = "explicit"
    if version is None:
        latest = [link for link in links if link.get("rel") == "latest-version"]
        if len(latest) != 1:
            raise ValueError(
                f"FRI catalog must have exactly one latest-version link: {source.uri(catalog_key)}"
            )
        version = str(latest[0].get("href", "")).split("/", 1)[0]
        resolved_from = "latest-version"
    if not TIMESTAMP_VERSION_RE.match(version):
        raise ValueError(f"FRI version must look like vYYYYMMDDTHHMMSSZ: {version!r}")
    if version not in listed:
        raise ValueError(
            f"{version} is not a version of {dataset_slug}/{file_slug} in {source.uri(catalog_key)}"
        )
    return version, resolved_from


def _release_covers(release: dict[str, Any], version_prefix: str) -> bool:
    return any(str(path).startswith(version_prefix) for path in (release.get("files") or {}))


def read_fri_release(
    source: FriSource, dataset_slug: str, file_slug: str, version: str
) -> tuple[str | None, dict[str, Any] | None]:
    """Return (key, manifest) of the release listing this version's files.

    Falls back to the primary manifest, if any, when none lists them.
    """
    version_prefix = source.key(dataset_slug, file_slug, version) + "/"
    fallback: tuple[str | None, dict[str, Any] | None] = (None, None)
    for name in FRI_RELEASE_MANIFEST_NAMES:
        key = f"{FRI_RELEASES_PREFIX}/{name.format(version=version)}"
        release = source.read_json(key)
        if release is None:
            continue
        if _release_covers(release, version_prefix):
            return key, release
        if fallback[1] is None:
            fallback = (key, release)
    return fallback


def fri_upstream_status(
    source: FriSource,
    dataset_slug: str,
    file_slug: str,
    version: str,
    collection: dict[str, Any] | None,
    release: dict[str, Any] | None,
    release_key: str | None = None,
) -> dict[str, Any]:
    """Summarize whether FRI has released this version for publication."""
    release_key = release_key or f"{FRI_RELEASES_PREFIX}/{version}.json"
    version_prefix = source.key(dataset_slug, file_slug, version) + "/"
    in_release = bool(release) and _release_covers(release, version_prefix)
    return {
        "schema_version": 1,
        "release_manifest_uri": source.uri(release_key) if release else None,
        "release_publishable": release.get("publishable") if release else None,
        "release_status": release.get("status") if release else None,
        "version_in_release": in_release,
        "publication_status": (collection or {}).get("fri:publication_status"),
        "publishable": bool(release) and release.get("publishable") is True and in_release,
    }


def _source_manifest_from_collection(
    source: FriSource, version_key: str, collection: dict[str, Any]
) -> dict[str, Any]:
    providers = [
        str(provider["name"])
        for provider in collection.get("providers", [])
        if isinstance(provider, dict) and provider.get("name")
    ]
    manifest = {
        "title": collection.get("title"),
        "description": collection.get("description"),
        "publisher": "; ".join(providers) or None,
        "license": collection.get("license"),
        "source_url": source.https_url(f"{version_key}/collection.json"),
    }
    return {key: value for key, value in manifest.items() if value}


def _create_if_absent(staging: StagingStorageResource, key: str, document: Any) -> None:
    if staging.object_exists(key):
        return
    staging.write_key_if_unchanged(
        key, (json.dumps(document, indent=2, sort_keys=True) + "\n").encode("utf-8"), None
    )


def _json_bytes(document: Any) -> bytes:
    return (json.dumps(document, indent=2, sort_keys=True) + "\n").encode("utf-8")


def stored_in_hifld(relative: str, size: int, storage_mode: str) -> bool:
    """Referenced versions copy only small version documents and metadata."""
    if storage_mode == COPIED:
        return True
    return ("/" not in relative or relative.startswith("metadata/")) and (
        size <= REFERENCED_COPY_MAX_BYTES
    )


def _release_sha256(release: dict[str, Any] | None, snapshot: StorageObjectSnapshot) -> str | None:
    entry = ((release or {}).get("files") or {}).get(snapshot.key)
    if isinstance(entry, dict) and entry.get("bytes") == snapshot.size:
        sha256 = entry.get("sha256")
        return sha256 if isinstance(sha256, str) else None
    return None


def mirror_fri_version(
    source: FriSource,
    staging: StagingStorageResource,
    dataset_slug: str,
    file_slug: str,
    version: str | None = None,
    *,
    storage_mode: str = COPIED,
    max_workers: int | None = None,
) -> dict[str, Any]:
    """Mirror one FRI version into climate-risk-index staging, verbatim and immutably."""
    if storage_mode not in {COPIED, REFERENCED}:
        raise ValueError(f"Unknown storage mode: {storage_mode}")
    if staging._uses_s3():
        raise ValueError("Climate Risk Index mirroring supports GCS or local staging only.")
    staging = staging.model_copy(update={"prefix": CLIMATE_RISK_INDEX_COLLECTION})
    version, resolved_from = resolve_fri_version(source, dataset_slug, file_slug, version)
    version_key = source.key(dataset_slug, file_slug, version)
    source_objects = source.list_objects(version_key)
    if not source_objects:
        raise ValueError(f"FRI version has no objects: {source.uri(version_key)}/")
    objects: list[tuple[str, StorageObjectSnapshot]] = []
    for snapshot in source_objects:
        relative = snapshot.key.removeprefix(f"{version_key}/")
        if relative in HIFLD_MANAGED_VERSION_PATHS or relative.startswith("metadata/source/"):
            raise ValueError(f"FRI object collides with a HIFLD-managed path: {relative}")
        objects.append((relative, snapshot))
    objects.sort(key=lambda item: item[0])
    staged_objects = [
        item for item in objects if stored_in_hifld(item[0], item[1].size, storage_mode)
    ]

    def target(relative: str) -> str:
        return staging.build_target_location(dataset_slug, file_slug, version, relative)

    workers = max(
        1,
        min(
            max_workers or int(os.environ.get("FRI_COPY_WORKERS", DEFAULT_FRI_COPY_WORKERS)),
            len(staged_objects) or 1,
        ),
    )
    with ThreadPoolExecutor(max_workers=workers) as pool:
        existing = list(
            pool.map(lambda item: staging.object_snapshot(target(item[0])), staged_objects)
        )
    conflicts = [
        relative
        for (relative, snapshot), current in zip(staged_objects, existing, strict=True)
        if current is not None and not snapshots_content_match(snapshot, current)
    ]
    if conflicts:
        raise ValueError(
            f"{len(conflicts)} staged object(s) differ from FRI {dataset_slug}/{file_slug}/{version}; "
            f"refusing to overwrite: {', '.join(conflicts[:10])}"
        )
    pending = [
        item for item, current in zip(staged_objects, existing, strict=True) if current is None
    ]

    def copy(item: tuple[str, StorageObjectSnapshot]) -> None:
        relative, snapshot = item
        created = source.copy_to(staging, snapshot, target(relative))
        if not snapshots_content_match(snapshot, created):
            raise RuntimeError(f"Copied object does not match FRI checksum: {relative}")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(copy, pending))

    relatives = {relative for relative, _snapshot in objects}
    staged_relatives = {relative for relative, _snapshot in staged_objects}
    collection = source.read_json(f"{version_key}/collection.json")
    release_key, release = read_fri_release(source, dataset_slug, file_slug, version)
    generated: list[str] = []
    if "metadata/source_manifest.json" not in relatives and collection is not None:
        # Absent upstream, so no referenced object can share this path.
        write_immutable_object(
            staging,
            target("metadata/source_manifest.json"),
            _json_bytes(_source_manifest_from_collection(source, version_key, collection)),
        )
        generated.append("metadata/source_manifest.json")
    for logical_prefix, fri_catalog_key in (
        (dataset_slug, source.key(dataset_slug, "catalog.json")),
        (f"{dataset_slug}/{file_slug}", source.key(dataset_slug, file_slug, "catalog.json")),
    ):
        fri_catalog = source.read_json(fri_catalog_key) or {}
        _create_if_absent(
            staging,
            f"{logical_prefix}/metadata/source_manifest.json",
            {
                key: value
                for key, value in {
                    "title": fri_catalog.get("title"),
                    "description": fri_catalog.get("description"),
                    "source_url": source.https_url(fri_catalog_key),
                }.items()
                if value
            },
        )
    _create_if_absent(
        staging,
        "metadata/collections.json",
        [
            {
                "slug": CLIMATE_RISK_INDEX_COLLECTION,
                "name": CLIMATE_RISK_INDEX_TITLE,
                "description": CLIMATE_RISK_INDEX_DESCRIPTION,
            }
        ],
    )
    status = fri_upstream_status(
        source, dataset_slug, file_slug, version, collection, release, release_key
    )
    staging.write_key(target(UPSTREAM_STATUS_PATH), _json_bytes(status))

    manifest = {
        "schema_version": 1,
        "collection": CLIMATE_RISK_INDEX_COLLECTION,
        "dataset_slug": dataset_slug,
        "file_slug": file_slug,
        "version": version,
        "storage_mode": storage_mode,
        "source": {
            "version_uri": f"{source.uri(version_key)}/",
            "catalog_uri": source.uri(source.key(dataset_slug, file_slug, "catalog.json")),
            "public_base_url": source.public_base_url,
            "storage_slug": source.storage_slug,
            "anonymous": source.anonymous,
        },
        "object_count": len(objects),
        "total_bytes": sum(snapshot.size for _relative, snapshot in objects),
        "hifld_generated": sorted(generated),
        "objects": [
            {
                "path": relative,
                "storage": "hifld" if relative in staged_relatives else "upstream",
                "object_key": snapshot.key,
                "source_uri": source.uri(snapshot.key),
                "href": source.https_url(snapshot.key),
                "generation": snapshot.generation,
                "md5": snapshot.md5,
                "crc32c": snapshot.crc32c,
                "sha256": _release_sha256(release, snapshot),
                "size": snapshot.size,
            }
            for relative, snapshot in objects
        ],
    }
    write_immutable_object(staging, target(MIRROR_MANIFEST_PATH), _json_bytes(manifest))
    return {
        "collection": CLIMATE_RISK_INDEX_COLLECTION,
        "dataset_slug": dataset_slug,
        "file_slug": file_slug,
        "version": version,
        "resolved_from": resolved_from,
        "storage_mode": storage_mode,
        "source_uri": f"{source.uri(version_key)}/",
        "object_count": len(objects),
        "total_bytes": manifest["total_bytes"],
        "copied_count": len(pending),
        "copied_bytes": sum(snapshot.size for _relative, snapshot in pending),
        "skipped_count": len(staged_objects) - len(pending),
        "referenced_count": len(objects) - len(staged_objects),
        "referenced_bytes": sum(snapshot.size for _relative, snapshot in objects)
        - sum(snapshot.size for _relative, snapshot in staged_objects),
        "upstream_publishable": status["publishable"],
        "upstream_publication_status": status["publication_status"],
        "partition_key": build_publish_partition_key(
            dataset_slug, file_slug, version, collection=CLIMATE_RISK_INDEX_COLLECTION
        ),
    }


class FriIngestConfig(Config):
    """Leave version unset to follow FRI's latest-version link."""

    version: str | None = None


def _make_fri_ingest_asset(
    dataset_slug: str, file_slug: str, storage_mode: str, description: str
):
    def compute_fn(
        context, config: FriIngestConfig, staging_storage: StagingStorageResource
    ) -> Output[dict]:
        result = mirror_fri_version(
            FriSource.from_env(),
            staging_storage,
            dataset_slug,
            file_slug,
            config.version,
            storage_mode=storage_mode,
        )
        partition_key = result["partition_key"]
        if not context.instance.has_dynamic_partition(PUBLISH_PARTITION_NAME, partition_key):
            context.instance.add_dynamic_partitions(PUBLISH_PARTITION_NAME, [partition_key])
        if not result["upstream_publishable"]:
            context.log.warning(
                f"FRI has not released {dataset_slug}/{file_slug}/{result['version']} for "
                "publication; promotion will refuse it until upstream review completes."
            )
        return Output(
            result,
            metadata={
                **{key: value for key, value in result.items() if value is not None},
                "total_bytes": MetadataValue.int(result["total_bytes"]),
            },
        )

    name = f"climate_risk_index_{dataset_slug}_{file_slug}".replace("-", "_")
    compute_fn.__name__ = name
    compute_fn.__qualname__ = name
    return asset(
        key=AssetKey(["ingest", CLIMATE_RISK_INDEX_COLLECTION, dataset_slug, file_slug]),
        group_name="climate_risk_index",
        compute_kind="gcs",
        description=(
            f"{CLIMATE_RISK_INDEX_TITLE}: {description} Mirrors one FRI version "
            f"(default: FRI's latest-version link) from gs://{DEFAULT_FRI_RESULTS_BUCKET}; "
            f"storage mode: {storage_mode}."
        ),
    )(compute_fn)


climate_risk_index_ingest_assets = [
    _make_fri_ingest_asset(dataset_slug, file_slug, storage_mode, description)
    for dataset_slug, file_slug, storage_mode, description in FRI_DATASET_FILES
]
