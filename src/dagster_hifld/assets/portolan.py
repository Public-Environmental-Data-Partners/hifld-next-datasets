"""Terminal catalog-publication Dagster asset."""

import os

from dagster import AssetKey, Config, Output, asset

from dagster_hifld.partitions import (
    PUBLISH_PARTITIONS,
    default_publish_collection,
    resolve_publish_partition,
)
from dagster_hifld.resources import PublishedStorageResource, StagingStorageResource


@asset(
    key=AssetKey(["publish", "portolan_catalog"]),
    partitions_def=PUBLISH_PARTITIONS,
    group_name="publish",
    deps=[AssetKey(["publish", "promote"])],
    description="Publishes the selected promoted version to STAC and SQLite last.",
)
def publish_portolan_catalog(
    context,
    staging_storage: StagingStorageResource,
    published_storage: PublishedStorageResource,
) -> Output[dict[str, str]]:
    if os.environ.get("HIFLD_PORTOLAN_ENABLED") != "1":
        raise RuntimeError("Portolan publication is disabled for this Dagster deployment.")
    from dagster_hifld.portolan.workflow import (
        DEFAULT_PUBLIC_ROOT,
        PortolanPublishRequest,
        publish_portolan_record,
    )

    identity, staging_storage, published_storage = resolve_publish_partition(
        context.partition_key, staging_storage, published_storage
    )
    dataset_slug, file_slug, version = identity.dataset_slug, identity.file_slug, identity.version
    public_root = resolve_public_root(published_storage, DEFAULT_PUBLIC_ROOT)
    storage_slug = os.environ.get("HIFLD_PORTOLAN_STORAGE_SLUG") or default_storage_slug(
        published_storage.backend, published_storage.bucket
    )
    request = PortolanPublishRequest(
        collection_slug=identity.collection,
        dataset_slug=dataset_slug,
        file_slug=file_slug,
        version=version,
        title="",
        description="",
        provider="",
        public_root=public_root,
        storage_slug=storage_slug,
        collection_title=(
            os.environ.get("HIFLD_PORTOLAN_COLLECTION_TITLE")
            if identity.collection == default_publish_collection()
            else None
        ),
        archive_public_domain=(
            identity.collection == "hifld"
            and os.environ.get("HIFLD_PORTOLAN_ARCHIVE_PUBLIC_DOMAIN", "1") != "0"
        ),
    )
    generation = publish_portolan_record(
        request,
        staging=staging_storage,
        published=published_storage,
        catalog_only=True,
        use_release_pointer=use_release_pointer(),
    )
    return Output({"catalog_generation": generation}, metadata={"catalog_generation": generation})


class PortolanUnpublishConfig(Config):
    """Repeat the partition key to confirm; backfills cannot satisfy it."""

    confirm_partition: str


@asset(
    key=AssetKey(["publish", "portolan_unpublish"]),
    partitions_def=PUBLISH_PARTITIONS,
    group_name="portolan_maintenance",
    description=(
        "Removes the selected version from the Portolan catalog SQLite and STAC "
        "navigation, and its file and dataset when they become empty. Never "
        "deletes data. Run one partition at a time with confirm_partition set to "
        "its key."
    ),
)
def unpublish_portolan_catalog(
    context,
    config: PortolanUnpublishConfig,
    published_storage: PublishedStorageResource,
) -> Output[dict]:
    if os.environ.get("HIFLD_PORTOLAN_ENABLED") != "1":
        raise RuntimeError("Portolan publication is disabled for this Dagster deployment.")
    if config.confirm_partition != context.partition_key:
        raise ValueError(
            f"confirm_partition {config.confirm_partition!r} does not match partition "
            f"{context.partition_key!r}; refusing to unpublish."
        )
    from dagster_hifld.portolan.workflow import unpublish_portolan_partition

    result = unpublish_portolan_partition(context.partition_key, published_storage)
    removed = result["removed"]
    return Output(
        result,
        metadata={
            "catalog_generation": result["catalog_generation"],
            **{f"removed_{level}": value for level, value in removed.items()},
        },
    )


def use_release_pointer() -> bool:
    return os.environ.get("HIFLD_PORTOLAN_RELEASE_POINTER", "1") != "0"


def resolve_public_root(published_storage: PublishedStorageResource, default: str) -> str:
    public_root = os.environ.get("HIFLD_PORTOLAN_PUBLIC_ROOT")
    if not public_root and published_storage.bucket and published_storage.backend == "gcs":
        public_root = f"https://storage.googleapis.com/{published_storage.bucket}"
    return (public_root or default).rstrip("/")


def default_storage_slug(backend: str, bucket: str | None) -> str:
    """Storage slug used when HIFLD_PORTOLAN_STORAGE_SLUG is unset.

    Must match the slug the readers' storage registries use for the bucket
    (gcp-portolan-published in production), or published assets will be
    recorded under a name no reader resolves.
    """
    if bucket and backend == "gcs":
        return f"gcp-{bucket.removeprefix('hifld-next-')}"
    if bucket and backend == "s3":
        return f"s3-{bucket}"
    return "seaweedfs-local-published"
