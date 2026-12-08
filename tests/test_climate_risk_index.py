import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, PropertyMock, patch

import geopandas as gpd
import pandas as pd
from dagster import AssetKey, DagsterInstance, build_sensor_context
from PIL import Image, TiffImagePlugin, TiffTags
from shapely.geometry import Polygon

from dagster_hifld.assets import climate_risk_index as cri
from dagster_hifld.assets import publish as publish_module
from dagster_hifld import mirrored_versions
from dagster_hifld.assets.portolan import (
    PortolanUnpublishConfig,
    publish_portolan_catalog,
    unpublish_portolan_catalog,
)
from dagster_hifld.assets.supported_assets import SUPPORTED_COLLECTION_DATASET_FILE_PAIRS
from dagster_hifld.catalog import summarize_staged_catalog, write_catalog_metadata
from dagster_hifld.definitions import (
    _iter_staged_version_paths,
    _iter_validated_gcs_staged_versions,
    version_discovery_sensor,
)
from dagster_hifld.mirrored_versions import (
    ALLOW_UNPUBLISHABLE_ENV,
    ARCHIVE_ONLY_SKIP_REASON,
    MIRROR_MANIFEST_PATH,
    UPSTREAM_STATUS_PATH,
)
from dagster_hifld.partitions import (
    PUBLISH_PARTITION_NAME,
    PUBLISH_PARTITIONS,
    parse_publish_partition_identity,
)
from dagster_hifld.portolan import workflow as portolan_workflow
from dagster_hifld.source_manifest import load_resolved_source_manifest, snapshot_source_metadata
from dagster_hifld.resources import (
    PublishedStorageResource,
    StagingStorageResource,
    StorageObjectSnapshot,
)

FRI = "future-risk-index"
OUTPUT_VERSION = "v20261111T211638Z"
OLD_OUTPUT_VERSION = "v20261025T140637Z"
CLIMATE_VERSION = "v20261109T201655Z"
COLLECTION = cri.CLIMATE_RISK_INDEX_COLLECTION


def _geotiff_bytes() -> bytes:
    ifd = TiffImagePlugin.ImageFileDirectory_v2()
    for tag, value, tag_type in (
        (33550, (30.0, 30.0, 0.0), TiffTags.DOUBLE),
        (33922, (0.0, 0.0, 0.0, -2362395.0, 3267405.0, 0.0), TiffTags.DOUBLE),
        (34735, (1, 1, 0, 3, 1024, 0, 1, 1, 2048, 0, 1, 4269, 3072, 0, 1, 5070), TiffTags.SHORT),
    ):
        ifd[tag] = value
        ifd.tagtype[tag] = tag_type
    buffer = io.BytesIO()
    Image.new("L", (40, 20)).save(buffer, format="TIFF", tiffinfo=ifd)
    return buffer.getvalue()


class FriFixture:
    """A local stand-in for gs://future-risk-index-results."""

    def __init__(self, root: Path):
        self.root = root
        self.source = cri.FriSource(StagingStorageResource(local_dir=str(root), use_local=True))

    def write(self, key: str, data: bytes | str | dict | list) -> None:
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(data, (dict, list)):
            data = json.dumps(data)
        path.write_bytes(data.encode() if isinstance(data, str) else data)

    def catalog(self, dataset: str, file: str, versions: list[str], latest: str) -> None:
        links = [{"rel": "child", "href": f"{version}/collection.json"} for version in versions]
        links.append({"rel": "latest-version", "href": f"{latest}/collection.json"})
        self.write(f"{FRI}/{dataset}/{file}/catalog.json", {"title": f"{dataset} {file}", "links": links})
        self.write(f"{FRI}/{dataset}/catalog.json", {"title": dataset, "links": []})

    @classmethod
    def build(cls, root: Path) -> "FriFixture":
        fixture = cls(root)
        fixture.catalog("fri", "counties", [OLD_OUTPUT_VERSION, OUTPUT_VERSION], OUTPUT_VERSION)
        for version in (OLD_OUTPUT_VERSION, OUTPUT_VERSION):
            prefix = f"{FRI}/fri/counties/{version}"
            parquet = root / prefix / "geoparquet" / "counties.parquet"
            parquet.parent.mkdir(parents=True, exist_ok=True)
            gpd.GeoDataFrame(
                {"geoid": ["01001", "01003"], "STATE": ["AL", "AL"], "state": ["al", "al"]},
                geometry=[
                    Polygon([(0, 0), (1, 0), (1, 1)]),
                    Polygon([(1, 1), (2, 1), (2, 2)]),
                ],
                crs="EPSG:4326",
            ).to_parquet(parquet)
            fixture.write(
                f"{prefix}/collection.json",
                {
                    "title": "Future Risk Index - counties",
                    "description": "FRI county results.",
                    "license": "other",
                    "fri:publication_status": "analysis",
                    "providers": [{"name": "Fulton Ring"}],
                },
            )
            fixture.write(f"{prefix}/LICENSE.md", "# Source data rights\n")
            fixture.write(f"{prefix}/preview/counties.json", {"type": "FeatureCollection"})
        fixture.catalog("landfire", "landfire", [CLIMATE_VERSION], CLIMATE_VERSION)
        prefix = f"{FRI}/landfire/landfire/{CLIMATE_VERSION}"
        fixture.write(f"{prefix}/collection.json", {"title": "LANDFIRE", "fri:publication_status": "candidate"})
        fixture.write(f"{prefix}/metadata/source_manifest.json", {"title": "LANDFIRE fuel models", "description": "LANDFIRE FBFM40 tiles.", "publishable": True})
        fixture.write(f"{prefix}/geotiff/tile.tiff", _geotiff_bytes())
        fixture.write(f"{prefix}/netcdf/tas.nc", b"\x89HDF\r\n\x1a\n" + b"\0" * 64)
        fixture.write(
            f"{prefix}/zarr/tas.zarr/.zmetadata",
            {
                "metadata": {
                    ".zgroup": {"zarr_format": 2},
                    "tas/.zarray": {"shape": [12, 4], "dtype": "<f4", "chunks": [12, 4]},
                    "tas/.zattrs": {"_ARRAY_DIMENSIONS": ["time", "cell"]},
                }
            },
        )
        fixture.write(f"{prefix}/zarr/tas.zarr/tas/0.0", b"chunk")
        tiff_size = len(_geotiff_bytes())
        fixture.write(
            f"_releases/{CLIMATE_VERSION}.json",
            {
                "publishable": True,
                "files": {
                    f"{prefix}/collection.json": {},
                    f"{prefix}/geotiff/tile.tiff": {"sha256": "ab" * 32, "bytes": tiff_size},
                },
            },
        )
        fixture.catalog("nri", "counties", [OUTPUT_VERSION], OUTPUT_VERSION)
        nri = root / FRI / "nri" / "counties" / OUTPUT_VERSION
        nri.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({"NRI_ID": ["C01001", "C01003"], "RISK_SCORE": [1.5, 2.5]}).to_parquet(
            nri / "baseline.parquet"
        )
        fixture.write(f"{FRI}/nri/counties/{OUTPUT_VERSION}/collection.json", {"title": "FEMA NRI - counties", "description": "NRI county baseline."})
        fixture.write(f"{FRI}/nri/counties/{OUTPUT_VERSION}/NRI_Table_Counties.zip", b"zip")
        fixture.catalog("census-boundaries", "counties", [OUTPUT_VERSION], OUTPUT_VERSION)
        census = root / FRI / "census-boundaries" / "counties" / OUTPUT_VERSION
        census.mkdir(parents=True, exist_ok=True)
        gpd.GeoDataFrame(
            {"STCOFIPS": ["01001"]},
            geometry=[Polygon([(0, 0), (1, 0), (1, 1)])],
            crs="EPSG:4326",
        ).to_parquet(census / "geometry.parquet")
        fixture.write(
            f"{FRI}/census-boundaries/counties/{OUTPUT_VERSION}/collection.json",
            {"title": "Census county boundaries", "description": "County polygons."},
        )
        fixture.write(
            f"_releases/{OUTPUT_VERSION}.json",
            {"publishable": False, "status": "review", "files": {f"{FRI}/fri/counties/{OUTPUT_VERSION}/collection.json": {}}},
        )
        fixture.build_split_layout()
        return fixture

    def build_split_layout(self) -> None:
        """New raw/prepared paths FRI adds under the already released version IDs."""
        fbfm40 = f"{FRI}/landfire/fbfm40/{CLIMATE_VERSION}"
        self.catalog("landfire", "fbfm40", [CLIMATE_VERSION], CLIMATE_VERSION)
        self.write(f"{fbfm40}/collection.json", {"title": "LANDFIRE FBFM40", "description": "LANDFIRE FBFM40 fuel model tiles.", "fri:publication_status": "candidate"})
        self.write(f"{fbfm40}/geotiff/tile.tiff", _geotiff_bytes())
        histograms = f"{FRI}/loca2/prepared-histograms/{CLIMATE_VERSION}"
        self.catalog("loca2", "prepared-histograms", [CLIMATE_VERSION], CLIMATE_VERSION)
        self.write(f"{histograms}/collection.json", {"title": "LOCA2 histograms"})
        store = f"{histograms}/zarr/loca2_ssp245_MID.zarr"
        self.write(
            f"{store}/.zmetadata",
            {
                "metadata": {
                    ".zgroup": {"zarr_format": 2},
                    "tasmin/.zarray": {"shape": [2, 4], "dtype": "<f4", "chunks": [1, 4]},
                    "tasmin/.zattrs": {"_ARRAY_DIMENSIONS": ["bin", "cell"]},
                }
            },
        )
        self.write(f"{store}/.zgroup", {"zarr_format": 2})
        self.write(f"{store}/tasmin/.zarray", {"shape": [2, 4]})
        for chunk in ("0.0", "1.0"):
            self.write(f"{store}/tasmin/{chunk}", b"chunk" + chunk.encode())
        tracts = f"{FRI}/fri/tracts/{OUTPUT_VERSION}"
        self.catalog("fri", "tracts", [OUTPUT_VERSION], OUTPUT_VERSION)
        self.write(f"{tracts}/collection.json", {"title": "Future Risk Index - tracts"})
        self.write(f"{tracts}/preview/tracts.json", {"type": "FeatureCollection"})
        for field in ("DRGT_EALR", "WFIR_EALR"):
            self.write(f"{tracts}/preview/fields/{field}.json", {"field": field})
        for county in ("01001", "01003", "01005"):
            self.write(f"{tracts}/preview/profiles/{county}.json", {"county": county})
        inputs = f"{FRI}/fri/model-inputs/{OUTPUT_VERSION}"
        self.catalog("fri", "model-inputs", [OUTPUT_VERSION], OUTPUT_VERSION)
        self.write(f"{inputs}/collection.json", {"title": "Future Risk Index model inputs"})
        for level in ("counties", "tracts"):
            self.write(f"{inputs}/{level}/area_ids.json", {"level": level})
            self.write(f"{inputs}/{level}/loca2_weights.npz", b"npz" + level.encode())
        self.write(f"{inputs}/counties/fuel_shares.csv", "geoid,share\n01001,0.5\n")
        self.write(
            f"_releases/{CLIMATE_VERSION}-split-layout.json",
            {
                "publishable": True,
                "files": {
                    f"{fbfm40}/collection.json": {},
                    f"{histograms}/collection.json": {},
                },
            },
        )


class _CriTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.fri = FriFixture.build(self.tmp / "fri-bucket")
        self.staging = StagingStorageResource(local_dir=str(self.tmp / "staging"), use_local=True, prefix="hifld")
        self.published = PublishedStorageResource(local_dir=str(self.tmp / "published"), use_local=True)
        self.scoped = self.staging.model_copy(update={"prefix": COLLECTION})

    def tearDown(self):
        self._tmp.cleanup()

    def staged(self, dataset: str, file: str, version: str) -> Path:
        return self.tmp / "staging" / COLLECTION / dataset / file / version

    def mirror(self, dataset="fri", file="counties", version=None, storage_mode=cri.COPIED):
        return cri.mirror_fri_version(
            self.fri.source, self.staging, dataset, file, version, storage_mode=storage_mode
        )

    def catalog_and_promote(self, dataset: str, file: str, version: str) -> None:
        metadata = load_resolved_source_manifest(self.scoped, dataset, file, version).metadata
        summary = summarize_staged_catalog(
            self.scoped, dataset, file, version, dataset, source_metadata=metadata
        )
        write_catalog_metadata(
            self.scoped,
            dataset_slug=dataset,
            file_slug=file,
            version=version,
            quality_dict=summary.quality_manifest,
            dictionary_dict=summary.data_dictionary,
        )
        snapshot_source_metadata(self.scoped, dataset, file, version)
        publish_module._copy_or_generate_geopackage(self.scoped, dataset, file, version)
        published = self.published.model_copy(update={"prefix": COLLECTION})
        with patch.dict(os.environ, {ALLOW_UNPUBLISHABLE_ENV: "1"}):
            publish_module._copy_version_files(self.scoped, published, dataset, file, version)

    def portolan_record(self, dataset: str, file: str, version: str):
        request = portolan_workflow.PortolanPublishRequest(
            collection_slug=COLLECTION,
            dataset_slug=dataset,
            file_slug=file,
            version=version,
            title="",
            description="",
            provider="",
            public_root="https://storage.googleapis.com/hifld-test-published",
            storage_slug="gcp-test-published",
        )
        record = portolan_workflow._prepare_portolan_record(
            request, self.staging, self.published, convert=False, promote=False
        )
        return request, record


class ClimateRiskIndexTests(_CriTestCase):
    def test_latest_version_link_is_the_default_and_explicit_versions_must_be_listed(self):
        self.assertEqual(
            cri.resolve_fri_version(self.fri.source, "fri", "counties"),
            (OUTPUT_VERSION, "latest-version"),
        )
        self.assertEqual(
            cri.resolve_fri_version(self.fri.source, "fri", "counties", OLD_OUTPUT_VERSION),
            (OLD_OUTPUT_VERSION, "explicit"),
        )
        for version in ("v20990101T000000Z", "v1.0.0", "../v20261111T211638Z"):
            with self.subTest(version=version), self.assertRaises(ValueError):
                cri.resolve_fri_version(self.fri.source, "fri", "counties", version)

    def test_mirror_copies_one_version_verbatim_and_records_the_copy(self):
        result = self.mirror()

        version_dir = self.staged("fri", "counties", OUTPUT_VERSION)
        source_dir = self.tmp / "fri-bucket" / FRI / "fri" / "counties" / OUTPUT_VERSION
        for relative in ("geoparquet/counties.parquet", "LICENSE.md", "collection.json", "preview/counties.json"):
            self.assertEqual((version_dir / relative).read_bytes(), (source_dir / relative).read_bytes())
        self.assertFalse(self.staged("fri", "counties", OLD_OUTPUT_VERSION).exists())
        self.assertEqual(result["copied_count"], 4)
        self.assertEqual(result["partition_key"], f"{COLLECTION}/fri/counties/{OUTPUT_VERSION}")
        manifest = json.loads((version_dir / MIRROR_MANIFEST_PATH).read_text())
        self.assertEqual(manifest["version"], OUTPUT_VERSION)
        self.assertEqual([item["path"] for item in manifest["objects"]], sorted(item["path"] for item in manifest["objects"]))
        for item in manifest["objects"]:
            self.assertTrue(item["source_uri"].endswith(f"fri/counties/{OUTPUT_VERSION}/{item['path']}"))
            self.assertTrue(item["generation"] and item["md5"] and item["crc32c"])
            self.assertEqual(item["size"], (source_dir / item["path"]).stat().st_size)
        self.assertEqual(manifest["hifld_generated"], ["metadata/source_manifest.json"])
        source_manifest = json.loads((version_dir / "metadata/source_manifest.json").read_text())
        self.assertEqual(source_manifest["title"], "Future Risk Index - counties")
        status = json.loads((version_dir / UPSTREAM_STATUS_PATH).read_text())
        self.assertFalse(status["publishable"])
        self.assertEqual(status["release_status"], "review")
        collections = json.loads((self.tmp / "staging" / COLLECTION / "metadata/collections.json").read_text())
        self.assertEqual(collections[0]["name"], "Climate Risk Index")
        self.assertIn("Fulton Ring", collections[0]["description"])
        self.assertIn("Public Environmental Data Partners", collections[0]["description"])

    def test_rerun_is_idempotent(self):
        self.mirror()
        version_dir = self.staged("fri", "counties", OUTPUT_VERSION)
        manifest_before = (version_dir / MIRROR_MANIFEST_PATH).read_bytes()

        result = self.mirror(version=OUTPUT_VERSION)

        self.assertEqual(result["copied_count"], 0)
        self.assertEqual(result["skipped_count"], 4)
        self.assertEqual((version_dir / MIRROR_MANIFEST_PATH).read_bytes(), manifest_before)

    def test_differing_staged_object_fails_without_overwriting(self):
        self.mirror()
        tampered = self.staged("fri", "counties", OUTPUT_VERSION) / "LICENSE.md"
        tampered.write_text("changed")
        missing = self.staged("fri", "counties", OUTPUT_VERSION) / "preview/counties.json"
        missing.unlink()

        with self.assertRaisesRegex(ValueError, "refusing to overwrite: LICENSE.md"):
            self.mirror()

        self.assertEqual(tampered.read_text(), "changed")
        self.assertFalse(missing.exists())

    def test_gcs_staging_uses_server_side_rewrite_with_pinned_generation(self):
        blob = SimpleNamespace(
            name=f"{FRI}/loca2/loca2/{CLIMATE_VERSION}/netcdf/historical.nc",
            size=23_000_000_000,
            generation=123,
            md5_hash="bWQ1",
            crc32c="Y3JjMzJj",
        )
        client = MagicMock()
        client.list_blobs.return_value = [blob]
        source = cri.FriSource(StagingStorageResource(bucket="future-risk-index-results", use_local=False))
        staging = StagingStorageResource(bucket="hifld-staging", use_local=False)
        target = f"{COLLECTION}/loca2/loca2/{CLIMATE_VERSION}/netcdf/historical.nc"
        created = StorageObjectSnapshot(target, blob.size, "9", "bWQ1", "Y3JjMzJj")
        with patch.object(cri.gcs_storage.Client, "create_anonymous_client", return_value=client), \
            patch.object(cri, "resolve_fri_version", return_value=(CLIMATE_VERSION, "latest-version")), \
            patch.object(cri.FriSource, "read_json", return_value=None), \
            patch.object(StagingStorageResource, "object_snapshot", return_value=None), \
            patch.object(StagingStorageResource, "object_exists", return_value=False), \
            patch.object(StagingStorageResource, "write_key_if_unchanged"), \
            patch.object(StagingStorageResource, "write_key"), \
            patch.object(StagingStorageResource, "copy_key_to_if_unchanged", return_value=created) as rewrite, \
            patch.object(StagingStorageResource, "download_key_to") as download, \
            patch.object(cri, "write_immutable_object") as write_manifest:
            result = cri.mirror_fri_version(source, staging, "loca2", "loca2")

        client.list_blobs.assert_called_once_with(
            "future-risk-index-results", prefix=f"{FRI}/loca2/loca2/{CLIMATE_VERSION}/", page_size=1000
        )
        rewrite.assert_called_once()
        self.assertEqual(rewrite.call_args.kwargs["source_snapshot"].generation, "123")
        self.assertIsNone(rewrite.call_args.kwargs["destination_snapshot"])
        self.assertEqual(rewrite.call_args.args[0].prefix, COLLECTION)
        self.assertEqual(rewrite.call_args.args[2], target)
        download.assert_not_called()
        self.assertEqual(result["copied_bytes"], 23_000_000_000)
        self.assertEqual(write_manifest.call_args.args[1], f"{target.rsplit('/netcdf/', 1)[0]}/{MIRROR_MANIFEST_PATH}")

    def test_ingest_assets_and_partitions_are_collection_qualified(self):
        keys = [next(iter(asset_def.keys)) for asset_def in cri.climate_risk_index_ingest_assets]
        self.assertIn(AssetKey(["ingest", COLLECTION, "fri", "counties"]), keys)
        self.assertIn(AssetKey(["ingest", COLLECTION, "landfire", "fbfm40"]), keys)
        self.assertEqual(len(keys), len(cri.FRI_DATASET_FILES))
        self.assertIn((COLLECTION, "nri", "tracts"), SUPPORTED_COLLECTION_DATASET_FILE_PAIRS)
        identity = parse_publish_partition_identity(self.mirror()["partition_key"])
        self.assertEqual(
            (identity.collection, identity.dataset_slug, identity.file_slug, identity.version, identity.collection_qualified),
            (COLLECTION, "fri", "counties", OUTPUT_VERSION, True),
        )

    def test_ingest_asset_registers_its_partition(self):
        asset_def = next(
            asset_def for asset_def in cri.climate_risk_index_ingest_assets
            if next(iter(asset_def.keys)).path[-2:] == ["fri", "counties"]
        )
        instance = DagsterInstance.ephemeral()
        context = SimpleNamespace(instance=instance, log=MagicMock())
        with patch.object(cri.FriSource, "from_env", return_value=self.fri.source):
            asset_def.op.compute_fn.decorated_fn(context, cri.FriIngestConfig(), self.staging)
        self.assertEqual(
            instance.get_dynamic_partitions(PUBLISH_PARTITION_NAME),
            [f"{COLLECTION}/fri/counties/{OUTPUT_VERSION}"],
        )

    def test_discovery_registers_geoparquet_only_and_archive_only_mirrored_versions(self):
        self.mirror()
        self.mirror("landfire", "landfire")
        incomplete = self.staged("fri", "counties", "v20991231T000000Z") / "geoparquet"
        incomplete.mkdir(parents=True)
        (incomplete / "partial.parquet").write_bytes(b"partial")

        self.assertEqual(
            sorted(_iter_staged_version_paths(self.scoped)),
            [("fri", "counties", OUTPUT_VERSION), ("landfire", "landfire", CLIMATE_VERSION)],
        )
        context = build_sensor_context(instance=DagsterInstance.ephemeral())
        with patch.dict(os.environ, {"HIFLD_STAGING_COLLECTIONS": f"hifld,{COLLECTION}"}), patch(
            "dagster_hifld.definitions.StagingStorageResource.from_env", return_value=self.staging
        ):
            result = version_discovery_sensor(context)
        self.assertEqual(
            sorted(result.dynamic_partitions_requests[0].partition_keys),
            [f"{COLLECTION}/fri/counties/{OUTPUT_VERSION}", f"{COLLECTION}/landfire/landfire/{CLIMATE_VERSION}"],
        )

    def test_gcs_discovery_accepts_mirror_manifests_only_for_valid_versions(self):
        names = [
            f"fri/counties/{OUTPUT_VERSION}/{MIRROR_MANIFEST_PATH}",
            f"fri/counties/{OUTPUT_VERSION}/geoparquet/counties.parquet",
            f"fri/counties/latest/{MIRROR_MANIFEST_PATH}",
            f"fri/counties/v20991231T000000Z/geoparquet/partial.parquet",
        ]
        self.assertEqual(
            list(_iter_validated_gcs_staged_versions(names)),
            [("fri", "counties", OUTPUT_VERSION)],
        )

    def test_catalog_reads_mirrored_geoparquet(self):
        self.mirror()
        summary = summarize_staged_catalog(self.scoped, "fri", "counties", OUTPUT_VERSION, "fri")
        quality = summary.quality_manifest
        self.assertEqual(quality["catalog_mode"], "geoparquet")
        self.assertEqual(quality["feature_count"], 2)
        self.assertEqual(quality["geometry_type"], "Polygon")
        self.assertEqual(quality["bounds"], [0.0, 0.0, 2.0, 2.0])
        self.assertTrue(quality["quality_check_passed"])
        self.assertEqual(
            [column["name"] for column in summary.data_dictionary["columns"]],
            ["geoid", "STATE", "state", "geometry"],
        )

    def test_catalog_inventories_archive_only_version(self):
        self.mirror("landfire", "landfire")
        metadata = load_resolved_source_manifest(
            self.scoped, "landfire", "landfire", CLIMATE_VERSION
        ).metadata
        summary = summarize_staged_catalog(
            self.scoped, "landfire", "landfire", CLIMATE_VERSION, "landfire", source_metadata=metadata
        )
        quality = summary.quality_manifest
        self.assertEqual(quality["catalog_mode"], "archive")
        self.assertEqual(quality["file_count"], 6)
        self.assertTrue(quality["quality_check_passed"])
        self.assertEqual(quality["formats"]["zarr"]["file_count"], 2)
        self.assertEqual(quality["file_details"]["netcdf"][0]["netcdf_variant"], "netcdf4_hdf5")
        self.assertEqual(
            quality["file_details"]["zarr"][0]["variables"]["tas"]["dims"], ["time", "cell"]
        )
        geotiff = quality["file_details"]["geotiff"][0]
        self.assertEqual((geotiff["width"], geotiff["height"], geotiff["crs"]), (40, 20, "EPSG:5070"))
        self.assertEqual(geotiff["bounds"], [-2362395.0, 3266805.0, -2361195.0, 3267405.0])
        self.assertEqual(quality["bounds_crs"], "EPSG:5070")
        self.assertEqual(summary.data_dictionary["columns"], [])
        self.assertEqual(summary.data_dictionary["title"], "LANDFIRE fuel models")

        (self.staged("landfire", "landfire", CLIMATE_VERSION) / "netcdf/tas.nc").unlink()
        quality = summarize_staged_catalog(
            self.scoped, "landfire", "landfire", CLIMATE_VERSION, "landfire"
        ).quality_manifest
        self.assertFalse(quality["quality_check_passed"])
        self.assertEqual(quality["missing_objects"], ["netcdf/tas.nc"])

    def test_publish_skips_conversions_for_archive_only_and_copies_files_as_is(self):
        self.mirror("landfire", "landfire")
        for function, format_name in (
            (publish_module._copy_or_generate_geopackage, "geopackage"),
            (publish_module._write_and_publish_geoparquet, "geoparquet"),
            (publish_module._write_and_publish_pmtiles, "pmtiles"),
            (publish_module._write_and_publish_shapefile_zip, "shapefile"),
        ):
            with self.subTest(format=format_name), patch.object(
                StagingStorageResource, "get_local_version_dir", side_effect=AssertionError("downloaded")
            ):
                outputs = function(self.scoped, "landfire", "landfire", CLIMATE_VERSION)
                self.assertEqual(
                    [(output.format_type, output.source_metadata) for output in outputs],
                    [(format_name, {"skip_reason": ARCHIVE_ONLY_SKIP_REASON})],
                )
        published = self.published.model_copy(update={"prefix": COLLECTION})
        copied = publish_module._copy_version_files(self.scoped, published, "landfire", "landfire", CLIMATE_VERSION)
        version_dir = self.staged("landfire", "landfire", CLIMATE_VERSION)
        published_dir = self.tmp / "published" / COLLECTION / "landfire/landfire" / CLIMATE_VERSION
        self.assertEqual(len(copied), len([path for path in version_dir.rglob("*") if path.is_file()]))
        self.assertEqual(
            (published_dir / "geotiff/tile.tiff").read_bytes(),
            (version_dir / "geotiff/tile.tiff").read_bytes(),
        )

    def test_publish_reuses_mirrored_geoparquet_and_never_deletes_it(self):
        self.mirror()
        parquet = self.staged("fri", "counties", OUTPUT_VERSION) / "geoparquet/counties.parquet"
        original = parquet.read_bytes()
        with patch.dict(os.environ, {"HIFLD_PUBLISH_OVERWRITE": "true"}):
            geopackage = publish_module._copy_or_generate_geopackage(self.scoped, "fri", "counties", OUTPUT_VERSION)
            geoparquet = publish_module._write_and_publish_geoparquet(self.scoped, "fri", "counties", OUTPUT_VERSION)
        self.assertEqual(parquet.read_bytes(), original)
        self.assertEqual([output.path.rsplit("/", 1)[-1] for output in geoparquet], ["counties.parquet"])
        self.assertEqual(geopackage[0].source_metadata, {"renamed_columns": {"state": "state_2"}})
        written = gpd.read_file(self.staged("fri", "counties", OUTPUT_VERSION) / "geopackage/counties.gpkg")
        self.assertEqual(len(written), 2)
        self.assertIn("state_2", written.columns)

    def test_promotion_refuses_versions_fri_has_not_released(self):
        self.mirror()
        published = self.published.model_copy(update={"prefix": COLLECTION})
        with self.assertRaisesRegex(ValueError, "release_status='review'"):
            publish_module._copy_version_files(self.scoped, published, "fri", "counties", OUTPUT_VERSION)
        self.assertFalse((self.tmp / "published" / COLLECTION / "fri").exists())

        with patch.dict(os.environ, {ALLOW_UNPUBLISHABLE_ENV: "1"}):
            copied = publish_module._copy_version_files(self.scoped, published, "fri", "counties", OUTPUT_VERSION)
        license_key = f"{COLLECTION}/fri/counties/{OUTPUT_VERSION}/LICENSE.md"
        self.assertIn(license_key, copied)
        self.assertEqual((self.tmp / "published" / license_key).read_text(), "# Source data rights\n")

    def test_portolan_request_for_climate_risk_index_never_gets_hifld_archive_mark(self):
        from dagster_hifld.portolan import workflow

        context = SimpleNamespace(partition_key=f"{COLLECTION}/fri/counties/{OUTPUT_VERSION}")
        with patch.dict(
            os.environ,
            {"HIFLD_PORTOLAN_ENABLED": "1", "HIFLD_PORTOLAN_ARCHIVE_PUBLIC_DOMAIN": "1"},
        ), patch.object(workflow, "publish_portolan_record", return_value="g1") as publish:
            publish_portolan_catalog.node_def.compute_fn.decorated_fn(context, self.staging, self.published)
        request = publish.call_args.args[0]
        self.assertEqual(request.collection_slug, COLLECTION)
        self.assertFalse(request.archive_public_domain)
        self.assertEqual(request.resolved_license, ("other", None))
        self.assertEqual(publish.call_args.kwargs["staging"].prefix, COLLECTION)


    def test_referenced_ingest_copies_metadata_but_no_data_objects(self):
        result = self.mirror("landfire", "landfire", storage_mode=cri.REFERENCED)

        version_dir = self.staged("landfire", "landfire", CLIMATE_VERSION)
        staged = sorted(
            path.relative_to(version_dir).as_posix()
            for path in version_dir.rglob("*")
            if path.is_file()
        )
        self.assertEqual(
            staged,
            [
                "collection.json",
                MIRROR_MANIFEST_PATH,
                "metadata/source_manifest.json",
                UPSTREAM_STATUS_PATH,
            ],
        )
        self.assertEqual((result["copied_count"], result["referenced_count"]), (2, 4))
        manifest = json.loads((version_dir / MIRROR_MANIFEST_PATH).read_text())
        self.assertEqual(manifest["storage_mode"], cri.REFERENCED)
        self.assertEqual(manifest["source"]["storage_slug"], "gcp-future-risk-index-results")
        storage = {item["path"]: item["storage"] for item in manifest["objects"]}
        self.assertEqual(storage["geotiff/tile.tiff"], "upstream")
        self.assertEqual(storage["zarr/tas.zarr/.zmetadata"], "upstream")
        self.assertEqual(storage["metadata/source_manifest.json"], "hifld")
        tile = next(item for item in manifest["objects"] if item["path"] == "geotiff/tile.tiff")
        self.assertEqual(tile["sha256"], "ab" * 32)
        self.assertTrue(tile["generation"] and tile["md5"] and tile["crc32c"])
        self.assertEqual(self.mirror("landfire", "landfire", storage_mode=cri.REFERENCED)["copied_count"], 0)

    def test_referenced_catalog_reads_headers_from_upstream_with_range_reads(self):
        self.mirror("landfire", "landfire", storage_mode=cri.REFERENCED)
        source_dir = self.tmp / "fri-bucket" / FRI / "landfire" / "landfire" / CLIMATE_VERSION
        calls = []

        def fake_range(source, item, length):
            calls.append((item["path"], length))
            return (source_dir / item["path"]).read_bytes()[:length]

        with patch("dagster_hifld.mirrored_versions.read_upstream_range", side_effect=fake_range):
            quality = summarize_staged_catalog(
                self.scoped, "landfire", "landfire", CLIMATE_VERSION, "landfire"
            ).quality_manifest

        self.assertEqual(
            sorted(path for path, _length in calls),
            ["geotiff/tile.tiff", "netcdf/tas.nc", "zarr/tas.zarr/.zmetadata"],
        )
        self.assertTrue(all(length <= 1024 * 1024 for _path, length in calls))
        self.assertEqual(quality["storage_mode"], cri.REFERENCED)
        self.assertTrue(quality["quality_check_passed"])
        self.assertEqual((quality["referenced_file_count"], quality["file_count"]), (4, 6))
        self.assertEqual(quality["file_details"]["geotiff"][0]["crs"], "EPSG:5070")

    def test_referenced_publish_copies_only_hifld_owned_files(self):
        self.mirror("landfire", "landfire", storage_mode=cri.REFERENCED)
        self.catalog_and_promote("landfire", "landfire", CLIMATE_VERSION)
        published_dir = self.tmp / "published" / COLLECTION / "landfire/landfire" / CLIMATE_VERSION
        published = sorted(
            path.relative_to(published_dir).as_posix()
            for path in published_dir.rglob("*")
            if path.is_file()
        )
        self.assertFalse(any(path.startswith(("geotiff/", "netcdf/", "zarr/")) for path in published))
        self.assertIn(MIRROR_MANIFEST_PATH, published)
        self.assertIn("metadata/quality_manifest.json", published)

    def test_portolan_record_uses_upstream_canonical_location_for_referenced_objects(self):
        with patch.object(
            cri.FriSource,
            "public_base_url",
            new_callable=PropertyMock,
            return_value="https://storage.googleapis.com/future-risk-index-results",
        ):
            self.mirror("landfire", "landfire", storage_mode=cri.REFERENCED)
        self.catalog_and_promote("landfire", "landfire", CLIMATE_VERSION)
        manifest = json.loads(
            (self.staged("landfire", "landfire", CLIMATE_VERSION) / MIRROR_MANIFEST_PATH).read_text()
        )
        generations = {item["path"]: item["generation"] for item in manifest["objects"]}

        _request, record = self.portolan_record("landfire", "landfire", CLIMATE_VERSION)

        self.assertEqual((record.spatial_status, record.feature_count), ("non_spatial_source", 0))
        upstream = {asset.relative_path: asset for asset in record.assets if asset.storage_slug == "gcp-future-risk-index-results"}
        self.assertEqual(sorted(upstream), ["geotiff/tile.tiff", "netcdf/tas.nc", "zarr/tas.zarr"])
        tile = upstream["geotiff/tile.tiff"]
        self.assertEqual(
            tile.href,
            "https://storage.googleapis.com/future-risk-index-results/"
            f"{FRI}/landfire/landfire/{CLIMATE_VERSION}/geotiff/tile.tiff",
        )
        self.assertEqual(tile.storage_revision, generations["geotiff/tile.tiff"])
        self.assertEqual(tile.sha256, "ab" * 32)
        self.assertIsNone(upstream["netcdf/tas.nc"].sha256)
        store = upstream["zarr/tas.zarr"]
        self.assertTrue(store.href.endswith(f"/landfire/landfire/{CLIMATE_VERSION}/zarr/tas.zarr/"))
        self.assertEqual(store.media_type, "application/vnd+zarr")
        hifld_owned = [asset for asset in record.assets if asset.storage_slug == "gcp-test-published"]
        self.assertTrue(hifld_owned)
        self.assertTrue(all(asset.href.startswith("https://storage.googleapis.com/hifld-test-published/") for asset in hifld_owned))

    def test_portolan_publishes_records_for_tabular_root_geoparquet_and_archive_versions(self):
        cases = (
            ("nri", "counties", OUTPUT_VERSION, cri.COPIED, "non_spatial_source", 2),
            ("census-boundaries", "counties", OUTPUT_VERSION, cri.COPIED, "spatial", 1),
            ("landfire", "landfire", CLIMATE_VERSION, cri.REFERENCED, "non_spatial_source", 0),
            ("fri", "counties", OUTPUT_VERSION, cri.COPIED, "spatial", 2),
        )
        for dataset, file, version, mode, status, features in cases:
            self.mirror(dataset, file, storage_mode=mode)
            self.catalog_and_promote(dataset, file, version)
            request, record = self.portolan_record(dataset, file, version)
            with self.subTest(dataset=dataset):
                self.assertEqual((record.spatial_status, record.feature_count), (status, features))
                portolan_workflow._publish_catalog((record,), request, self.published)
        database = next((self.tmp / "published").rglob("*.sqlite"))
        import sqlite3

        with sqlite3.connect(database) as connection:
            versions = dict(connection.execute("SELECT version_path, spatial_status FROM versions"))
            slugs = {row[0] for row in connection.execute("SELECT storage_slug FROM asset_locations")}
        self.assertEqual(len(versions), 4)
        self.assertEqual(versions[f"{COLLECTION}/census-boundaries/counties/{OUTPUT_VERSION}"], "spatial")
        self.assertIn("gcp-future-risk-index-results", slugs)
        _request, census = self.portolan_record("census-boundaries", "counties", OUTPUT_VERSION)
        self.assertEqual(census.geometry_column, "geometry")
        self.assertIsNotNone(census.crs84_bbox)

    def test_split_layout_pairs_and_storage_modes(self):
        modes = {(dataset, file): mode for dataset, file, mode, _ in cri.FRI_DATASET_FILES}
        raw = cri.FRI_RAW_FILE_SLUGS
        self.assertEqual(
            modes,
            {
                ("fri", "counties"): cri.COPIED,
                ("fri", "tracts"): cri.COPIED,
                ("fri", "model-inputs"): cri.COPIED,
                ("nri", "counties"): cri.COPIED,
                ("nri", "tracts"): cri.COPIED,
                ("census-boundaries", "counties"): cri.COPIED,
                ("census-boundaries", "tracts"): cri.COPIED,
                ("loca2", raw["loca2"]): cri.REFERENCED,
                ("loca2", "prepared-histograms"): cri.COPIED,
                ("nex-gddp-cmip6", raw["nex-gddp-cmip6"]): cri.REFERENCED,
                ("nex-gddp-cmip6", "prepared-monthly-means"): cri.COPIED,
                ("nex-gddp-fwi", raw["nex-gddp-fwi"]): cri.REFERENCED,
                ("nex-gddp-fwi", "prepared-annual"): cri.COPIED,
                ("landfire", "fbfm40"): cri.COPIED,
            },
        )
        self.assertEqual(
            raw, {"loca2": "raw-daily", "nex-gddp-cmip6": "raw-daily", "nex-gddp-fwi": "raw-annual"}
        )
        for pair in cri.RETIRED_FRI_DATASET_FILES:
            self.assertNotIn(pair, modes)
            self.assertNotIn((COLLECTION, *pair), SUPPORTED_COLLECTION_DATASET_FILE_PAIRS)
        keys = {next(iter(asset_def.keys)) for asset_def in cri.climate_risk_index_ingest_assets}
        self.assertEqual(keys, {AssetKey(["ingest", COLLECTION, *pair]) for pair in modes})

    def test_supplementary_release_manifest_releases_split_layout_paths(self):
        self.mirror("landfire", "fbfm40")
        status = json.loads((self.staged("landfire", "fbfm40", CLIMATE_VERSION) / UPSTREAM_STATUS_PATH).read_text())
        self.assertTrue(status["publishable"])
        self.assertTrue(status["release_manifest_uri"].endswith(f"_releases/{CLIMATE_VERSION}-split-layout.json"))
        self.mirror("landfire", "landfire")
        status = json.loads((self.staged("landfire", "landfire", CLIMATE_VERSION) / UPSTREAM_STATUS_PATH).read_text())
        self.assertTrue(status["publishable"])
        self.assertTrue(status["release_manifest_uri"].endswith(f"_releases/{CLIMATE_VERSION}.json"))
        manifest = json.loads((self.staged("landfire", "landfire", CLIMATE_VERSION) / MIRROR_MANIFEST_PATH).read_text())
        self.assertEqual(next(item for item in manifest["objects"] if item["path"] == "geotiff/tile.tiff")["sha256"], "ab" * 32)
        self.mirror("fri", "model-inputs")
        status = json.loads((self.staged("fri", "model-inputs", OUTPUT_VERSION) / UPSTREAM_STATUS_PATH).read_text())
        self.assertFalse(status["publishable"])
        self.assertFalse(status["version_in_release"])
        self.assertTrue(status["release_manifest_uri"].endswith(f"_releases/{OUTPUT_VERSION}.json"))

    def test_copied_prepared_zarr_publishes_one_hifld_asset_per_store(self):
        result = self.mirror("loca2", "prepared-histograms")
        self.assertEqual(result["referenced_count"], 0)
        self.catalog_and_promote("loca2", "prepared-histograms", CLIMATE_VERSION)
        published_store = (
            self.tmp / "published" / COLLECTION / "loca2/prepared-histograms" / CLIMATE_VERSION
            / "zarr/loca2_ssp245_MID.zarr"
        )
        self.assertTrue((published_store / ".zmetadata").is_file())
        store_bytes = sum(path.stat().st_size for path in published_store.rglob("*") if path.is_file())

        _request, record = self.portolan_record("loca2", "prepared-histograms", CLIMATE_VERSION)

        zarr_assets = [asset for asset in record.assets if asset.format_key == "zarr"]
        self.assertEqual(len(zarr_assets), 1)
        store = zarr_assets[0]
        self.assertEqual(store.relative_path, "zarr/loca2_ssp245_MID.zarr")
        self.assertEqual(store.media_type, "application/vnd+zarr")
        self.assertEqual(store.storage_slug, "gcp-test-published")
        self.assertEqual(store.size_bytes, store_bytes)
        self.assertIsNone(store.sha256)
        self.assertEqual(
            store.href,
            "https://storage.googleapis.com/hifld-test-published/"
            f"{COLLECTION}/loca2/prepared-histograms/{CLIMATE_VERSION}/zarr/loca2_ssp245_MID.zarr/",
        )
        self.assertFalse(any("/tasmin/" in (asset.relative_path or "") for asset in record.assets))

    def test_mirrored_file_labels_override_shared_version_boilerplate(self):
        raw_prefix = f"{FRI}/loca2/raw-daily/{CLIMATE_VERSION}"
        self.fri.catalog("loca2", "raw-daily", [CLIMATE_VERSION], CLIMATE_VERSION)
        self.fri.write(f"{raw_prefix}/collection.json", {"title": "LOCA2 raw daily inputs"})
        self.fri.write(f"{raw_prefix}/netcdf/tasmin.nc", b"\x89HDF\r\n\x1a\n" + b"\0" * 64)
        boilerplate = {
            "title": "LOCA2 minimum temperature",
            "description": "County Future Risk Index reconstructed from FEMA's archive.",
        }
        for file, mode, title, description in (
            (
                "raw-daily",
                cri.REFERENCED,
                "LOCA2 daily minimum temperature — raw daily NetCDF",
                "Raw daily minimum-temperature source NetCDF files.",
            ),
            (
                "prepared-histograms",
                cri.COPIED,
                "LOCA2 daily minimum temperature — prepared histograms",
                "Temperature histograms prepared from the raw daily inputs (Zarr).",
            ),
        ):
            with self.subTest(file=file):
                self.fri.write(
                    f"{FRI}/loca2/{file}/catalog.json",
                    {
                        "title": title,
                        "description": description,
                        "links": [{"rel": "latest-version", "href": f"{CLIMATE_VERSION}/collection.json"}],
                    },
                )
                source_key = f"{FRI}/loca2/{file}/{CLIMATE_VERSION}/metadata/source_manifest.json"
                self.fri.write(source_key, boilerplate)
                original = (self.fri.root / source_key).read_bytes()
                self.mirror("loca2", file, storage_mode=mode)
                self.catalog_and_promote("loca2", file, CLIMATE_VERSION)
                request, record = self.portolan_record("loca2", file, CLIMATE_VERSION)
                self.assertEqual((record.title, record.description), (title, description))
                portolan_workflow._publish_catalog((record,), request, self.published)
                self.assertEqual((self.fri.root / source_key).read_bytes(), original)
                staged_source = self.staged("loca2", file, CLIMATE_VERSION) / "metadata/source_manifest.json"
                self.assertEqual(staged_source.read_bytes(), original)

    def test_mirrored_file_labels_fall_back_when_file_catalog_has_no_text(self):
        self.fri.write(
            f"{FRI}/landfire/landfire/catalog.json",
            {"links": [{"rel": "latest-version", "href": f"{CLIMATE_VERSION}/collection.json"}]},
        )
        self.mirror("landfire", "landfire")
        self.catalog_and_promote("landfire", "landfire", CLIMATE_VERSION)
        _request, record = self.portolan_record("landfire", "landfire", CLIMATE_VERSION)
        self.assertEqual(record.title, "LANDFIRE fuel models")
        self.assertEqual(record.description, "LANDFIRE FBFM40 tiles.")

    def test_fanned_out_preview_directories_are_one_asset_each(self):
        self.mirror("fri", "tracts")
        self.catalog_and_promote("fri", "tracts", OUTPUT_VERSION)

        _request, record = self.portolan_record("fri", "tracts", OUTPUT_VERSION)

        preview = {asset.relative_path: asset for asset in record.assets if asset.format_key == "preview"}
        self.assertEqual(sorted(preview), ["preview/fields", "preview/profiles", "preview/tracts.json"])
        profiles = preview["preview/profiles"]
        self.assertEqual(profiles.media_type, "application/json")
        self.assertTrue(profiles.href.endswith(f"/fri/tracts/{OUTPUT_VERSION}/preview/profiles/"))
        source_dir = self.tmp / "fri-bucket" / FRI / "fri" / "tracts" / OUTPUT_VERSION / "preview/profiles"
        self.assertEqual(profiles.size_bytes, sum(path.stat().st_size for path in source_dir.iterdir()))
        self.assertIsNotNone(preview["preview/tracts.json"].sha256)
        self.assertEqual(len({asset.key for asset in record.assets}), len(record.assets))

    def test_grouping_applies_to_referenced_preview_directories(self):
        self.assertEqual(mirrored_versions.asset_group_path("preview/profiles/01001.json"), "preview/profiles")
        self.assertEqual(mirrored_versions.asset_group_path("zarr/a.zarr/tas/0.0"), "zarr/a.zarr")
        self.assertEqual(mirrored_versions.asset_group_path("preview/a.zarr/.zmetadata"), "preview/a.zarr")
        self.assertIsNone(mirrored_versions.asset_group_path("preview/tracts.json"))
        self.assertIsNone(mirrored_versions.asset_group_path("netcdf/tas.nc"))
        self.assertIsNone(mirrored_versions.asset_group_path("prepared/area_ids.json"))

    def test_model_inputs_keep_county_and_tract_sub_paths(self):
        result = self.mirror("fri", "model-inputs")
        self.assertEqual(result["referenced_count"], 0)
        version_dir = self.staged("fri", "model-inputs", OUTPUT_VERSION)
        for relative in ("counties/area_ids.json", "tracts/area_ids.json", "counties/fuel_shares.csv"):
            self.assertTrue((version_dir / relative).is_file(), relative)
        self.catalog_and_promote("fri", "model-inputs", OUTPUT_VERSION)
        _request, record = self.portolan_record("fri", "model-inputs", OUTPUT_VERSION)
        self.assertIn("tracts/loca2_weights.npz", {asset.relative_path for asset in record.assets})


class PortolanUnpublishTests(_CriTestCase):
    """Retire a published pair without touching data, as the split cutover does."""

    PUBLIC_ROOT = "https://storage.googleapis.com/hifld-test-published"

    def publish(self, dataset, file, version=None, *, use_release_pointer=True):
        version = version or (CLIMATE_VERSION if dataset == "landfire" else OUTPUT_VERSION)
        if not self.staged(dataset, file, version).exists():
            self.mirror(dataset, file, version)
            self.catalog_and_promote(dataset, file, version)
        request, record = self.portolan_record(dataset, file, version)
        return portolan_workflow._publish_catalog(
            (record,), request, self.published, use_release_pointer=use_release_pointer
        )

    def unpublish(self, dataset, file, version, **kwargs):
        return portolan_workflow.unpublish_portolan_version(
            COLLECTION, dataset, file, version, public_root=self.PUBLIC_ROOT,
            published=self.published, **kwargs,
        )

    def pointer(self) -> dict:
        return json.loads((self.tmp / "published" / "_catalog/current.json").read_text())

    def release_root(self) -> Path:
        return self.tmp / "published" / "releases" / self.pointer()["generation"]

    def sqlite_rows(self, query: str) -> list:
        import sqlite3

        with sqlite3.connect(self.tmp / "published" / self.pointer()["catalog_key"]) as connection:
            return connection.execute(query).fetchall()

    def child_hrefs(self, document: Path) -> list[str]:
        return [link["href"] for link in json.loads(document.read_text())["links"] if link["rel"] == "child"]

    def data_files(self) -> dict[str, bytes]:
        root = self.tmp / "published" / COLLECTION
        return {path.relative_to(root).as_posix(): path.read_bytes() for path in root.rglob("*") if path.is_file()}

    def test_unpublishing_the_last_version_drops_the_file_but_keeps_the_dataset_and_data(self):
        self.publish("landfire", "landfire")
        old_generation = self.publish("landfire", "fbfm40")
        data_before = self.data_files()
        old_release = self.release_root()
        old_release_files = {path: path.read_bytes() for path in old_release.rglob("*") if path.is_file()}

        result = self.unpublish("landfire", "landfire", CLIMATE_VERSION)

        self.assertEqual(result["removed"], {"version": True, "file": True, "dataset": False, "collection": False})
        new_generation = self.pointer()["generation"]
        self.assertNotEqual(new_generation, old_generation)
        self.assertEqual(result["catalog_generation"], new_generation)
        release = self.release_root()
        dataset_catalog = release / COLLECTION / "landfire/catalog.json"
        hrefs = self.child_hrefs(dataset_catalog)
        self.assertEqual(hrefs, [f"{self.PUBLIC_ROOT}/releases/{new_generation}/{COLLECTION}/landfire/fbfm40/catalog.json"])
        self.assertFalse((release / COLLECTION / "landfire/landfire").exists())
        self.assertTrue((release / COLLECTION / "landfire/fbfm40" / CLIMATE_VERSION / "collection.json").is_file())
        self.assertEqual(
            self.sqlite_rows("SELECT file_path FROM files WHERE file_path LIKE '%/landfire/%'"),
            [(f"{COLLECTION}/landfire/fbfm40",)],
        )
        self.assertEqual(self.sqlite_rows("SELECT count(*) FROM versions WHERE file_path LIKE '%landfire/landfire'"), [(0,)])
        self.assertEqual(self.sqlite_rows("SELECT count(*) FROM asset_objects WHERE asset_path LIKE '%landfire/landfire/%'"), [(0,)])
        self.assertEqual(self.sqlite_rows("SELECT count(*) FROM file_fts WHERE file_path LIKE '%landfire/landfire'"), [(0,)])
        self.assertEqual(self.sqlite_rows("SELECT catalog_generation FROM catalog_metadata"), [(new_generation,)])
        for document in release.rglob("*.json"):
            self.assertNotIn(f"releases/{old_generation}/", document.read_text(), document)
        self.assertEqual(self.data_files(), data_before)
        self.assertEqual({path: path.read_bytes() for path in old_release.rglob("*") if path.is_file()}, old_release_files)

        with self.assertRaises(LookupError):
            self.unpublish("landfire", "landfire", CLIMATE_VERSION)
        self.assertEqual(self.pointer()["generation"], new_generation)

        portolan_workflow.rollback_portolan_release(old_generation, published=self.published)
        self.assertEqual(self.pointer()["generation"], old_generation)

    def test_unpublishing_one_of_several_versions_moves_latest(self):
        with patch.dict(os.environ, {ALLOW_UNPUBLISHABLE_ENV: "1"}):
            self.publish("fri", "counties", OLD_OUTPUT_VERSION)
            self.publish("fri", "counties", OUTPUT_VERSION)

        result = self.unpublish("fri", "counties", OUTPUT_VERSION)

        self.assertEqual(result["removed"]["file"], False)
        file_catalog = json.loads((self.release_root() / COLLECTION / "fri/counties/catalog.json").read_text())
        links = {link["rel"]: link for link in file_catalog["links"] if link["rel"] in {"child", "latest-version"}}
        self.assertTrue(links["child"]["href"].endswith(f"/{OLD_OUTPUT_VERSION}/collection.json"))
        self.assertEqual(links["latest-version"]["title"], OLD_OUTPUT_VERSION)
        self.assertEqual(
            self.sqlite_rows("SELECT version_label, is_latest FROM versions WHERE file_path LIKE '%fri/counties'"),
            [(OLD_OUTPUT_VERSION, 1)],
        )
        self.assertEqual(self.sqlite_rows("SELECT latest_version FROM files WHERE file_path LIKE '%fri/counties'"), [(OLD_OUTPUT_VERSION,)])

    def test_unpublishing_a_whole_dataset_drops_its_navigation(self):
        self.publish("landfire", "landfire")
        self.publish("nri", "counties")

        result = self.unpublish("landfire", "landfire", CLIMATE_VERSION)

        self.assertTrue(result["removed"]["dataset"])
        hrefs = self.child_hrefs(self.release_root() / COLLECTION / "catalog.json")
        self.assertEqual([href.rsplit(f"{COLLECTION}/", 1)[1] for href in hrefs], ["nri/catalog.json"])
        self.assertEqual(self.sqlite_rows("SELECT dataset_path FROM datasets"), [(f"{COLLECTION}/nri",)])

    def test_without_release_pointer_only_parent_catalogs_and_sqlite_change(self):
        self.publish("landfire", "landfire", use_release_pointer=False)
        self.publish("landfire", "fbfm40", use_release_pointer=False)
        root = self.tmp / "published"
        version_document = root / COLLECTION / "landfire/landfire" / CLIMATE_VERSION / "collection.json"
        version_bytes = version_document.read_bytes()

        self.unpublish("landfire", "landfire", CLIMATE_VERSION, use_release_pointer=False)

        self.assertEqual(version_document.read_bytes(), version_bytes)
        hrefs = self.child_hrefs(root / COLLECTION / "landfire/catalog.json")
        self.assertEqual(hrefs, [f"{self.PUBLIC_ROOT}/{COLLECTION}/landfire/fbfm40/catalog.json"])
        import sqlite3

        with sqlite3.connect(root / "_catalog/catalog.sqlite") as connection:
            files = connection.execute("SELECT file_path FROM files").fetchall()
        self.assertEqual(files, [(f"{COLLECTION}/landfire/fbfm40",)])
        self.assertFalse((root / "_catalog/current.json").exists())

    def test_unpublish_asset_requires_confirmation_and_is_partition_scoped(self):
        self.publish("landfire", "landfire")
        partition = f"{COLLECTION}/landfire/landfire/{CLIMATE_VERSION}"
        context = SimpleNamespace(partition_key=partition)
        compute = unpublish_portolan_catalog.node_def.compute_fn.decorated_fn
        self.assertIs(unpublish_portolan_catalog.partitions_def, PUBLISH_PARTITIONS)
        with patch.dict(os.environ, {"HIFLD_PORTOLAN_ENABLED": "0"}), self.assertRaisesRegex(RuntimeError, "disabled"):
            compute(context, PortolanUnpublishConfig(confirm_partition=partition), self.published)
        with patch.dict(os.environ, {"HIFLD_PORTOLAN_ENABLED": "1"}), self.assertRaisesRegex(ValueError, "refusing"):
            compute(context, PortolanUnpublishConfig(confirm_partition=f"{COLLECTION}/landfire/fbfm40/{CLIMATE_VERSION}"), self.published)
        generation = self.pointer()["generation"]
        with patch.dict(
            os.environ,
            {"HIFLD_PORTOLAN_ENABLED": "1", "HIFLD_PORTOLAN_PUBLIC_ROOT": self.PUBLIC_ROOT},
        ):
            output = compute(context, PortolanUnpublishConfig(confirm_partition=partition), self.published)
        self.assertNotEqual(self.pointer()["generation"], generation)
        self.assertEqual(output.value["version_path"], partition)
        self.assertTrue(output.metadata["removed_collection"].value)

    def test_cli_unpublish_uses_the_partition_key(self):
        from dagster_hifld.portolan import cli

        with patch.object(cli, "unpublish_portolan_partition", return_value={
            "catalog_generation": "g2", "removed": {"version": True, "file": True, "dataset": False, "collection": False},
        }) as unpublish, patch("sys.argv", ["cli", "unpublish", "--partition", "climate-risk-index/loca2/loca2/v1"]), \
                patch("builtins.print") as printed:
            cli.main()
        unpublish.assert_called_once_with("climate-risk-index/loca2/loca2/v1")
        printed.assert_called_once_with("generation=g2 unpublished=version,file")
        with patch("sys.argv", ["cli", "unpublish"]), patch("sys.stderr"), self.assertRaises(SystemExit):
            cli.main()


if __name__ == "__main__":
    unittest.main()
