The `hifld-next-datasets` package wraps the HIFLD inventory CSV and an Agno-powered agent that looks up source download URLs for each row. It also ships a **Dagster** library (`dagster_hifld`) for downloading datasets to staging, generating **quality manifests** and **data dictionaries**, and optionally publishing derived formats.

## Dagster pipeline (`dagster_hifld`)

High-level flow:

1. **Ingest** — One asset per dataset file (e.g. `amtrak-stations/amtrak-stations`); downloads from source URLs and stages raw geodata under the versioned path below.
2. **Catalog** — Partitioned by **version**; reads staged data, writes `metadata/quality_manifest.json` and `metadata/data_dictionary.json`.
3. **Publish** — Partitioned by the same version; converts and copies to the published bucket, promotes metadata, and publishes Portolan/STAC discovery metadata and the SQLite catalog.

The historical Dataset API integration and export-seeding CLI are retired.
See [the retirement note](docs/legacy-retirement.md) for the removed interfaces,
verification, and compatibility retained for existing source data.

**Staging path shape** (no agency prefix, no `source/` wrapper):

`{dataset_slug}/{file_slug}/{version}/{format}/...`

Example: `gs://<staging-bucket>/amtrak-stations/amtrak-stations/v20260407T204046Z/shapefile/...`

**Version IDs** are time-based UTC slugs derived from the Dagster run’s create timestamp: `vYYYYMMDDTHHMMSSZ` (see `download.build_version_id`).

**Partitions** — The shared publish partition registry uses `dataset_slug/file_slug/version` keys for the configured default collection. Other collections use `collection_slug/dataset_slug/file_slug/version`, so identical dataset and file slugs cannot collide. Existing unqualified keys retain their configured storage prefixes.

Set `HIFLD_STAGING_COLLECTIONS=hifld,openfema` to opt into discovery across those collection prefixes. Without it, discovery continues to use `HIFLD_STAGING_PREFIX` as before. Discovery registers eligible staged partitions; catalog generation, conversion and publication remain separate steps. Qualified partitions scope catalog, format, quality-check and publication operations to their own collection. The HIFLD archive license flag does not apply to another collection.

**Climate Risk Index collection** — `climate-risk-index` mirrors the Future Risk Index (FRI) rebuild maintained by Fulton Ring and Public Environmental Data Partners. Each ingest asset (`ingest/climate-risk-index/<dataset>/<file>`, defined in `assets/climate_risk_index.py`) mirrors exactly one FRI version to `climate-risk-index/<dataset>/<file>/<FRI version>/`, keeping FRI's paths and version ID. Without a `version` it follows the pair's FRI `latest-version` link; it never copies history. Storage is hybrid and recorded per version as `storage_mode` in `metadata/mirror_manifest.json`:

- `copied` — risk outputs (`fri/counties`, `fri/tracts`), model inputs (`fri/model-inputs`: county and tract weights, fuel shares and area IDs under `counties/` and `tracts/`), baselines (`nri/*`), boundaries (`census-boundaries/*`), FRI's prepared Zarr stores (`loca2/prepared-histograms`, `nex-gddp-cmip6/prepared-monthly-means`, `nex-gddp-fwi/prepared-annual`, about 55 MB per store) and the LANDFIRE tiles (`landfire/fbfm40`, about 38 MB). Every object is copied with GCS server-side rewrites. Identical objects are skipped; a differing staged object fails the run rather than being overwritten.
- `referenced` — raw climate NetCDF (`loca2/raw-daily`, `nex-gddp-cmip6/raw-daily`, `nex-gddp-fwi/raw-annual`), about 196 GB. Only FRI's version-root documents and `metadata/` files are copied. Data objects stay in `gs://future-risk-index-results`; the manifest records each one's URI, generation, md5, crc32c, size and, when FRI's release manifest lists it, SHA-256.

Raw file slugs name each source's native time resolution and live in one constant, `FRI_RAW_FILE_SLUGS`: LOCA2 and NEX-GDDP-CMIP6 files have daily time axes, and NEX-GDDP-FWI files hold one year each (`frequency: year`). FRI's earlier combined pairs (`loca2/loca2`, `nex-gddp-cmip6/nex-gddp-cmip6`, `nex-gddp-fwi/nex-gddp-fwi`, `landfire/landfire`, listed in `RETIRED_FRI_DATASET_FILES`) have no ingest asset. Their bytes stay in both buckets; only their catalog entries are unpublished (see the cutover below).

The manifest is written last and marks a complete mirrored version. `metadata/upstream_status.json` records FRI's release decision. The ingest also registers the partition `climate-risk-index/<dataset>/<file>/<version>`.

- Environment: `FRI_RESULTS_BUCKET` (default `future-risk-index-results`), `FRI_RESULTS_PREFIX` (default `future-risk-index`), `FRI_RESULTS_ANONYMOUS` (default `1`: read the public bucket without credentials; `0` uses ADC), `FRI_RESULTS_STORAGE_SLUG` (default `gcp-future-risk-index-results`) and `FRI_COPY_WORKERS` (default `16`).
- Catalog reads a mirrored version's Parquet table (`geoparquet/`, or a single Parquet file at the version root). Otherwise it inventories the version as a file archive and reads Zarr consolidated metadata, GeoTIFF headers and NetCDF signatures; referenced objects are read from FRI with range requests. Publish reuses mirrored GeoParquet, derives GeoPackage, PMTiles and shapefile output from it, skips conversions for archives (`archive_only_version`) and never deletes mirrored files. Promotion copies only what is staged, so referenced data never enters the datasets bucket. FRI's own `LICENSE.md` is published unchanged; the HIFLD public-domain mark does not apply.
- Every mirrored version gets a Portolan record: GeoParquet versions as spatial records, and tabular and archive versions from their quality manifests. Referenced objects are cataloged with FRI as their canonical location: storage slug `gcp-future-risk-index-results`, absolute `https://storage.googleapis.com/future-risk-index-results/...` hrefs and the FRI generation as storage revision. Each Zarr store, copied or referenced, is one asset rooted at its `*.zarr/` directory, and each directory below `preview/` (FRI's `preview/profiles/` and `preview/fields/` for tracts) is one asset, so a version does not list thousands of preview files. Grouped assets record their total size but no per-object SHA-256. **The webapp serves these assets only when `gcp-future-risk-index-results` is in its `CATALOG_STORAGE_LOCATIONS_JSON` (`{"type":"gcs","base_url":"https://storage.googleapis.com","bucket":"future-risk-index-results"}`); production sets it in hifld-next-iac `charts/webapp-gcp/values.yaml` and `scripts/portolan-permanent-containers.yaml`.**
- Promotion refuses a version unless FRI's release manifest lists its files and marks it publishable. The ingest reads `_releases/<version>.json` and then `_releases/<version>-split-layout.json`, the supplementary manifest FRI writes for files it added under an already released version ID, and uses the first one that lists the version. FRI marks the v1.20 release (`v20261111T211638Z`, used by `fri/*`, `nri/*` and `census-boundaries/*`) `publishable: false` while it is under review. Re-run the ingest after FRI review to refresh the status, or set `HIFLD_PUBLISH_UNPUBLISHABLE_MIRRORS=1` to override deliberately.
- Add `climate-risk-index` to `HIFLD_STAGING_COLLECTIONS` for sensor discovery. To ingest one explicit version and then publish it:

```bash
uv run dagster asset materialize -m dagster_hifld.definitions \
  --select 'ingest/climate-risk-index/fri/counties' \
  --config-json '{"ops": {"ingest__climate_risk_index__fri__counties": {"config": {"version": "v20261111T211638Z"}}}}'
uv run dagster asset materialize -m dagster_hifld.definitions \
  --select 'publish/catalog,publish/formats/geopackage,publish/formats/geoparquet,publish/formats/pmtiles,publish/formats/shapefile_zip,publish/promote' \
  --partition 'climate-risk-index/fri/counties/v20261111T211638Z'
```

- **Unpublishing a version.** `publish/portolan_unpublish` (group `portolan_maintenance`) removes one partition's version from the catalog SQLite and STAC navigation, and its file and dataset when nothing is left in them. It never deletes data, never rewrites earlier releases, and with the release pointer writes a new bundle and swaps `_catalog/current.json` conditionally, so `rollback` restores the previous state. Run one partition at a time; `confirm_partition` must repeat the partition key, so backfills cannot run it. The same operation is `uv run python -m dagster_hifld.portolan.cli unpublish --partition <key>`.

```bash
uv run dagster asset materialize -m dagster_hifld.definitions \
  --select 'publish/portolan_unpublish' \
  --partition 'climate-risk-index/landfire/landfire/v20261109T201655Z' \
  --config-json '{"ops": {"publish__portolan_unpublish": {"config": {"confirm_partition": "climate-risk-index/landfire/landfire/v20261109T201655Z"}}}}'
```

- **Split layout cutover.** After FRI writes the split paths and their release manifest: (1) materialize the eight new ingest assets with their versions (`v20261109T201655Z` for the climate and LANDFIRE pairs, `v20261111T211638Z` for `fri/model-inputs`); (2) for each new partition run `publish/catalog`, the four format assets, `publish/promote` and `publish/portolan_catalog`; (3) check the new files in the catalog; (4) unpublish `climate-risk-index/{loca2/loca2,nex-gddp-cmip6/nex-gddp-cmip6,nex-gddp-fwi/nex-gddp-fwi,landfire/landfire}/v20261109T201655Z` one at a time. Publishing first keeps each dataset in navigation throughout. Re-publishing `fri/tracts` is needed only to regroup its preview assets.

**Published file inventory** — Publication indexes version-level raw files and supporting metadata as well as geospatial outputs. STAC assets and SQLite `asset_objects` retain full version-relative paths, media types, sizes, checksums and storage generations. The webapp can list and download these indexed objects without enumerating the bucket. Internal, hidden, temporary and approval files are excluded. Generic files do not become map or query sources merely by being indexed.

Collection- and dataset-level metadata inventory, and mapping a shared multi-layer source into independently cataloged logical files, remain separate preparation work. This does not create a recurring OpenFEMA ingestion asset or automatically publish the preserved NFIP archive.

**Configuration** — `StagingStorageResource` / `PublishedStorageResource` read:

- `HIFLD_STAGING_BUCKET` — use GCS when set; otherwise local `HIFLD_STAGING_DIR` (default `data/staging`).
- `HIFLD_DATASETS_BUCKET` — published bucket (or `HIFLD_DATASETS_DIR` locally).

**Run Dagster** (from this repo):

```bash
uv run dagster dev -m dagster_hifld.definitions
# or
uv run dagster-webserver -m dagster_hifld.definitions
```

Use a persistent `DAGSTER_HOME` if you want runs and partitions to survive restarts.

**Tests** — `uv run python -m unittest discover tests`

**Agent-oriented detail** — Design choices, multi-file datasets (e.g. 2020 census blocks), sensor behavior, and pitfalls live in [AGENTS.md](AGENTS.md) under the Dagster subsection.

### GeoParquet Hive partitions

Partitioned GeoParquet uses normal semantic Hive paths such as
`state_fips=06/part-000.parquet`. Source columns are retained in the Parquet
files; partition keys are not replaced by synthetic names. Hive keys and values
are percent-escaped (`a/b` becomes `a%2Fb`). Null values use Hive's standard
`__HIVE_DEFAULT_PARTITION__` sentinel, and a literal value equal to that
sentinel is rejected because it would be ambiguous.

Within each final Hive partition, features are globally ordered by the S2
Hilbert curve before Parquet row groups are formed. The publisher uses a
compressed, disk-backed SQLite spool so this ordering stays bounded in memory;
Kubernetes steps request a 250 GiB scratch volume for the source, spool, and
output files. Row groups target 128 MiB uncompressed and may grow only to the
160 MiB validation ceiling before being split.

Readers should provide partition types when numeric-looking values represent
strings. For DuckDB, use for example:

```sql
SELECT * FROM read_parquet(
  '.../geoparquet/**/*.parquet',
  hive_partitioning = true,
  hive_types = {'state_fips': 'VARCHAR'}
);
```

For PyArrow, use an explicit Hive partition schema:

```python
partitioning = ds.partitioning(
    pa.schema([("state_fips", pa.string())]), flavor="hive"
)
dataset = ds.dataset(path, format="parquet", partitioning=partitioning)
```

`pyarrow.parquet.ParquetFile` reads one file's physical columns only; it does
not parse partition values from the parent directory. Use a dataset reader when
you need path-derived Hive fields.

### Deploying to GKE (manual)

#### Publisher storage and public URLs

The destination bucket and the URL advertised in STAC serve different purposes:

```bash
HIFLD_PORTOLAN_ENABLED=1
HIFLD_STAGING_BUCKET=hifld-next-staging-prod
HIFLD_STAGING_PREFIX=hifld
HIFLD_DATASETS_BUCKET=hifld-next-datasets-prod
HIFLD_DATASETS_PREFIX=hifld
HIFLD_PORTOLAN_STORAGE_SLUG=gcs-hifld-next-datasets-prod
HIFLD_PORTOLAN_PUBLIC_ROOT=https://storage.googleapis.com/hifld-next-datasets-prod
```

`HIFLD_PORTOLAN_PUBLIC_ROOT` is the public **bucket root**, without the `hifld`
object prefix. A custom domain may use
`https://hifld.publicenvirodata.org/storage` instead. The publisher appends each
URL-encoded object key to this root; it does not append the bucket name again.
The underlying bucket, prefix, object keys and bytes remain storage settings.
Roots must be absolute HTTP(S) URLs without credentials, whitespace, a query or a
fragment. A trailing slash is normalized.

The terminal Dagster asset reads this environment variable. If omitted for GCS,
it derives `https://storage.googleapis.com/<published bucket>`; local publication
uses the existing local default. Manifest-based requests may explicitly override
the root using `public_root`, which takes precedence over the environment.

Deploy the setting through the `dagster-env` ConfigMap and restart its consumers
through the supported deployment workflow. Existing immutable catalog releases
are not rewritten: publish a new metadata release to advertise different URLs.
Coordinate a host change with reader configuration first. The webapp's catalog
pointer/STAC trust boundary and MCP/feature-server storage registries must accept
the new URLs. Changing the webapp registry alone does not change published hrefs.

Collection slug/title, release-pointer mode and archive-rights handling are
additional publisher controls. Dataset metadata and release inputs supply the
per-dataset attribution, source dates, schema and version; they are not separate
deployment URL settings. This publisher uses Python directly, not the Portolan CLI.

The cluster, namespace `hifld-next-datasets`, the `dagster` ServiceAccount, the `dagster-db` Secret, and the `dagster-env` ConfigMap are all provisioned by Terraform in [`hifld-next-iac/environments/prod/dagster.tf`](../hifld-next-iac/environments/prod/dagster.tf). Make sure that's applied first.

[`helm/values.yaml`](helm/values.yaml) is intentionally cluster-agnostic — it pins the chart's structural choices (image, daemon, run launcher, queued coordinator) but does not assume a cloud. Cloud-specific concerns (e.g. GCS compute log persistence, Workload Identity bindings) live in `hifld-next-iac` and are layered on at install time.

The standard path is the deploy script in iac:

```bash
../hifld-next-iac/scripts/deploy-dagster.sh
```

It builds and pushes the user-code image, fetches Terraform outputs, and runs `helm upgrade --install` with both the chart values from this repo and the GCP overlay [`hifld-next-iac/scripts/dagster-gcp-values.yaml`](../hifld-next-iac/scripts/dagster-gcp-values.yaml).

GitHub Actions publishes the user-code image as `ghcr.io/<owner>/<repository>/dagster-user:<git-sha>` and tags successful public main builds as `latest`. The owner/repository path is lowercased and derived from the workflow's repository, not hardcoded. The workflow supplies the source-repository image label so the package links to its current repository. Pull requests only build; only the publishing job gets `packages: write`.

### Finding the image and coordinating a PEDP transfer

Open **Actions → Publish datasets image → a publish run → Summary** for the image reference and direct **Open container package** link. Images are GitHub **Packages**, not release attachments or workflow artifacts. The current package is [fulton-ring's datasets Dagster image](https://github.com/fulton-ring/hifld-next-datasets/pkgs/container/hifld-next-datasets%2Fdagster-user).

Before using a PEDP-owned image, coordinate with a PEDP organization/package admin:

1. Allow creation of public container packages and publishing by the transferred repository using its `GITHUB_TOKEN` with `packages: write`. No personal access token or GCP credential is needed for this publishing workflow.
2. After the first push creates the package, open **Package settings → Change visibility → Public**. New GHCR packages default to private even when the source repository is public; the workflow deliberately does not change visibility. If the package already exists, ensure it is connected to this repository and the repository has Actions write access to it.
3. Rerun the workflow. It verifies the SHA-tagged manifest using an empty Docker credential configuration before promoting `latest`. If anonymous access fails, the run fails with instructions in its summary; the pushed SHA image may already exist privately.
4. After transferring to `Public-Environmental-Data-Partners`, the new image target will be `ghcr.io/public-environmental-data-partners/hifld-next-datasets/dagster-user:<git-sha>`. Only after the public-pull check passes should `hifld-next-iac/.github/workflows/deploy-dagster.yml` change its `DAGSTER_IMAGE` and `DATASETS_REPOSITORY` references. Keep the existing fulton-ring image available for rollback; GHCR packages stay with their owner rather than moving with the repository.

Repository and package visibility are separate, and Workload Identity does not authenticate Kubernetes image pulls to GHCR. See GitHub's [container-registry documentation](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry) and [package access settings](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility). Only the reduced inventory columns used by the publisher are copied into the runtime image; review the inventory descriptions before publication because they remain public data in that image.

The archived HIFLD Open inventory records the operator-confirmed public-domain status as `CC-PDM-1.0` and writes a collection-level `LICENSE.md` notice. Ordinary HIFLD Dagster publication applies this status by default; set `HIFLD_PORTOLAN_ARCHIVE_PUBLIC_DOMAIN=0` to opt out. It applies only to the archived `hifld` collection. Future uploads remain `license: "other"` unless rights are supplied; an explicit `license_href` takes precedence over the archive notice.

If you need to run the steps by hand:

```bash
SHA=$(git rev-parse --short HEAD)
gcloud auth configure-docker --quiet
docker build --platform linux/amd64 -t gcr.io/hifld-next/dagster-user:$SHA .
docker push gcr.io/hifld-next/dagster-user:$SHA

gcloud container clusters get-credentials hifld-prod \
  --region us-central1 --project hifld-next

TFDIR=../hifld-next-iac/environments/prod
PG_HOST=$(terraform -chdir=$TFDIR output -raw dagster_postgres_host)
PG_USER=$(terraform -chdir=$TFDIR output -raw dagster_postgres_user)
PG_DB=$(terraform -chdir=$TFDIR output -raw dagster_postgres_database)
LOGS_BUCKET=$(terraform -chdir=$TFDIR output -raw dagster_logs_bucket_name)

helm repo add dagster-io https://dagster-io.github.io/helm
helm repo update
helm upgrade --install dagster dagster-io/dagster \
  --namespace hifld-next-datasets \
  -f helm/values.yaml \
  -f ../hifld-next-iac/scripts/dagster-gcp-values.yaml \
  --set "postgresql.postgresqlHost=$PG_HOST" \
  --set "postgresql.postgresqlUsername=$PG_USER" \
  --set "postgresql.postgresqlDatabase=$PG_DB" \
  --set "computeLogManager.config.gcsComputeLogManager.bucket=$LOGS_BUCKET" \
  --set "dagsterWebserver.image.tag=$SHA" \
  --set "dagsterDaemon.image.tag=$SHA" \
  --set "dagster-user-deployments.deployments[0].image.tag=$SHA" \
  --set "runLauncher.config.k8sRunLauncher.image.tag=$SHA"

kubectl port-forward -n hifld-next-datasets svc/dagster-dagster-webserver 3000:80
# open http://localhost:3000
```

Pin `--version <X>` on the `helm upgrade` command once you've verified a chart release that matches the pinned `dagster` package in [`pyproject.toml`](pyproject.toml).

## Environment

1. `uv` created this project layout and installed the pinned dependencies (see `pyproject.toml`; includes `agno`, `polars`, `dagster`, geospatial stack, etc.).
2. A persistent `.venv` lives at the project root; always run commands through `uv run` so they execute inside the managed environment.
3. If you adjust `pyproject.toml`, run `uv sync` to re-sync the lockfile and reinstall.

## Running the agent

Use the exported script that drives the search workflow:

```bash
uv run find-dataset-sources --inventory HIFLD_Open_Inventory_12112025.csv --limit 12
```

- `--inventory` defaults to the CSV already checked in.
- `--limit` can be `0` to process the entire file; pair it with `--offset` to resume from a specific row.
- Results stream to `dataset-source-hints.jsonl` (one JSON object per dataset) and include the search query plus a short list of candidate URLs.

## Configuration

- Set `HIFLD_AGNO_MODEL` to lock the agent to a specific model ID (e.g., `gpt-5.1-codex-mini`).
- Provide whatever credentials the selected Agno provider requires (e.g., `AGNO_OPENAI_API_KEY`, `AGNO_OPENAI_ORG`), ensure DuckDuckGo access is allowed from the host, and optionally set `JINA_API_KEY` if you want the reader tools to authenticate.

## Output schema

Each line produced by the script conforms to `src/hifld_next_datasets/core.py::DatasetSources`:

- `dataset`: friendly dataset name derived from title/filename/path.
- `publisher`: optional agency/publisher metadata from the inventory.
- `query`: the DuckDuckGo search phrase the agent used.
- `summary`: optional reasoning about the matched source.
- `files`: list of `{name, format, urls}` records describing every geospatial file in the dataset; each `urls` entry mirrors a `SourceCandidate` with `label`, `url`, `confidence`, and `notes`.
- `candidates`: optional fallback list of strong download URLs if you want to mirror the files at a higher level.

Re-run the script whenever the inventory changes to refresh the source URLs or to re-target a new subset of rows.

## Workflow dispatch

- The workflow (`src/hifld_next_datasets/workflow.py`) constructs one `Parallel` step that spins up an agent per selected dataset row, so every agent executes concurrently instead of sequential iterations. That lets the pipeline surface file-specific URLs for multiple datasets quickly while keeping the CLI glue minimal.
- Each agent run gets access to DuckDuckGo and the Jina Reader toolkit (search/query + read URL), so you can gather search snippets and page excerpts before choosing the highest-confidence candidates.

## Prompt management

- Instructions and prompt scaffolding live in Markdown under `prompts/`; `agent-instructions.md` holds the guidance, and `query-template.md` contains the metadata+query template. The workflow loader reads those files at runtime, meaning you can tune the agent behaviour without touching Python.
