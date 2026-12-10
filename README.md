# MCO CONUS Drought Pipeline

A gridded drought monitoring pipeline for the contiguous United States (CONUS) built on
[GridMET](https://www.climatologylab.org/gridmet.html) climate data. Produces Cloud-Optimized
GeoTIFF (COG) rasters for multiple drought and climate stress indicators across a range of
timescales, updated operationally via Docker.

---

## Metrics Produced

| Indicator | Description |
|-----------|-------------|
| **SPI** | Standardized Precipitation Index |
| **% of Normal** | Precipitation as percent of climatological normal |
| **Deviation** | Precipitation departure from normal (mm) |
| **Percentile** | Precipitation percentile rank |
| **Accumulation** | Raw accumulated precipitation (mm) |
| **SPEI** | Standardized Precipitation-Evapotranspiration Index |
| **EDDI** | Evaporative Demand Drought Index |
| **SVPDI** | Standardized VPD Index (vapor pressure deficit) |
| **VPD % of Normal** | VPD as percent of climatological normal |
| **VPD Deviation** | VPD departure from normal (hPa) |
| **VPD Percentile** | VPD percentile rank |
| **Tmax Percentile** | Maximum temperature percentile rank |
| **Tmax Deviation** | Maximum temperature departure from normal (°C) |

**Timescales:** 15d, 30d, 45d, 60d, 90d, 120d, 180d, 365d, 730d, water year, year-to-date (YTD)

---

## Pipeline

Scripts run sequentially inside the container via `run_once.sh`:

```
1_gridmet-cache.R          Download / refresh raw GridMET NetCDF files
        |
        v
2_metrics-precip.R         SPI, % of normal, deviation, percentile
        |
        v
3_metrics-spei.R           SPEI
        |
        v
4_metrics-eddi.R           EDDI
        |
        v
5_metrics-vpd.R            SVPDI, % of normal, deviation, percentile
        |
        v
6_metrics-tmax.R           Tmax percentile, deviation from normal
```

All outputs land in `$DATA_DIR/derived/conus_drought/` as COG GeoTIFFs.

---

## Repository Structure

```
mco-drought-conus/
├── Dockerfile
├── docker-compose.yml
├── R/
│   ├── 1_gridmet-cache.R
│   ├── 2_metrics-precip.R
│   ├── 3_metrics-spei.R
│   ├── 4_metrics-eddi.R
│   ├── 5_metrics-vpd.R
│   ├── 6_metrics-tmax.R
│   ├── certs/                     # Pinned InCommon intermediate CA (GridMET TLS workaround)
│   ├── drought-functions.R
│   └── pipeline-common.R
├── pipeline/
│   ├── run_once.sh        # Container entry point — orchestrates the full pipeline
│   ├── make_web_cogs.sh   # Converts COGs to web-optimized COGs (called by run_once.sh)
│   └── run_test.sh        # Lightweight test harness for development
├── scripts/
│   ├── ecr-push.sh                  # Build and push Docker image to ECR
│   ├── deploy-storage-browser.sh    # Build and deploy the storage browser web app
│   └── backfill-cache-control.sh    # One-time: stamp Cache-Control on existing latest/ objects
├── storage-browser/       # React web app for browsing S3 outputs
├── terraform/             # AWS infrastructure (see Cloud Architecture below)
│   ├── main.tf
│   ├── variables.tf
│   ├── locals.tf
│   ├── outputs.tf
│   ├── s3.tf
│   ├── ecr.tf
│   ├── iam.tf
│   ├── vpc.tf
│   ├── ecs.tf
│   ├── scheduler.tf
│   ├── cloudwatch.tf
│   ├── efs.tf                  # Tombstone: EFS unused (S3 caching instead); kept so TF destroys it
│   ├── storage-browser.tf      # Cognito guest creds + app bucket + CloudFront for storage browser
│   └── terraform.tfvars.example
├── .github/
│   └── workflows/
│       └── docker-publish.yml  # CI/CD: build and push Docker image to ECR on push to main
├── docs/
│   └── methods.html
├── .gitignore
└── README.md
```

Expected data layout (outside the repo, mounted at runtime):

```
$DATA_DIR/                              # e.g. ~/mco-drought-conus-data
├── raw/                                # GridMET .nc files (pr, pet, vpd, tmmx)
├── interim/                            # (unused)
├── derived/
│   ├── conus_drought/                  # final COG GeoTIFFs (date-stamped filenames)
│   ├── conus_drought_latest/           # same files, dates stripped from filenames
│   ├── conus_drought_web/              # web-optimized COGs (date-stamped)
│   └── conus_drought_web_latest/       # web-optimized COGs, dates stripped
└── tmp/                                # scratch space for terra / R
```

Each `conus_drought*/` directory contains a `manifest.csv` recording the data date
for each dataset, and a `latest-date.txt` with the most recent date across all datasets.

---

## Quick Start (Local Docker)

**Prerequisites:** Docker Desktop (or Docker Engine + Compose plugin).

```bash
# 1. Clone the repo
git clone https://github.com/mt-climate-office/mco-drought-conus.git
cd mco-drought-conus

# 2. Build the image (only needed once, or after Dockerfile/R script changes)
docker compose build

# 3. Run — same command every time, including first run
docker compose up
```

All processed data is written to `~/mco-drought-conus-data` on your host (outside the repo,
never tracked by git). Override the data directory with the `DATA_DIR` environment variable:

```bash
DATA_DIR=/Volumes/my-drive/drought-data docker compose up
```

S3 sync is **automatically skipped** in local runs — `AWS_BUCKET` is not set by
docker-compose, so no credentials or AWS access are required.

The container mounts two host directories:

| Host path | Container path |
|-----------|----------------|
| `~/mco-drought-conus` | `/home/mco-drought/mco-drought-conus` |
| `~/mco-drought-conus-data` | `/home/mco-drought/mco-drought-conus-data` |

Adjust the `volumes` block in `docker-compose.yml` if your data directory lives elsewhere.

### Cold-Start / First-Run Notes

**The data directory is created automatically** — if `~/mco-drought-conus-data` does not exist,
`run_once.sh` creates it (and all subdirectories) before downloading anything.

**`docker compose up` is the same command every time**, including the very first run. The
GridMET sync step loops over every year from `START_YEAR` (default 1979) to the current year
for all four variables, using `curl -R -z` to perform conditional downloads:

- If a file does not exist locally it is downloaded and its mtime is set to the server's
  `Last-Modified` timestamp.
- If a file already exists, curl sends `If-Modified-Since` and skips the download if the
  server copy has not changed — so subsequent runs complete almost instantly for unchanged
  years.
- If the server has updated a file (e.g. preliminary data replaced by final data), curl
  re-downloads it and updates the local mtime accordingly, which automatically triggers
  re-computation of any downstream metrics that depend on it.

---

## Environment Variables

Override any of these in `docker-compose.yml` under `environment:`, or pass them with
`docker compose run -e VAR=value`.

| Variable | Default | Description |
|----------|---------|-------------|
| `CORES` | `12` | Parallel workers for tile processing (`docker-compose.yml` sets `8` for local runs) |
| `KEEP_TILES` | `0` | Set to `1` to retain intermediate tile folders after the run |
| `CONUS_MASK` | `1` | Apply CONUS land mask to outputs (`0` = no mask) |
| `TILE_DX` | `1` | Tile width in degrees |
| `TILE_DY` | `1` | Tile height in degrees |
| `START_YEAR` | `1979` | Earliest year to include in the GridMET sync |
| `DATA_DIR` | `~/mco-drought-conus-data` | Root directory for raw, interim, and derived data |
| `CLIM_PERIODS` | `rolling:30` | Comma-separated climatological reference period specs (see below) |
| `TIMESCALES` | `15,30,45,60,90,120,180,365,730,wy,ytd` | Comma-separated list of aggregation timescales to compute |
| `TILE_IDS` | (all) | Comma-separated tile IDs to process (subset for testing) |
| `CLOUDFRONT_DISTRIBUTION_ID` | (unset) | If set, invalidate CloudFront `latest/` paths after the final S3 publish |

### `CLIM_PERIODS` syntax

Each spec produces a slug appended to all output filenames:

| Spec | Description | Output slug |
|------|-------------|-------------|
| `rolling:N` | The N complete years before the current year (in 2026: 1996–2025; in 2027: 1997–2026) | `rolling-N` |
| `fixed:YYYY:YYYY` | Fixed year range (inclusive) | `fixed-YYYY-YYYY` |
| `full` | All years from `START_YEAR` through the year before the current year | `full` |

The current year is never part of its own reference period: each period is
compared against a distribution built only from earlier years.

Multiple specs are comma-separated. Each produces its own set of output files:

The operational configuration (`docker-compose.yml`) runs three periods per pipeline run:
`rolling:30,full,fixed:1991:2020`. The R-script fallback when the variable is unset is
`rolling:30`.

```yaml
# Single period (R-script fallback default)
CLIM_PERIODS: "rolling:30"

# Two periods in one run
CLIM_PERIODS: "rolling:30,fixed:1991:2020"

# Fixed baseline only
CLIM_PERIODS: "fixed:1991:2020"

# Full record
CLIM_PERIODS: "full"
```

Output files in `$DATA_DIR/derived/conus_drought/` are slug-tagged, e.g.:
```
spi_30d_rolling-30_2026-03-10.tif
spi_30d_fixed-1991-2020_2026-03-10.tif
spei_15d_rolling-30_2026-03-10.tif
```

---

## Quick Test

A lightweight test script (`pipeline/run_test.sh`) runs a minimal subset of the pipeline for
fast validation — useful for development, CI, or verifying a new Docker build.

```bash
# Local (outside Docker):
bash pipeline/run_test.sh

# Inside Docker:
docker compose run --rm mco-drought bash pipeline/run_test.sh

# Test SPEI with specific timescales:
METRIC=spei TIMESCALES=30,60,90 bash pipeline/run_test.sh

# Test all metrics on a few tiles:
METRIC=all TILE_IDS=30,31,32 bash pipeline/run_test.sh
```

Configurable via environment variables: `METRIC` (default: `precip`), `TIMESCALES` (default: `30`),
`TILE_IDS` (default: `30,31,32`), `CORES` (default: `2`), `CLIM_PERIODS` (default: `rolling:30`).
Set `SKIP_CACHE=1` to skip the GridMET download step if data already exists.

---

## Cloud Architecture (AWS)

The pipeline runs nightly on AWS Fargate, triggered by an EventBridge Scheduler rule at
**10:00 PM Mountain Time** (DST-aware). Outputs are written to a public S3 bucket.
All infrastructure is managed with Terraform in the `terraform/` directory.

### Architecture Overview

```
EventBridge Scheduler (10 PM Mountain)
        │
        ▼
  ECS Fargate Task  ──────────────────────────────────────────┐
  (8 vCPU / 32 GB / 200 GiB ephemeral)                       │
        │                                                      │
        ▼                                                      ▼
  S3: mco-gridmet/raw/            (restore at start / save at end)
  S3: mco-gridmet/derived/        (final COG GeoTIFF outputs, public)
        │
  ECR: mco-drought-conus          (Docker image)
  CloudWatch: /ecs/mco-drought-conus  (logs, 90-day retention)
```

### AWS Resources

| Resource | Name / ID | Purpose |
|----------|-----------|---------|
| S3 bucket | `mco-gridmet` | Public outputs + GridMET cache |
| ECR repository | `mco-drought-conus` | Docker image registry |
| ECS cluster | `mco-drought-conus` | Fargate compute |
| ECS task definition | `mco-drought-conus` | 8 vCPU, 32 GB RAM, 200 GiB ephemeral |
| EventBridge Scheduler | `mco-drought-conus-nightly` | `cron(0 22 * * ? *)` / `America/Denver` |
| CloudWatch log group | `/ecs/mco-drought-conus` | Pipeline logs (90-day retention) |
| IAM roles | `mco-drought-conus-task`, `-task-execution`, `-scheduler` | Least-privilege permissions |

### S3 Bucket Layout

```
s3://mco-gridmet/
├── raw/                               # GridMET annual NetCDF files (pr, pet, vpd, tmmx)
└── derived/
    ├── conus_drought/
    │   ├── {YYYY-MM-DD}/              # dated archive — one per pipeline run
    │   │   ├── spi_30d_rolling-30_{YYYY-MM-DD}.tif
    │   │   ├── manifest.csv           # per-dataset data dates for this archive
    │   │   └── ...
    │   └── latest/                    # operational copy — dateless filenames, always current
    │       ├── spi_30d_rolling-30.tif
    │       ├── manifest.csv
    │       ├── latest-date.txt
    │       └── ...
    └── conus_drought_web/             # web-optimized COGs (mirrors layout above)
        ├── {YYYY-MM-DD}/
        └── latest/
```

### Caching Strategy

Because Fargate ephemeral storage is wiped when a task stops, GridMET data is cached in S3:

| Run | Behavior |
|-----|----------|
| Cold start (first ever) | Downloads ~15–20 GB from GridMET servers; saves to `s3://mco-gridmet/raw/` |
| Every subsequent run | Restores cache from S3 (~2–3 min); conditionally re-checks every year against GridMET (`If-Modified-Since` — in practice only the current year re-downloads); saves updates back |

The restore step also pulls `derived/conus_drought/latest/` back from S3 and re-applies S3
timestamps, so the make-style freshness checks can skip metrics whose raw inputs are
unchanged. Combined with the intermediate `latest/` sync after each metric script, this
lets a failed run resume without recomputing completed datasets.

### CDN / Browser Caching of `latest/`

The bucket is served publicly through CloudFront (`data2.climate.umt.edu`, managed
outside this repo). Because `latest/` objects are republished **in place** under
unchanging keys, the pipeline uploads them with explicit caching headers —
without them, browsers and CloudFront apply heuristic caching and serve stale
COGs for up to a day after a republish:

| Objects | Cache-Control | Rationale |
|---------|---------------|-----------|
| `latest/*.tif` | `public, max-age=300, stale-while-revalidate=3600, stale-if-error=86400` | Edge/browser caching keeps COG range reads fast; fresh within 5 min; after that, cached copies are served instantly while refreshing in the background; the post-publish invalidation keeps the edge fresh at publish time |
| `latest/` text files (`manifest.csv`, `latest-date.txt`) | `no-cache` | Tiny; always revalidated so freshness is detectable |
| `{YYYY-MM-DD}/` dated archives | `public, max-age=31536000, immutable` | Never rewritten; cache forever |

`.tif` objects also get an explicit `Content-Type: image/tiff`.

After the final publish, the pipeline issues a CloudFront invalidation for the
`latest/` paths (gated on `CLOUDFRONT_DISTRIBUTION_ID`; set via the
`cloudfront_distribution_id` Terraform variable). Note the distribution's
viewer-request function strips the `/gridmet` prefix **before** the cache lookup,
so invalidation paths use the stripped form (`/derived/.../latest/*`), not the
viewer-facing `/gridmet/...` form. For correct end-to-end behavior the cache
behavior's **Min TTL must be 0**, otherwise CloudFront enforces its own caching
floor regardless of origin headers.

Objects published before these headers existed can be stamped once with
`scripts/backfill-cache-control.sh`.

---

### Prerequisites

- [Terraform](https://developer.hashicorp.com/terraform/install) ≥ 1.5
- [AWS CLI v2](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- AWS SSO configured in `~/.aws/config` with a profile named `mco`

### First-Time Deployment

```bash
# 1. Authenticate
aws sso login --profile mco

# 2. Create your tfvars (copy the example and fill in your values)
cp terraform/terraform.tfvars.example terraform/terraform.tfvars
# Edit terraform/terraform.tfvars with your account ID, VPC ID, subnet IDs, etc.

# 3. Deploy infrastructure
cd terraform
terraform init
terraform apply

# 4. Build and push the Docker image
cd ..
./scripts/ecr-push.sh
```

After `terraform apply` completes, the outputs show all resource identifiers:

```
ecr_repository_url      = 123456789012.dkr.ecr.us-west-2.amazonaws.com/mco-drought-conus
ecs_cluster_name        = mco-drought-conus
ecs_task_definition_arn = arn:aws:ecs:us-west-2:...:task-definition/mco-drought-conus:1
s3_bucket_url           = https://mco-gridmet.s3.us-west-2.amazonaws.com
scheduler_arn           = arn:aws:scheduler:us-west-2:...:schedule/default/mco-drought-conus-nightly
cloudwatch_log_group    = /ecs/mco-drought-conus
```

### Triggering a Manual Run

```bash
aws ecs run-task \
  --cluster mco-drought-conus \
  --task-definition mco-drought-conus \
  --launch-type FARGATE \
  --network-configuration "awsvpcConfiguration={
    subnets=[subnet-xxxxxxxxxxxxxxxxx],
    securityGroups=[sg-xxxxxxxxxxxxxxxxx],
    assignPublicIp=ENABLED
  }" \
  --profile mco --region us-west-2
```

### Monitoring

```bash
# Watch logs from a running task
aws logs tail /ecs/mco-drought-conus --follow --profile mco --region us-west-2

# Check task status
aws ecs describe-tasks \
  --cluster mco-drought-conus \
  --tasks <task-id> \
  --profile mco --region us-west-2 \
  --query 'tasks[0].{status:lastStatus,stopReason:stoppedReason}'
```

### CI/CD (GitHub Actions)

Pushing to `main` automatically builds and pushes the Docker image to ECR when any of the
following paths change: `Dockerfile`, `R/**`, `pipeline/**`, `scripts/**`, or the workflow
file itself.

The workflow (`.github/workflows/docker-publish.yml`) authenticates via OIDC — no AWS keys
are stored in GitHub. Images are tagged both `:latest` and `:<git-sha>`. Because the ECS task
definition always pulls `:latest`, the next nightly run picks up the new image automatically.

You can also trigger a build manually from the
[Actions tab](https://github.com/mt-climate-office/mco-drought-conus/actions) without pushing
a commit.

### Redeploying After Code Changes (Manual)

If you need to push an image outside of CI (e.g. from a feature branch):

```bash
aws sso login --profile mco   # if SSO session has expired
./scripts/ecr-push.sh         # rebuilds image and pushes :latest to ECR
```

The scheduler always pulls `:latest`, so the next nightly run automatically uses the new image.
No Terraform changes are needed for code-only updates.

### `terraform.tfvars` Reference

`terraform/terraform.tfvars` is gitignored. Copy `terraform.tfvars.example` and populate:

| Variable | Description |
|----------|-------------|
| `aws_region` | AWS region (e.g. `us-west-2`) |
| `aws_profile` | SSO profile name in `~/.aws/config` |
| `aws_account_id` | 12-digit AWS account ID |
| `vpc_id` | Existing VPC ID |
| `subnet_ids` | List of subnet IDs for Fargate tasks (must have internet access) |
| `extra_security_group_ids` | Existing security group(s) to attach to Fargate tasks |
| `s3_bucket_name` | S3 bucket for outputs (default: `mco-gridmet`) |
| `cloudfront_distribution_id` | Distribution fronting the bucket (`data2.climate.umt.edu`); enables post-publish invalidation of `latest/` (optional) |

---

## Data Source

Raw climate data comes from **GridMET** (Northwest Knowledge Network, University of Idaho):

- Variables used: `pr` (precipitation), `pet` (reference ET), `vpd` (vapor pressure deficit),
  `tmmx` (maximum temperature)
- Spatial resolution: ~4 km (1/24°)
- Temporal coverage: 1979–present (daily)
- Reference: Abatzoglou, J.T. (2013). *Development of gridded surface meteorological data for
  ecological applications and modelling.* International Journal of Climatology.
  <https://doi.org/10.1002/joc.3413>

### GridMET TLS workaround

Since ~June 2026 the GridMET host (`www.northwestknowledge.net`) has served an incomplete
TLS certificate chain, which breaks strict clients (curl in containers) with "unable to get
local issuer certificate". The pipeline pins the missing intermediate CA at
`R/certs/InCommonRSAOVSSLCA3.pem` (valid to 2035) and verifies downloads against
[system roots + that intermediate] — verification is **not** disabled. Remove the
workaround once [SSL Labs](https://www.ssllabs.com/ssltest/analyze.html?d=www.northwestknowledge.net)
shows a complete chain again; see the comments in `R/1_gridmet-cache.R` for details.

---

## Running Locally (Without Docker)

**Requirements:**

- R 4.4+
- System libraries: `gdal`, `netcdf`, `cdo`
- R packages: `terra`, `ncdf4`, `sf`, `lmomco`, `fs`, `purrr`, `readr`, `tibble`,
  `rnaturalearth`, `rnaturalearthhires`, `gdalUtilities`, `raster`, `pbmcapply`

> **Note on package versions:** the Docker image pins CRAN to a dated Posit snapshot
> (`CRAN_SNAPSHOT` build arg in the `Dockerfile`) because a floating "latest CRAN"
> silently bumped terra 1.9.11 → 1.9.27 and broke NetCDF reads. If running outside
> Docker, install from the same snapshot or verify your terra version against it.

Set the required environment variables, then run `pipeline/run_once.sh` or invoke each script
individually. Data writes to `DATA_DIR` (outside the repo by default — not git-tracked):

```bash
export PROJECT_DIR=~/git/mt-climate-office/mco-drought-conus
export DATA_DIR=~/mco-drought-conus-data   # anywhere outside the repo
export CORES=4

bash pipeline/run_once.sh   # full pipeline

# or run individual scripts:
Rscript R/2_metrics-precip.R
Rscript R/3_metrics-spei.R
# etc.
```

S3 sync is skipped automatically when `AWS_BUCKET` is not set.
