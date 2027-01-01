# Deploying

For best practices across the whole workflow (project layout, testing, environments,
scheduling, backfills and runbooks) read [Running pqflow in production](production.md),
and start from [`examples/production/`](../examples/production/).

pqflow is a batch job: it starts, builds the models, writes Parquet and exits. In
production you run it on a schedule from a container image.

```bash
docker build -t pqflow .                                  # release binary + models/ + pqflow.toml
docker run --rm pqflow                                    # pqflow run
docker run --rm pqflow test                               # any other pqflow command
docker build --build-arg FEATURES=google-sheets,substrait \
  --build-arg BUILD_PACKAGES="protobuf-compiler libprotobuf-dev" -t pqflow .   # also compile --substrait
docker build --build-arg FEATURES= -t pqflow .            # without sheets and databases
docker build --build-arg FEATURES=postgres,cluster -t pqflow .          # large models on a cluster
```

The image is built with the `google-sheets`, `postgres`, `mysql`, `sqlite`, `clickhouse`, `mssql` and `mongodb` features by default,
so it reads [Google Sheets](sources.md#google-sheets) and [database](sources.md#databases) sources. For a sheet, mount
the service account key file as a secret and set `GOOGLE_APPLICATION_CREDENTIALS` to its path; for a
database, pass its URL in an environment variable.

The image runs from `/project` as a non-root user. `models/`, `data_tests/` and `pqflow.toml` are built
into it, so each release is one image; tag it with the git commit. For production, point
`[sources]` and `output_dir` at `s3://`, `gs://` or `az://` and give the container a cloud
identity instead of keys in config: on AWS an IAM role (ECS task role, EKS service account
or EC2 instance profile) through the `AWS_*` environment; on Google Cloud a service
account (Workload Identity on GKE, the attached account on Cloud Run) found through
`GOOGLE_*` / `GOOGLE_APPLICATION_CREDENTIALS`; on Azure `AZURE_STORAGE_ACCOUNT_NAME` with
its access key or a managed identity setup the `AZURE_*` variables describe. A local run needs
the data mounted: `docker run --rm -v "$PWD/data:/project/data" pqflow`.

`RUST_VERSION` is the version of Rust it is compiled with. The default is the one that pqflow is tested with, so
change it only if you have to.

### Without a container

From 0.3.0 on, each [release](https://github.com/nandanthakur/pqflow/releases) has the program by itself, with the
same features as the image:

| File | Runs on |
|---|---|
| `pqflow-<version>-linux-amd64.tar.gz`, `pqflow-<version>-linux-arm64.tar.gz` | Linux with glibc 2.34 or newer and OpenSSL 3, such as Debian 12, Ubuntu 22.04 and RHEL 9 |

`SHA256SUMS` has their checksums: `sha256sum --check --ignore-missing SHA256SUMS`. On any other machine,
such as a Mac, or with other features, build it from the source:
`cargo install --git https://github.com/nandanthakur/pqflow --tag <version> --features <features>`.

The released program has no symbols: when it crashes, it names the file and the line, but a full backtrace names no
functions. For those, build it with `CARGO_PROFILE_RELEASE_STRIP=false`.

### How the image is published

`.github/workflows/image.yml` builds the image for amd64 and arm64 and tests each with the sample pipeline, with
Postgres and MySQL, and on a project of the last release: on pushes to `main` that change what the image is made of, and on
pull requests that change the `Dockerfile`, the compiler or a dependency. Pull requests never push. A `v*` tag publishes
what `main` built from the same commit, and builds only when there is nothing. On `main` and on `v*` tags it pushes
what it tested, under one name for both kinds of machine, to GitHub Container Registry, and to each of Amazon ECR, Azure
Container Registry and Google Artifact Registry whose repository variables are all set
(Settings > Secrets and variables > Actions > Variables). A registry with a variable missing
is skipped with a notice naming it; an enabled registry that fails makes the run fail.
Every registry gets the same tags: the commit SHA, plus the tag name on a `v*` tag or
`latest` on `main`. No keys are stored: every cloud login is OIDC, so the job gets
short-lived credentials. A `v*` tag also makes the [release](development.md#releasing).

| Registry | Enabled by | Image |
|----------|------------|-------|
| GHCR | always | `ghcr.io/<owner>/pqflow` |
| Amazon ECR | `AWS_REGION`, `AWS_ROLE_ARN`, `ECR_REPOSITORY` | `<account>.dkr.ecr.<region>.amazonaws.com/<ECR_REPOSITORY>` |
| Azure Container Registry | `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID`, `ACR_NAME` | `<ACR_NAME>.azurecr.io/pqflow` |
| Google Artifact Registry | `GCP_WORKLOAD_IDENTITY_PROVIDER`, `GCP_SERVICE_ACCOUNT`, `GAR_REPOSITORY` | `<GAR_REPOSITORY>/pqflow` |

One-off setup. For each cloud, trust GitHub's OIDC issuer
(`https://token.actions.githubusercontent.com`) for this repository, with a subject that
allows `ref:refs/heads/main` and `ref:refs/tags/v*`.

- **GHCR:** nothing beyond the first push, which creates the package. It is private by
  default; make it public in the package settings if you want. The repository (or
  organisation) setting *Workflow permissions* must let the workflow's `GITHUB_TOKEN`
  write packages.
- **ECR:** create the repository (`aws ecr create-repository --repository-name pqflow`)
  and an IAM role whose trust policy allows `sts:AssumeRoleWithWebIdentity` from GitHub's
  OIDC provider for this repository. Give it push rights on the repository
  (`ecr:GetAuthorizationToken` and the `ecr:BatchCheckLayerAvailability`,
  `InitiateLayerUpload`, `UploadLayerPart`, `CompleteLayerUpload` and `PutImage` actions).
  Set `AWS_REGION`, `AWS_ROLE_ARN` (the role's ARN) and `ECR_REPOSITORY`.
- **ACR:** create the registry. Register a Microsoft Entra app with a federated
  credential for this repository and assign it the `AcrPush` role on the registry. Set
  `AZURE_CLIENT_ID` (the app), `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID` and `ACR_NAME`
  (the registry name, without `.azurecr.io`).
- **GAR:** create a Docker-format Artifact Registry repository. Create a workload
  identity pool and a GitHub OIDC provider in it, mapping `attribute.repository` from the
  token's `repository` claim. Create a service account, give it
  `roles/artifactregistry.writer` on the repository, and let GitHub impersonate it by
  granting `roles/iam.workloadIdentityUser` on the service account to
  `principalSet://iam.googleapis.com/<pool resource name>/attribute.repository/<owner>/<repo>`.
  Set `GCP_WORKLOAD_IDENTITY_PROVIDER` (the provider's full resource name),
  `GCP_SERVICE_ACCOUNT` (its email) and `GAR_REPOSITORY`
  (`<region>-docker.pkg.dev/<project>/<repository>`).

A typical setup runs `pqflow run && pqflow test` on a schedule and alarms when the run
exits non-zero. Examples, each overriding the image entrypoint to run both commands:

- [Kubernetes CronJob](../deploy/kubernetes/cronjob.yaml) (EKS, AKS, GKE identity examples)
- [Ballista cluster on Kubernetes](../deploy/kubernetes/ballista.yaml) for [large models](running.md#large-models-on-a-cluster), with worker autoscaling
- [AWS ECS Fargate + EventBridge Scheduler](../deploy/aws-ecs.md), or the same as a [Terraform module](../deploy/terraform/aws/README.md)
- [Azure Container Apps Jobs](../deploy/azure-container-apps.md)
- [Google Cloud Run Jobs + Cloud Scheduler](../deploy/gcp-cloud-run.md)
- [Apache Airflow](../deploy/airflow.md): one task for the whole project, or with a Ballista cluster that runs only during it

Plan for these:

- **Never let two runs overlap.** A local `output_dir` is locked on one machine
  (`.pqflow.lock`), so a second `run`, `compact`, `rollback`, `rename` or `clean --yes` fails (after a retry of about 250 ms); a remote
  `output_dir` is locked with [`remote_lock = true`](outputs.md#locking-a-remote-output_dir). Also keep `concurrencyPolicy: Forbid` on a CronJob, or a schedule
  longer than a run.
- **A remote (`s3://`, `gs://`, `az://`) `output_dir` keeps its run state** in
  `.pqflow-state.toml` at its root, so unchanged models are skipped. Set
  [`keep_snapshots`](outputs.md#snapshots-and-rollback) to be able to roll back. Without
  `remote_lock`, overlapping runs are only detected on the state file.
- **Leave conditional writes on.** With `AWS_CONDITIONAL_PUT=disabled` a run
  warns and saves its state with a plain put, and `remote_lock` fails.
- **Tools that read a remote directory output directly should read between runs**: during one
  they can see old and new files together ([output safety](outputs.md#output-safety)). pqflow itself doesn't.
- **Set `memory_limit` below the container's memory** (`"3GB"` in a 4 GB task) so a large
  model spills or fails with a clear message instead of being killed.

Instead of a schedule, or besides it, [a new file in a bucket or a webhook](../deploy/events.md) can start the same container.

If the data fits on one machine and only pqflow reads the outputs, a VM with a local
`output_dir` and a cron job is simpler, and swaps a folder in one step for every reader.

## An image with an ODBC driver
[ODBC sources](sources.md#odbc) need unixODBC to build and to run, and the database's driver. For a
driver Debian packages, such as `odbc-postgresql`, `odbc-mariadb`, `tdsodbc` or `libsqliteodbc`:

```bash
docker build --build-arg FEATURES=postgres,odbc --build-arg BUILD_PACKAGES=unixodbc-dev \
  --build-arg PACKAGES="unixodbc odbc-mariadb" -t pqflow .
docker run --rm --entrypoint odbcinst pqflow -q -d   # the names a connection string can use
```

For a driver its vendor packages, build that image with `PACKAGES=unixodbc` and add the driver in
one of your own (`FROM pqflow`, `USER root`, the vendor's steps, `USER pqflow`).

## An image with an ADBC driver
[ADBC sources](sources.md#adbc) need no package to build, only the driver's library when pqflow runs. Build pqflow with
the feature, then add the library and use its path as `driver`. This takes Apache Arrow's driver for
Snowflake out of its Python package:

```bash
docker build --build-arg FEATURES=postgres,adbc -t pqflow .
```

```dockerfile
FROM python:3-slim AS driver
RUN pip install --no-cache-dir --no-deps --target /driver adbc-driver-snowflake==1.11.0

FROM pqflow
COPY --from=driver /driver/adbc_driver_snowflake/libadbc_driver_snowflake.so /opt/adbc/
```

```toml
leads = { type = "adbc", driver = "/opt/adbc/libadbc_driver_snowflake.so", connection = "${SNOWFLAKE_URI}", table = "sales.leads" }
```

## An image with Oracle Instant Client
[Oracle sources](sources.md#oracle) need Oracle's client libraries, which are large and have
a licence of their own, so the released image doesn't have them. Build pqflow with the feature, then add them:

```bash
docker build --build-arg FEATURES=postgres,oracle --build-arg PACKAGES="libaio1 unzip curl" -t pqflow .
```

```dockerfile
FROM pqflow
USER root
# On arm64: instantclient-basiclite-linux-arm64.zip.
RUN curl -fsSLo /tmp/client.zip https://download.oracle.com/otn_software/linux/instantclient/instantclient-basiclite-linuxx64.zip \
    && unzip -q /tmp/client.zip -d /opt/oracle \
    && rm /tmp/client.zip \
    && ls -d /opt/oracle/instantclient_* > /etc/ld.so.conf.d/oracle.conf \
    && ldconfig
USER pqflow
```
