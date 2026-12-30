# yamlflow

A YAML-driven ETL/ELT framework for PySpark. A workflow is a set of **jobs**. Each job
is a complete pipeline with explicit **extract**, **transform** and **load** sections,
and every stage produces a Spark DataFrame. Jobs run in **steps**, top to bottom as
written, and a `parallel:` step runs its jobs together. A job hands data to jobs in later
steps through a **temp table**.

```python
from yamlflow import start_workflow

result = start_workflow("s3://my-bucket/workflows/orders.yaml")  # or a local path
result.jobs["daily_revenue"].status  # succeeded / failed / skipped
result["enriched_orders"].show()  # a temp table
result["orders_etl.raw_orders"].count()  # any stage, as "job.stage"
```

```bash
yamlflow run examples/orders_pipeline.yaml --var RUN_DATE=2024-07-03   # fills ${RUN_DATE}
yamlflow run examples/orders_pipeline.yaml --conf spark.sql.shuffle.partitions=64
yamlflow run examples/orders_pipeline.yaml --job daily_revenue   # one job plus what it needs
yamlflow validate s3://my-bucket/workflows/orders.yaml           # no Spark needed
yamlflow stages                                                  # every stage type
yamlflow designer                                                # web UI on :8000, docs at /docs/
yamlflow docs --out site                                         # the docs site as static files
```

## Local development (Docker + uv)

You don't need Spark or Java on your machine. Spark runs in the `app` container, and
mocks stand in for the external systems:

| service    | what it is                  | image                     |
|------------|-----------------------------|---------------------------|
| `app`      | Spark runtime (the engine)  | built from `Dockerfile`   |
| `designer` | web UI, http://localhost:8000 | same image              |
| `moto`     | S3, Glue and Secrets Manager mock | `motoserver/moto`   |
| `postgres` | database                    | `postgres:17-alpine`      |
| `mysql`    | second adapter (opt-in)     | `mysql:8.4` (`--profile mysql`) |
| `api`      | HTTP API mock (WireMock stubs) | `wiremock/wiremock`    |
| `smtp`     | SMTP relay mock; caught mail at http://localhost:8025 | `axllent/mailpit` |

```bash
make build              # image: Python 3.12, Java 17, PySpark 4.1, S3A/Iceberg/JDBC jars
make up                 # start the mocks and the designer in the background
make test-unit          # unit tests on local Spark
make test-integration   # the example pipeline against the mocks
make run CONFIG=examples/orders_pipeline.yaml
make run CONFIG=s3://yamlflow-config/workflows/orders_pipeline.yaml   # config read from S3
make run-local          # generate a CSV and run examples/local_pipeline.yaml, files only
make designer           # the web UI on http://localhost:8000
make shell              # bash inside the container
make lint               # ruff, runs on the host through uv
```

uv manages everything Python: `uv sync`, `uv run`, and `uv.lock`. Inside the image the
virtualenv lives in `/opt/venv`, so bind-mounting the source over `/app` leaves it in
place. The Spark UI is at http://localhost:4040 while a job is running. Local Spark
settings live in `local/spark/spark-defaults.conf` (see "Spark settings" below), and
`make seed` creates the Secrets Manager secret the example's database login uses.

## Workflow file

```yaml
name: orders
jobs:
  # Step 1
  - name: orders_etl
    extract:
      - { name: raw_orders, type: s3, format: csv, path: "s3://${DATA_BUCKET:-my-data}/raw/orders/" }
    transform:
      - { type: deduplicate, keys: [order_id] }               # input defaults to the previous stage
      - { type: filter, condition: "status = 'completed'" }
    load:
      - type: iceberg
        table: glue.analytics.orders
        mode: merge
        merge_keys: [order_id]
        catalog: { type: glue, warehouse: "s3://my-lake/iceberg" }   # or configure it at submit time
      - { type: temp, table: clean_orders }                   # hand-off to later steps

  # Step 2: both jobs start together, once step 1 has finished
  - parallel:
      - name: daily_revenue
        extract:
          - { name: orders, type: temp, table: clean_orders }
        transform:
          - { type: aggregate, group_by: [order_date], aggregations: { revenue: "sum(amount)" } }
        load:
          - type: database
            table: reporting.daily_revenue
            mode: overwrite
            connection:
              adapter: postgres
              host: db.internal
              database: shop
              secret: { secret_id: prod/shop_db }             # user + password from Secrets Manager

      - name: revenue_export
        extract:
          - { name: orders, type: temp, table: clean_orders }
        load:
          - { type: s3, format: parquet, path: "s3://exports/orders/{ts:%Y/%m/%d}/" }
```

A workflow file has only `name`, `description`, `jobs` and `post_actions` (see
"Notifications" below):
- **Connections and catalogs are written on the stage that uses them.**
- **Spark settings come from wherever the job is submitted**, never from the file.
- **`${NAME}` and `${NAME:-default}`** read from `--var` / `start_workflow(variables=)`
  first, then the environment. Write `$${x}` for a literal `${x}`.

For a single job you can put `extract:`, `transform:` and `load:` at the top level
instead of `jobs:`; that becomes one job named `main`. Stage options go next to `type`,
as above, or under `options:`. The whole file is validated before Spark starts, so a
typo fails in a second instead of after a long extract.

**How data flows:**
- Extracts need a `name`. It's how later stages and SQL refer to the data.
- Transforms chain: each one takes the previous stage, unless `input:` names one or
  more earlier stages of the same job.
- Every load receives the job's output, which is its last transform.
- In SQL, every earlier stage of the job is a view under its own name, and `__THIS__`
  is the stage's input.
- Every stage also accepts `description`, `cache`, `log_count` and `log_schema`.
- **SQL around a write:** `iceberg` and `database` loads take `pre_sql:` and `post_sql:`,
  lists of SQL blocks (one statement each) run in order before and after the write.
  Use them for DDL and upkeep such as `TRUNCATE TABLE`, `DROP TABLE IF EXISTS`,
  `CREATE INDEX` or Iceberg's `CALL ... expire_snapshots`. Iceberg blocks run with Spark
  SQL; database blocks run on the load's own connection, through its JDBC driver,
  because Spark's JDBC source only reads and writes rows.

### Steps, parallel jobs and temp tables
- **The order is the file's order.** Each item under `jobs:` is a step, and a step
  starts when the one above has finished. A step is one job, or `parallel:` with
  several jobs that start together. Nothing is inferred, and there is no
  `depends_on`. `yamlflow validate` prints the steps.
- **No limit on parallel jobs.** A parallel step runs all its jobs at once, in threads
  on one Spark application under the FAIR scheduler. Each job gets its own Spark
  session: the same executors and cache, but separate views. Two jobs can both have a
  stage called `raw`, and neither sees the other's stages.
- **Jobs share data only through temp tables.** `load: {type: temp, table: x}` publishes
  data, and `extract: {type: temp, table: x}` reads it in a later step. Reading a temp
  table from the same or a later step is a config error that says which job to move.
- **Caching.** Temp tables are cached by default (`persist: true`), so several readers
  don't recompute the writer's work, and each is released once its last reader has
  finished. A job's output is also cached when two or more of its loads use it
  (`cache: auto`). A job's loads run in parallel (`parallel_loads: true`).
- **Failures.** If a job fails, the other jobs in its step finish and later steps are
  skipped. The original error is raised with `.result` attached, so you can still
  inspect what ran.
- **`--job X`** runs X plus the jobs whose temp tables it reads, in their steps.
- **Temp tables live for one run.** To pass data between separate runs, load to S3,
  Iceberg or a database.

### Credentials from AWS Secrets Manager
Anywhere a user and password are accepted (database connections, API basic auth, the
SMTP relay of an email action), you can give `secret:` instead. The two are mutually
exclusive:

```yaml
secret:
  secret_id: prod/shop_db      # name or ARN
  user_key: username           # keys in the secret's JSON (these are the defaults)
  password_key: password
  region: eu-west-1            # optional; defaults to $AWS_REGION
```

The secret is read when the stage runs, never while validating or in the designer, and
its values never appear in logs or errors. A missing key is reported by name, together
with the keys the secret does have.

API tokens (bearer and header auth) come from Secrets Manager with `token_secret:`.
The secret can be the token itself, as plain text, or JSON with the token under a key:

```yaml
auth:
  type: bearer
  token_secret:
    secret_id: prod/rates_api
    token_key: token             # leave out when the secret is the plain-text token
```

### Spark settings
Spark settings live outside workflow files, and come from where the job is submitted:
- **spark-submit or the cluster** (EMR, Glue, Databricks): pass your session with
  `start_workflow(..., spark=spark)`.
- **`yamlflow run --conf key=value`** or `start_workflow(spark_conf={...})`, when
  yamlflow starts Spark.
- **`$SPARK_CONF_DIR/spark-defaults.conf`**: Docker uses `local/spark/`.
- **`SPARK_MASTER`** sets the master URL. The default is `local[*]`.

Stages add what they need themselves. An Iceberg stage with an inline `catalog:`
registers that catalog, plus the Iceberg SQL extensions when yamlflow starts Spark.
If two stages define the same catalog differently, that's a config error.

### Local files (`type: local`)
For local runs and tests, `local` extracts and loads read and write files on the machine
running Spark, with the same options as `s3`: formats, Spark options, file names and
timestamped folders.
- **Paths:** relative paths start from the current directory, which is the project
  folder in Docker, and `~` is your home directory. Paths are passed to Spark as
  `file://` URIs, so they never resolve against a cluster's HDFS or S3.
- **No mixing:** `s3` takes only URIs and `local` takes only paths, and each says which
  type to use when given the other.
- **On a cluster** you get a warning, because each executor would use its own disk.

`examples/run_local.py` imports yamlflow straight from `src/` with nothing installed.
It generates an orders CSV, runs `examples/local_pipeline.yaml` (a cleaning job, then
two summaries in parallel) and prints the results:

```bash
docker compose run --rm --no-deps app python examples/run_local.py     # or: make run-local
```

The outputs go to `.run_local/`. The container runs as root, so delete that folder by
rerunning the script, or with sudo.

## Stage types

Run `yamlflow stages` to list them, or open the designer to read every option's
documentation.

| section | types |
|---------|-------|
| **extract** | `s3` (csv/json/parquet/orc/avro/text/excel from s3:// or local), `database`, `iceberg` (with time travel and incremental reads), `api`, `sql`, `temp`, `python` |
| **transform** | `sql`, `select`, `filter`, `with_columns`, `rename`, `drop`, `cast`, `join`, `union`, `deduplicate`, `aggregate`, `sort`, `limit`, `repartition`, `validate`, `python` |
| **load** | `s3`, `database` (append / overwrite / merge), `iceberg` (append / overwrite / overwrite_partitions / merge / create / create_or_replace), `temp`, `python` |

### File names and timestamped paths (`load: s3`)
By default Spark names files `part-00000-<uuid>.c000.csv`. Set `file_name` to choose the
name. `path` and `file_name` both accept placeholders:

| placeholder | example |
|-------------|---------|
| `{ts:<strftime>}` | `{ts:%Y%m%d_%H%M%S}` → `20240703_140509` (UTC run time, the same for every stage in a run) |
| `{date}` | `2024-07-03` |
| `{index}` / `{index:03d}` | file number within its folder (`file_name` only) |
| `{stage}`, `{workflow}` | names |

```yaml
- type: s3
  format: csv
  path: s3://exports/orders/{ts:%Y/%m/%d}/
  file_name: orders_{ts:%Y%m%dT%H%M%S}.csv     # without {index}: one file per folder
  mode: overwrite
```

The data is written to a staging folder first and then renamed into place. On S3 a
rename is a copy plus a delete, so use this for exports and curated outputs, not for
multi-TB tables.

### Excel files (`format: excel`)
`s3` and `local` extracts and loads read and write Excel workbooks (.xlsx and .xlsm; save
older .xls files as .xlsx first).

```yaml
extract:
  - name: budget
    type: s3
    format: excel
    path: s3://finance/budgets/        # a file, a folder of workbooks, or a wildcard
    sheet: Budget                      # default: the first sheet
    cell_range: B3:H200                # or B3 to read from there to the end; default: all
    header: true                       # the first row holds the column names (default)
load:
  - type: s3
    format: excel
    path: s3://exports/budget/{date}/
    file_name: budget_{date}.xlsx      # required: an excel load writes one file
    sheet: Budget                      # default: Sheet1
```

- **Types** come from the cells: whole numbers are `bigint`, other numbers `double`,
  TRUE/FALSE `boolean`, dates `date` and date-times `timestamp`. A column with mixed
  cells is a string. Blank rows are skipped, and formulas give the value Excel last
  saved for them.
- **Several files** are combined by column name. A column missing from one file is null
  in that file's rows.
- **Arrays, maps and structs** are written as JSON text.
- **Size:** Spark reads and writes the bytes, but the workbook is parsed or built on the
  driver, and a sheet holds at most 1,048,576 rows. Use it for spreadsheets and reports,
  and use csv or parquet for large data.
- `spark_options`, `partition_by`, `coalesce` and `repartition` don't apply to Excel.

### Database adapters
`postgres`, `mysql`/`mariadb`, `sqlserver`, `oracle`, `redshift`, and the generic `jdbc`
(you supply `url` and `driver`). The connection is written inline on each database
stage. Passwords (or a Secrets Manager `secret:`) never appear in logs or errors. The image bundles the Postgres, MySQL and SQL Server drivers. Oracle and
Redshift need their jar added at submit time, for example `--conf spark.jars=...`. To add an adapter, subclass
`DatabaseAdapter` and decorate it with `@register_adapter("name")`.

### Upserts into databases (`mode: merge`)
A database load with `mode: merge` updates the rows whose `merge_keys` match an
existing row and inserts the rest:

```yaml
- type: database
  table: reporting.customers
  mode: merge
  merge_keys: [customer_id]
  connection: { adapter: postgres, host: db.internal, database: shop, secret: { secret_id: prod/shop_db } }
```

1. The rows are written to a staging table next to the target,
   `<schema>.<table>_stg_<random>`.
2. One transaction merges them in, on the load's own connection. Postgres (15 or
   later), SQL Server, Oracle, Redshift and generic JDBC use `MERGE`. MySQL has no
   `MERGE`, so it runs an `UPDATE ... JOIN` and then an `INSERT` of the rows that
   didn't match. No unique index is needed on any database. If the merge fails, it
   rolls back and the table is unchanged.
3. The staging table is dropped, whether or not the merge succeeded.

Things to know:
- The target table must already exist, and the login needs rights to create and drop
  tables in its schema.
- Matched rows get every non-key column from the input. Rows missing from the input
  are kept: a merge never deletes.
- A null key never matches, so that row is inserted.
- Two input rows with the same key: databases with `MERGE` refuse the merge. On
  MySQL, one of them wins. Deduplicate first (the `deduplicate` transform).

### Iceberg catalogs
Define a catalog inline on an Iceberg stage (`catalog:`), or configure it at submit
time with `--conf spark.sql.catalog.<name>=...`. `type: glue` is the production setup:
GlueCatalog with S3FileIO. When `AWS_ENDPOINT_URL` is set, as it is in docker-compose,
Glue and S3 calls go to moto. `hadoop`, `rest`,
`jdbc` and `hive` catalogs work too, and `properties:` passes anything else straight
through to Spark.

### APIs
`api` covers the common shape: JSON records under a path, with page, offset, cursor or
next-URL pagination, plus bearer, basic or header auth and retries. It collects records
on the driver, which suits reference data and moderate volumes. For anything unusual,
use a `python` extract: `fn(ctx, **kwargs) -> DataFrame`. Python transforms are
`fn(df, ctx, **kwargs)` and Python loads are `fn(df, ctx, **kwargs)`.

## Notifications: post actions and failure alerts
`post_actions:` run in order once **every job has succeeded**. Like a stage, each one
has a `name` (unique in the workflow) and a `type`, plus that type's options:
- **`sns`** publishes to a topic, which can feed OpsGenie, email subscribers or anything
  else subscribed.
- **`email`** sends a plain-text email through your SMTP relay.
- **`python`** runs your own code: inline (`script`), from a file on S3 or this machine
  (`script_path`), or a function in an installed package (`callable`).

```yaml
post_actions:
  - name: tell_ops
    type: sns
    topic_arn: arn:aws:sns:eu-west-1:123456789012:etl-notifications
    subject: "orders loaded {date}"              # optional
  - name: mail_the_team
    type: email
    to: [data-team@example.com]
    cc: [ops@example.com]
    sender: etl@example.com
    host: smtp.internal                         # your relay
    port: 25                                    # default 25; 587 or 465 (tls: ssl) are common
    tls: auto                                   # auto (STARTTLS if offered) / starttls / ssl / none
    secret: { secret_id: prod/smtp_relay }      # optional login; or user + password
  - name: refresh_dashboard
    type: python
    script_path: s3://my-bucket/actions/refresh.py   # read when the action runs
    function: main                                  # optional: called as main(ctx, **kwargs)
    kwargs: { dashboard: revenue }
  - name: log_row_counts
    type: python
    script: |
      for r in ctx.result.runs:
          log.info("%s.%s: %s rows", r.job, r.name, r.rows)
```

**Python actions.** A script runs top to bottom with `ctx`, `kwargs` and `log` (a
logger named after the action) already set. Give `function:` and, once the script has
run, it is called as `fn(ctx, **kwargs)`. A `callable:` is always called that way.
`ctx` holds:
- `ctx.name`: the action's name.
- `ctx.workflow`, `ctx.started` (UTC) and `ctx.seconds`.
- `ctx.summary`: the per-job table.
- `ctx.result`: the run. That's `result.jobs` (status and time of each job),
  `result.runs` (each stage's rows and time), `result["job.stage"]` (any stage's
  output) and `result.spark`.

An inline script is syntax-checked when the file loads. A `script_path` is read only
when the action runs, so the code can change without editing the workflow. Inline
scripts go through `${NAME}` interpolation like the rest of the file: write `$${` for
a literal `${`.

- **Subject and message** accept `{workflow}`, `{date}`, `{ts:<strftime>}` (run start,
  UTC), `{seconds}` and `{summary}`, the same per-job and per-stage table
  `yamlflow run` prints. The default message has all of these.
- **If an action fails**, the others still run, and then the run raises
  `PostActionError`, naming each failed action. The data had loaded, so the error
  says so. `result.post_actions` records each action's status and time, and
  `yamlflow run` prints them after the jobs.
- **Test runs:** `yamlflow run --skip-post-actions`, or
  `start_workflow(..., post_actions=False)`.

**Failures are reported by whoever starts the run**, so a config error, a Spark crash
and a failed job all reach the same place. `notify_failure` publishes the error, the
status of each job and the full stack trace to an SNS topic, such as the one feeding
OpsGenie. OpsGenie shows the SNS subject as the alert message and the message as its
description:

```python
from yamlflow import start_workflow
from yamlflow.actions import notify_failure

OPS = "arn:aws:sns:eu-west-1:123456789012:opsgenie-alerts"

try:
    start_workflow("s3://my-bucket/workflows/orders.yaml")
except Exception as exc:
    notify_failure(OPS, exc)  # never raises, so the original error is what you see
    raise
```

`yamlflow run --alert-topic <arn>` does the same, and so does setting
`YAMLFLOW_ALERT_TOPIC`. The subject is cut to SNS's 100-character limit. A message
over 256 KB keeps its start and its end, where the error is.

Locally, `make up` starts Mailpit as the SMTP relay (`host: smtp`, `port: 1025` from
the containers), and you can read caught mail at http://localhost:8025. `make seed`
creates the `yamlflow-notifications` SNS topic in moto.

## Custom stage types

```python
from yamlflow import Stage, StageOptions, register_stage


class PivotOptions(StageOptions):
    index: str
    """Row key column."""  # docstrings become help text in the designer
    column: str
    """Column whose values become new columns."""


@register_stage("transform", "pivot")
class Pivot(Stage):
    """Pivot rows into columns."""

    Options = PivotOptions  # validated when the config loads

    def run(self, ctx, inputs):
        o = self.options
        return inputs[0].groupBy(o.index).pivot(o.column).count()
```

Rules between options are declared once on the model, not written as validators:

```python
from yamlflow.rules import GIVEN, NOT_GIVEN, AnyOf, OneOf, OnlyWhen, RequiredWhen


class ExportOptions(StageOptions):
    ...
    rules = (
        OneOf(("url",), ("host", "port"), required=True),  # mutually exclusive groups
        RequiredWhen("keys", when={"mode": ["merge"]}),  # required in some modes
        OnlyWhen(("keys",), when={"mode": ["merge"]}),  # not allowed otherwise
        OnlyWhen("bounds", when={"partition_column": GIVEN}),
        OnlyWhen("function", when={"callable": NOT_GIVEN}),  # only when it is not set
        AnyOf("min", "max"),  # at least one
    )
```

The engine enforces the rules when it loads the config. It also publishes them in the
schema as `x-rules`, and the designer uses that to hide fields live: once you fill
`url`, the `host`/`port`/`database` fields disappear, and `merge_keys` only appears
(marked required) when `mode: merge`. A misspelt field name in `rules` fails at
import time.

To ship stages in another package, declare an entry point named after the section:
`[project.entry-points."yamlflow.stages"] "transform.pivot" = "my_pkg.stages:Pivot"`.
Tests fail if any stage or option is undocumented, or if an option name clashes with
the common stage keys.

## Designer web app

`yamlflow designer` (or `docker compose up designer`) serves a UI for building and
editing workflow files:
- A **Run order** outline. Drag a job or a whole step onto another step to run them in
  parallel, or between steps to split it into its own step. The full job cards can be
  dragged the same way.
- Forms for every stage type and option. Fields that don't apply hide themselves, using
  the engine's rules: fill `url` and host/port/database disappear, give a `secret` and
  user/password do.
- Dropdowns for references: earlier stages, and temp tables loaded in earlier steps.
  Each stage's input field shows which stage it will actually read.
- A live YAML preview.
- Validation using the same code the engine runs.
- A run plan drawn as a DAG: steps top to bottom, the jobs that run together side by side, every stage and what it reads (inputs, a join's right side, stages named in SQL, temp tables passed between jobs). Click a stage to open it.
- Import, edit, copy and download of YAML.

**No stage-specific code exists in the web app.** The library exports a catalog
(`GET /api/catalog`, or `yamlflow schema`) built at request time from the stage
registry: each option model's JSON Schema, with docstrings as descriptions and a few
generic hints (`x-ref`, `x-ui`). The frontend renders forms from that catalog. When you
add a stage, built in or a plugin, it appears in the designer on the next deploy. The
designer ships in the same package and image as the engine (`yamlflow[designer]`), so
it only offers stages that engine version can run.

The stack is FastAPI with a plain-JavaScript frontend that needs no build step, in
`src/yamlflow/designer/`. Endpoints: `/api/catalog`, `/api/render`, `/api/validate` and
`/api/parse`; OpenAPI docs are at `/api/docs`.

## Docs site

Every stage type and every option is documented in a reference site, built the same way
as the designer: from the engine's catalog (stage registry, option schemas, docstrings,
rules and input limits), with no page written by hand. A new stage, plugins included,
gets its docs on the next deploy, and a missing docstring fails the tests.

- **Live:** the designer serves it at http://localhost:8000/docs/, built from the running
  engine.
- **Static:** `yamlflow docs --out site` (or `make docs`) writes plain files: index.html,
  catalog.js/json and three assets. Open index.html from disk, or host the folder
  anywhere. Each export documents exactly that engine version, so publishing one folder
  per git tag gives versioned docs.
- **Each stage** shows its inputs, a minimal YAML example built from its required fields,
  its rules in plain sentences, and every option. For each option you get the type,
  default, allowed values and limits, plus badges such as "only when mode is merge" or
  "not with query". Nested options (connection, secret, auth...) are documented in place.
- **Search** covers every stage and option. Press `/` to focus it.
- **From the designer:** Ctrl+click (⌘+click on a Mac) any field, stage, job or step to
  open its docs in a new tab, at that exact option. Holding Ctrl shows what's linked.
  Anchors are dotted paths, for example `#extract.database.connection.secret.secret_id`.
  An unknown path falls back to its nearest parent.

## Engine versions

**One designer front end serves every engine version you deploy.** A picker in the top
bar switches between them, and whichever you pick drives everything: the forms, the
validation, the run plan and the docs come from that version's own code. So you can
write files for the version each pipeline actually runs on.

- **How it works:** the page always calls `/e/<version>/api/...`. The designer answers
  for its own version and proxies the others to API containers: the same image at older
  tags, running plain `yamlflow designer`. See `deploy/designer-versions.yml`.
- **Configure** with `YAMLFLOW_ENGINES="1.5.0=self,1.4.0=http://engine-1-4:8000"`, or
  `yamlflow designer --engine 1.4.0=http://...` (repeatable). Set
  `YAMLFLOW_DEFAULT_ENGINE` to choose the starting version; the default is the newest.
  `GET /api/engines` lists the versions (never their URLs).
- **Ctrl+click and the Docs link** open the docs of the version that is picked. The docs
  page has its own version switcher, which keeps your place.
- **The front end checks** that it understands each engine's catalog format before
  using it. Run the newest image as the front end.

**Version stamp.** Files carry the version they were written for:

```yaml
name: orders_pipeline
engine: 1.4.0
jobs: ...
```

- The designer always writes the picked version.
- Importing a stamped file switches the picker to that version, if it is offered.
  Otherwise the designer says so, checks the file against the version that is picked,
  and re-stamps it with that version.
- `yamlflow run`/`validate` and `start_workflow` log a **warning, not an error**, when
  the stamp differs from the running version. The file's own validation still decides
  whether it can run.
- `engine` is optional; files without it behave as before.

## Running on a real cluster

```python
# Reuse the platform's session (EMR, Glue, Databricks); its Spark settings are yours.
start_workflow("s3://.../wf.yaml", spark=spark)
```

Install with `pip install yamlflow`. Use the `[spark]` extra only where Spark isn't
already provided. When you pass your own session, yamlflow registers inline Iceberg
catalogs at runtime. Jars and `spark.sql.extensions` (the Iceberg extensions, which
`merge` needs) have to be set when the job is submitted.

## Project layout

```
src/yamlflow/
  __init__.py      public API: start_workflow, validate_workflow, Stage, StageOptions, register_stage
  cli.py           the yamlflow command
  errors.py        ConfigError, StageError, ValidationFailed
  rules.py         OneOf / AnyOf / OnlyWhen / RequiredWhen, for option models (public)
  aws_secret.py    Secrets Manager logins and tokens, shared by database, api and email
  actions.py       post actions (sns, email over SMTP) and notify_failure
  model/           what a workflow file is; no Spark needed
    workflow.py      WorkflowConfig, steps, JobConfig, StageConfig and the wiring checks
    loader.py        read local or s3:// files, ${NAME} interpolation, validation
    catalog.py       every stage and option as JSON, for the designer, docs and `yamlflow schema`
  engine/          running it on Spark
    build.py         stages built and checked before Spark starts (build_jobs, validate_workflow)
    run.py           steps, parallel jobs, failures (start_workflow, run_workflow)
    results.py       WorkflowResult, JobRun, StageRun
    session.py       the SparkSession: submit-time settings plus what stages ask for
    context.py       what a running stage can see
  stages/          one module per system; importing the package registers them all
    base.py  registry.py
    files.py (s3)  database/ (stage + JDBC adapters)  iceberg.py (+ catalogs)  api.py  temp.py
    sql.py  transform.py  quality.py (validate)  python.py
  designer/        web UI and docs site (the [designer] extra)
    app.py           routes      document.py   YAML in and out
    engines.py       version picker backend and proxy      site.py   docs export
    static/          app.js, docs.js, common.js (shared schema reading), html, css
tests/unit/        mirrors the package: model/ engine/ stages/ designer/, plus test_rules.py
tests/integration/ the example pipeline against the docker mocks
examples/          example workflows
local/             the local Docker stack (docker-compose.yml): Spark settings and mocks
  spark/             spark-defaults.conf for local runs
  mocks/             postgres/ mysql/ wiremock/ seed data, sample-data/, seed.py (make seed); SMTP is Mailpit
deploy/            production deployment examples (designer with several engine versions)
Dockerfile, docker-compose.yml   in the root, where docker and docker compose look for them
```

## Versions
PySpark is pinned to **4.1.x** because that is the newest Spark line with an Iceberg
runtime (`iceberg-spark-runtime-4.1_2.13:1.12.0`). `hadoop-aws` matches the Hadoop
inside PySpark (3.4.2). The AWS SDK bundle is 2.54.17, newer than Hadoop's own pin,
because Iceberg 1.12's Glue and S3 clients need the `apache5` HTTP client. One SDK
then serves both S3A and Iceberg.
