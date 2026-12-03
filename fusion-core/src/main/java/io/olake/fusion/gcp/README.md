# BigLake / GCS support (`io.olake.fusion.gcp`)

Per-catalog Google Cloud credentials for BigLake (Iceberg REST) and other GCS-backed catalogs: the user
pastes a service account JSON once in the catalog form, and Fusion uses it for the catalog login and GCS
access. Nothing is mounted into the Fusion container or the optimizer pods.

This README also tracks the status of the BigLake work: what changed, what is pending, and the test plan.

## Problem

Fusion could not manage BigLake catalogs. Registering one failed with
`401 Request is missing required authentication credential` — requests reached BigLake with no token:

1. Fusion was on Iceberg 1.7.2: it ignores `rest.auth.type` (AuthManager arrived in 1.8) and had no
   `GoogleAuthManager` (1.10), `GCSFileIO`, or Google client libraries.
2. olake-ui did not forward the BigLake form fields (service account JSON, project ID, scopes) to Fusion.

## How it works

| Who | Talks to | Credentials |
|---|---|---|
| Fusion server (plan, commit, sync, SQL terminal) | BigLake REST + GCS metadata files | the catalog's service account key |
| Optimizer Spark driver | Fusion only | none |
| Optimizer executors | GCS data files only | a short-lived access token carried in the task |

```
catalog form (service account JSON)
  → olake-ui → catalog property fusion.gcp.service-account-json (masked when read back)
  → Fusion: GcpCredentials.applyCatalogCredentials()
       • key → owner-only file → gcp.auth.credentials-path   (GoogleAuthManager, REST login)
       • io-impl = FusionGCSFileIO, credentials kept in server memory (auto-refresh)
  → optimizing task: SerializableTable carries the table FileIO
       • FusionGCSFileIO serializes as a token-only form (fresh token, no key)
       • executors: plain GCSFileIO with that token
```

- **`GcpCredentials`** — reads the key from catalog properties, writes it to a per-catalog file
  (`0600`, directory `0700`) for `gcp.auth.credentials-path` (Iceberg 1.10 only accepts a path), registers
  the catalog's credentials in server memory, sets `io-impl`, and removes both when the catalog is dropped.
  Invalid keys are rejected without echoing the input.
- **`FusionGCSFileIO`** — `GCSFileIO` that uses the catalog's credentials on the server. When serialized
  (a task polled by an optimizer, or a process persisted for restart recovery) it writes a token valid for
  at least 50 minutes and no key. Fusion serializes a task's input when an optimizer polls it, so every task
  and retry starts with a fresh token. Deserialized on the server it reattaches to the catalog's
  credentials; on an executor it becomes a plain `GCSFileIO` with the token.

Tasks are capped by `task-execute-timeout` (1h by default). A task whose token expires fails before
commit (the server commits) and is retried with a fresh token.

## Changes

### Dependency upgrade

| File | Change | Why |
|---|---|---|
| `pom.xml` | Iceberg 1.7.2 → 1.10.0; Parquet 1.15.2 → 1.16.0; RoaringBitmap 1.0.1 → 1.3.0; manage `iceberg-gcp`, `iceberg-gcp-bundle`, `zstd-jni` 1.5.7-3 | GoogleAuthManager / GCSFileIO; Parquet 1.16 is required by Iceberg 1.10 (`VariantLogicalTypeAnnotation`) and brings `jts-core` |
| `fusion-core/pom.xml` | add `iceberg-gcp`, `iceberg-gcp-bundle` | used by AMS and the Spark optimizer |
| `fusion-optimizer/fusion-optimizer-spark/pom.xml` | also relocate `shaded.parquet` | Spark's Parquet 1.13 copy of fastutil won on the classpath → `NoSuchMethodError: LongList.of()` closing data files |
| `docker/optimizer-spark/Dockerfile` | replace Spark's Avro 1.11 with 1.12.0 | Iceberg 1.10 needs it; with 1.11 `BaseFile`'s serialVersionUID differed from AMS → `InvalidClassException` deserializing tasks |

### Per-catalog credentials

| File | Change |
|---|---|
| `fusion-core/.../gcp/GcpCredentials.java` (new) | see above |
| `fusion-core/.../gcp/FusionGCSFileIO.java` (new) | see above |
| `fusion-core/.../utils/CatalogUtil.java` | `withIcebergCatalogInitializeProperties()` applies the credentials hook (normal catalogs and Test connection) |
| `fusion-ams/.../terminal/TerminalManager.java` | SQL terminal (used by the UI to save table settings) gets the same setup; the raw key is left out because session settings are echoed in the terminal output |
| `fusion-ams/.../dashboard/controller/CatalogController.java` | key masked in catalog detail; a masked/empty key on update keeps the stored key |
| `fusion-ams/.../dashboard/controller/TableController.java` | key masked in the catalog list |
| `fusion-ams/.../catalog/DefaultCatalogManager.java` | `dropCatalog` removes the credentials; **update fix**: validate against stored metadata without loading the old catalog, so a catalog whose stored settings no longer work (e.g. missing or expired credentials) can be fixed by editing it |
| `fusion-core/src/test/.../gcp/TestFusionGCSFileIO.java` (new) | 7 unit tests |

### olake-ui (separate branch)

| File | Change |
|---|---|
| `server/internal/services/optimization/mapper.go` | BigLake: forward the JSON (`fusion.gcp.service-account-json`), scopes (`gcp.auth.scopes`) and project (`header.x-goog-user-project`); map them back when editing |
| `server/internal/constants/constants.go` | property-name constants |
| `server/internal/services/optimization/mapper_biglake_test.go` (new) | 3 unit tests |
| `ui/.../catalogs/services/catalogService.ts` | 30 s timeout for create/update catalog (BigLake Test connection ≈ 12 s; default 10 s) |

## Verified

Against a BigLake gcs-bucket catalog (end-user credentials), with **no key mounted anywhere**:

- wrong JSON rejected without echoing it, nothing stored; valid JSON saves (Test connection OK)
- key rotation through the UI (different service account) replaces the stored key
- catalog loads from the stored key after a Fusion restart; key file is `0600`
- optimizer pods have no GCP environment variables or secrets
- table settings saved from the UI through the SQL terminal
- snapshot expiry: age + minimum-count rules, no files deleted
- Lite compaction: 12 small files → 1 in a partition, data identical before and after
- unit tests: `TestFusionGCSFileIO` (7), olake-ui BigLake mapper (3)

## Pending

### This change
- GCP Project ID and Scopes arrived empty when saving from the UI — check whether the form sends them.
- Hardening: issue executor tokens with a storage-only scope (`devstorage.read_write`) instead of
  `cloud-platform`, so a leaked executor token cannot call BigLake.
- Open the PRs (Fusion → `staging`, olake-ui → `master`).

### Team decisions
- v0: store the JSON per catalog. v1: service account impersonation (user gives a service account email
  and grants Fusion's identity `roles/iam.serviceAccountTokenCreator`; no key stored).
- Encryption at rest: Fusion stores catalog secrets in plain text by default (`shade.identifier: default`),
  S3 keys included.
- Token renewal: renew at hand-off + retry (v0) vs. a refresh endpoint
  (`gcs.oauth2.refresh-credentials-endpoint`) for very long tasks.
- Vended credentials: out of scope. If added later, send `X-Iceberg-Access-Delegation` only when the
  catalog is configured for it (the existing `feat/add-gcs-support-in-fusion` branch always sends it).

### Found along the way (not caused by this change)
- `staging` logs nothing: the dist ships `log4j-slf4j-impl` (SLF4J 1.x) with `slf4j-api` 2.0.17
  (“NOP logger”). Released images only worked because the removed Flink optimizer jar carried an SLF4J 2
  binding. Fix: ship `log4j-slf4j2-impl`.
- The catalog list endpoint returns S3 secret keys in plain text (only the GCP key is masked here).
- Fusion exits (code 56) after a laptop sleep: the SQL terminal's local Spark loses its heartbeat and exits
  the JVM. Setting the terminal's `spark.driver.host`/`bindAddress` to `127.0.0.1` should avoid it.
- Catalog errors show full Java stack traces in the UI.
- Paimon Spark extension built for the wrong Scala version (`scala/Serializable` warning).
- Failed compaction runs leave orphan data files; orphan-file cleanup is off by default.

## Test plan

Status: ✅ done · ☐ pending

### Credentials
| # | Case | Expected | Status |
|---|---|---|---|
| C1 | Create catalog with valid JSON | saves; Test connection OK | ✅ |
| C2 | Create/update with invalid JSON | rejected, input not echoed, nothing stored | ✅ |
| C3 | Update other fields, key left masked | stored key kept | ☐ |
| C4 | Rotate key (new JSON) | new key used | ✅ |
| C5 | Read catalog via UI/API | key shown as `********` (detail and list) | ☐ |
| C6 | Delete catalog | key file and in-memory credentials removed | ☐ |
| C7 | Fusion restart | catalog loads from stored key | ✅ |
| C8 | Key without bucket permission | Test connection fails with a clear 403 | ☐ |
| C9 | Multi-bucket `bl://` catalog with Project ID | works | ☐ |
| C10 | Serialized task contains no key | token only | ✅ unit / ☐ live |
| C11 | Task longer than the token lifetime | fails before commit, retried with a fresh token | ☐ |
| C12 | Two BigLake catalogs, different service accounts | each uses its own key | ☐ |

### Snapshot expiry
| # | Case | Expected | Status |
|---|---|---|---|
| E1 | Nothing old enough (7d, min 30) | 0 removed, SUCCESS | ✅ |
| E2 | Age and count satisfied (1h, min 10, 11 snapshots) | oldest removed | ✅ |
| E3 | Min count blocks (exactly 10, all old) | 0 removed | ☐ |
| E4 | Age blocks (25 snapshots, all < 1h) | 0 removed | ☐ |
| E5 | Mixed ages (12 old + 8 new, min 10) | only the oldest 10 removed | ☐ |
| E6 | Current snapshot always kept | yes | ☐ |
| E7 | Min count below 10 in the UI | rejected | ☐ |
| E8 | Invalid duration (`abc`, `-1h`, `0`) | run FAILED with a config error | ☐ |
| E9 | Units `m` / `h` / `d` | cut-off in the log matches | ☐ |
| E10 | Settings changed between runs | next run uses the new values | ☐ |
| E11 | Cron Never / `snapshot-expire.enabled=false` | no runs | ✅ / ☐ |
| E12 | `* * * * *` | one run per minute, no overlap | ✅ |
| E13 | Cron time zone | UTC | ✅ |
| E14 | Data unchanged, no files deleted | yes | ✅ |
| E15 | Time travel to a removed snapshot fails; a kept one works | yes | ☐ |
| E16 | Tagged/branched snapshot not removed (auto-create-tags is on) | kept | ☐ |
| E17 | Concurrent Spark write during expiry | both succeed | ☐ |
| E18 | Expiry and compaction at the same time | both commit | ☐ |
| E19 | Fusion restart during a run | run FAILED, next run OK | ☐ |
| E20 | Credentials broken during a run | FAILED with a clear error, recovers | ☐ |
| E21 | Expiry after compaction | pre-compaction snapshots removable; their files become orphans | ☐ |
| E22 | Run History / Logs in the UI | status, counts, “no file deleted” | ☐ |

### Compaction
| # | Case | Expected | Status |
|---|---|---|---|
| P1 | Lite on ≥ 12 small files | → 1 file, data identical | ✅ |
| P2 | Lite with no credentials in pods | → 1 file, data identical | ✅ |
| P3 | Full on a partitioned table | one file per partition | ☐ |
| P4 | Medium with merge-on-read delete files | deletes applied | ☐ |
| P5 | Failed task | no committed change; orphan files only | ✅ |
| P6 | Below threshold (< 12 small files) | no task planned | ☐ |
