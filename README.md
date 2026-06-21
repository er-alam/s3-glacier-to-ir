# s3csv2ir

Read a CSV of S3 object keys, retrieve any that live in **Glacier (Flexible
Retrieval)** or **Glacier Deep Archive**, and permanently transition each object
to **Glacier Instant Retrieval (`GLACIER_IR`)** — writing a per-row status
report to an output CSV. Built on the AWS SDK for Go v2.

Once an object reaches `GLACIER_IR` it will not silently revert to a colder
tier: before doing any work the tool inspects each bucket's lifecycle
configuration and **refuses to run** (without `--force`) if a rule would
re-archive the objects you are processing.

## Two-pass nature (why you re-run it)

Glacier and Deep Archive objects are **not directly readable**. Changing an
object's storage class requires first issuing an asynchronous *restore*, waiting
for it to finish, then copying the object onto itself with the new class. So the
tool naturally works in two passes, driven by **re-running it with the same
input CSV**:

| Pass       | What happens                                                              |
|------------|--------------------------------------------------------------------------|
| **Pass 1** | Cold objects get a `RestoreObject` call → `action=RESTORE_INITIATED`.     |
| *(wait)*   | S3 restores the objects (timings below).                                 |
| **Pass 2** | On a later run, restore-complete objects are copied in place to `GLACIER_IR` → `action=COPY_IN_PLACE`, `status=TRANSITIONED_TO_IR`. |

**Recommended workflow:** run once → wait → run again with the same `--input`
→ repeat until every row shows `TRANSITIONED_TO_IR` or `ALREADY_IR`.

### Restore timings (approximate)

| Source        | Tier       | Typical time   |
|---------------|------------|----------------|
| Glacier (FR)  | Expedited  | 1–5 minutes    |
| Glacier (FR)  | Standard   | 3–5 hours      |
| Glacier (FR)  | Bulk       | 5–12 hours     |
| Deep Archive  | Standard   | up to 12 hours |
| Deep Archive  | Bulk       | up to 48 hours |

### Cost notes

- Each `RestoreObject` plus the retrieved bytes incur retrieval charges; the
  colder the tier and the faster the speed, the more expensive.
- `Expedited` is the priciest and is **not available for Deep Archive**.
- **Prefer `--tier Bulk` for large batches** — it is the cheapest retrieval
  option. There are also per-request charges for Head/Restore/Copy, so a large
  CSV means a large request bill regardless of tier.

## Input CSV

Header row required; an optional third `version_id` column is supported for
versioned buckets. Blank lines and lines starting with `#` are skipped.

```csv
bucket,key,version_id
my-bucket,path/to/file1.pdf
my-bucket,path/to/file2.zip,3HL4kqtJvjVBH40Nrjfkd
# this line is ignored
my-other-bucket,archive/2023/data.tar
```

## Output CSV

Written incrementally and **flushed after every row**, so progress survives a
crash or `Ctrl-C`.

```csv
bucket,key,version_id,original_storage_class,action,status,restore_expiry,error,processed_at
my-bucket,path/to/file1.pdf,,GLACIER,RESTORE_INITIATED,IN_PROGRESS,,,2026-06-21T10:15:30Z
my-bucket,path/to/file2.zip,,GLACIER,COPY_IN_PLACE,TRANSITIONED_TO_IR,,,2026-06-21T10:15:31Z
my-bucket,path/to/file3.txt,,GLACIER_IR,NONE,ALREADY_IR,,,2026-06-21T10:15:31Z
my-other-bucket,archive/2023/data.tar,,DEEP_ARCHIVE,RESTORE_IN_PROGRESS,IN_PROGRESS,2026-06-22T08:00:00Z,,2026-06-21T10:15:32Z
```

### `action` vs `status`

The report separates *what the tool did* (`action`) from *the resulting state*
(`status`):

| action               | meaning                                            |
|----------------------|----------------------------------------------------|
| `NONE`               | nothing to do (already IR, or a failed Head)       |
| `RESTORE_INITIATED`  | a `RestoreObject` call was just issued             |
| `RESTORE_IN_PROGRESS`| a previously-issued restore is still ongoing       |
| `COPY_IN_PLACE`      | copied onto itself into `GLACIER_IR`               |

| status               | meaning                                            |
|----------------------|----------------------------------------------------|
| `ALREADY_IR`         | object was already `GLACIER_IR` — **terminal**     |
| `IN_PROGRESS`        | restore initiated or ongoing; re-run later         |
| `TRANSITIONED_TO_IR` | restore complete and copy succeeded — **terminal** |
| `SKIPPED`            | storage class needs no action (reserved)           |
| `FAILED`             | an AWS error occurred; see the `error` column      |

> The prompt's enum mixes these two axes; this tool keeps them as separate
> columns, matching the example output exactly.

## Usage

```sh
go build ./...                 # verify it compiles
make build                     # produces bin/s3csv2ir

# Pass 1 — kick off restores
s3csv2ir --input keys.csv --output report.csv --tier Bulk --restore-days 3 --workers 20
#Windows
.\bin\s3csv2ir --input keys.csv --output report.csv --tier Bulk --restore-days 3 --workers 20

# ...hours later, re-run with the SAME input. Completed restores become IR.
s3csv2ir --input keys.csv --output report.csv --tier Bulk
# repeat until the summary shows 0 IN_PROGRESS rows.
```

### Flags

| Flag             | Default    | Description                                                |
|------------------|------------|------------------------------------------------------------|
| `--input`        | *required* | Path to the input CSV.                                     |
| `--output`       | *required* | Path to the output CSV (recreated each run).              |
| `--tier`         | `Standard` | Restore tier: `Standard`, `Bulk`, or `Expedited`.         |
| `--restore-days` | `1`        | Temporary restore window, in days.                        |
| `--workers`      | `10`       | Concurrent workers.                                       |
| `--region`       | *(env)*    | AWS region; falls back to environment/profile.            |
| `--dry-run`      | `false`    | Log actions without calling mutating S3 APIs.             |
| `--force`        | `false`    | Proceed despite offending **or unverifiable** lifecycle rules. |
| `--max-attempts` | `10`       | SDK retry attempts for throttling.                       |

Credentials and region resolve through the standard AWS chain.

### Required IAM permissions

| Action                          | Used for                                              |
|---------------------------------|-------------------------------------------------------|
| `s3:GetLifecycleConfiguration`  | the startup lifecycle safeguard (bucket ARN)          |
| `s3:GetObject`                  | `HeadObject` and the source read of the self-copy     |
| `s3:GetObjectVersion`           | only when the `version_id` column is used             |
| `s3:RestoreObject`              | Pass 1 (initiating restores)                          |
| `s3:PutObject`                  | Pass 2 (copy-in-place writes the new IR object)       |

Grant the bucket ARN (`arn:aws:s3:::my-bucket`) for the lifecycle action and the
object ARN (`arn:aws:s3:::my-bucket/*`) for the rest. If objects are encrypted
with SSE-KMS, also grant `kms:Decrypt` and `kms:GenerateDataKey` on the key.

## Per-row logic

For each row: `HeadObject` reads the storage class and `x-amz-restore` header.

- `GLACIER_IR` → `action=NONE`, `status=ALREADY_IR`.
- `GLACIER` / `DEEP_ARCHIVE`:
  - no restore header → `RestoreObject` (`RESTORE_INITIATED` / `IN_PROGRESS`);
    `RestoreAlreadyInProgress` is treated as success.
  - `ongoing-request="true"` → `RESTORE_IN_PROGRESS` / `IN_PROGRESS`.
  - `ongoing-request="false"` → `CopyObject` self → IR (`COPY_IN_PLACE` /
    `TRANSITIONED_TO_IR`), with `restore_expiry` recorded.
- Other classes (`STANDARD`, `STANDARD_IA`, `ONEZONE_IA`,
  `INTELLIGENT_TIERING`, `REDUCED_REDUNDANCY`) → copy in place to IR.

Any AWS error is captured in the `error` column with `status=FAILED`; the loop
never aborts. An `InvalidObjectState` on the copy (restore expired or never
completed) is reported as `IN_PROGRESS` so a later run retries.

> **Note:** the self-copy is a single `CopyObject`, which supports objects up to
> 5 GB. Larger objects require multipart copy and are out of scope here.

## Concurrency model

```
CSV reader ──▶ rows chan ──▶ [ N worker goroutines ] ──▶ results chan ──▶ single writer goroutine ──▶ output.csv
```

- One **reader** goroutine streams input rows into a buffered channel.
- `--workers` **worker** goroutines process rows concurrently.
- One **dedicated writer** goroutine owns the output file (channel-of-rows
  pattern), so writes are serialized and lock-free, and flushed per row.
- Everything is coordinated by `errgroup` with a `context.Context` cancelled on
  `SIGINT`/`SIGTERM`; on shutdown, in-flight results are drained and the CSV is
  flushed and closed.
- The SDK runs in **adaptive retry mode** (exponential backoff with jitter plus
  client-side throttle handling for `SlowDown` / `RequestLimitExceeded`).

## Lifecycle safeguard

Before processing, the tool groups the input by bucket and calls
`GetBucketLifecycleConfiguration` for each. **Lifecycle configuration is never
modified.** Three outcomes:

- **No offending rule** (or no lifecycle config at all) → proceeds normally.
- **An enabled rule transitions to `GLACIER`/`DEEP_ARCHIVE`** and its prefix
  matches a key you are processing → prints a prominent stderr warning and
  **aborts unless `--force`** is given.
- **The lifecycle config can't be read (`AccessDenied`, 403)** → the safeguard
  cannot be verified for that bucket. The tool warns and **aborts unless
  `--force`**; it does *not* hard-fail the run. To verify properly instead of
  overriding, grant `s3:GetLifecycleConfiguration` (see IAM table above). A
  non-403 error (e.g. throttling, networking) is still fatal.

So `--force` means "proceed even though a rule would re-archive these objects, or
even though I couldn't confirm none will." Use it only when you know the bucket
has no rule that would move these keys back to a colder tier.

## Project layout

```
.
├── main.go                  # CLI wiring, AWS config, lifecycle check, summary
├── internal/
│   ├── csvio/               # input reader + serialized, flush-per-row writer
│   ├── s3ops/               # Head / Restore / CopyToIR behind a mockable interface
│   ├── lifecycle/           # bucket lifecycle inspection
│   └── worker/              # per-row decision logic + reader/worker/writer pipeline
├── Makefile
└── README.md
```

## Development

```sh
make test     # go test
make vet
make lint     # golangci-lint if installed, else go vet
make fmt
```

All S3 access sits behind small interfaces, so the decision logic, CSV I/O,
restore-header parsing, and lifecycle scanning are covered by table-driven unit
tests with no network access.
