# AGENTS.md

Guidance for AI coding agents and developers working on **BeamFoundry Rays Data Mongo** (`github.com/BeamFoundry/rays-data-mongo`).

## Project Overview

**Rays Data Mongo** is the official MongoDB integration for the **BeamFoundry Rays** IoC framework, built on the official MongoDB Go driver (`go.mongodb.org/mongo-driver`). It provides:

- **Auto-generated repository query methods** inspired by Spring Data MongoDB (parsed at container startup from `func` fields on structs embedding `MongoRepository[T, K]`), supporting nested document paths, BSON/JSON struct tags, and variadic `...MongoQueryFunc` scopes.
- **Fluent `MongoClientBuilder`** (`pkg/tx`) to construct one or more `*mongo.Client` and `*mongo.Database` Beams inside standard Rays `Configuration` structs without global `ConfigurationProperties`.
- **Goroutine-local (`ThreadLocal`) transactions** backed by `github.com/timandy/routine` and coordinated through Rays's core `TransactionManager`, including per-`*mongo.Client` session sharing and multi-database routing by entity/repository type or runtime `context.Context`.
- **Immutable `*MongoQuery` & composable `MongoQueryFunc` helpers** (`pkg/core`, `pkg/util`) for pagination, limits/skips, sorting, projections, BSON filters, index hints, collation, `Distinct`, and `Aggregate` pipelines.
- **Centralized `slog` logging** via `MongoLogSink` (`pkg/util`), with a default `options.LogSink` Beam auto-registered by `internal/autoconfig` and command payload logging disabled by default.
- **Optional OpenTelemetry auto-configuration** in the separate `pkg/contrib/otel` Go module.
- **Repository-level caching** via `github.com/BeamFoundry/rays-cache` (`v0.1.0-rc.1`, `pkg/repo`): opt-in `Cacheable` entity/query caching, `ExistsById` cache fast path, derived `deleteBy...` auto-invalidation, standalone `@:"CacheEvict"` triggers, and Rays `TransactionManager` `AfterCommit` / partial-commit coordination.

- **Go version:** `1.27.2` (root module), `1.27` (`pkg/contrib/otel`)
- **Core dependencies:** `github.com/BeamFoundry/rays` (`v0.6.0-rc.5`), `github.com/BeamFoundry/rays-cache` (`v0.1.0-rc.1`), `go.mongodb.org/mongo-driver` (`v1.17.10`), `github.com/timandy/routine`, plus `github.com/testcontainers/testcontainers-go` and `testcontainers-go/modules/mongodb` for integration tests.

## Repository Layout

This is a **multi-module Go repository** (plus a Hugo documentation site):

```text
.
├── rays_data_mongo.go               # Root entrypoint (package rays_data_mongo); blank-import registers internal/autoconfig, pkg/core, pkg/tx
├── internal/autoconfig/
│   ├── autoconfig.go                # MongoAutoConfig: registers default options.LogSink and Prototype MongoTransactional (ConditionalOnMissingBeam)
│   └── autoconfig_test.go           # Ginkgo specs for autoconfig and custom Beam override behavior
├── pkg/core/
│   ├── repository.go                # MongoRepository[T, K], MongoRepositoryInterface, CollectionNamer, resolver/context helpers, CRUD, caching hooks, Save/SaveAll, EnsureIndexes
│   ├── cache.go                     # BSON _id extractor, cross-DB region collision registry, standalone @:"CacheEvict" and load-context helpers
│   ├── query.go                     # Immutable *MongoQuery executor (Find, First, Count, Exists, Delete, Distinct, Aggregate), MongoQueryFunc, filter copy & operators
│   ├── query_builder.go             # Method-name parser, BSON/JSON struct-tag discovery, validation, DNF filter compilation, reflect.MakeFunc binding
│   ├── export_test.go               # Exposes unexported helpers to external core_test specs
│   ├── core_suite_test.go           # Ginkgo + Testcontainers (MongoDB rs0 replica set) repository/CRUD/query/transaction/multi-DB tests
│   ├── cache_test.go                # Ginkgo repository caching, eviction, tx-awareness, partial-commit, and helper unit tests
│   └── coverage_test.go             # Unit and edge-case tests in core_test for 100% statement coverage
├── pkg/tx/
│   ├── client_builder.go            # MongoClientBuilder: fluent *mongo.Client / *mongo.Database builder with ping verification and safe defaults
│   ├── transaction.go               # MongoSession (implements context.Context), MongoTransactional, MongoTransactionalManager
│   ├── export_test.go               # Exposes unexported helpers to external tx_test specs
│   ├── tx_suite_test.go             # Ginkgo suite entrypoint for pkg/tx
│   └── tx_test.go                   # Ginkgo specs for MongoClientBuilder, MongoSession, and MongoTransactionalManager
├── pkg/util/
│   ├── logging.go                   # MongoLogSink: adapts Rays Logging to mongo-driver options.LogSink
│   ├── logging_test.go              # Ginkgo specs for MongoLogSink
│   ├── query_func.go                # Built-in MongoQueryFunc helpers (Paginate, WithLimit, WithSkip, OrderByAsc/Desc, WithSelect/Omit, Combine, etc.)
│   └── query_func_test.go           # Ginkgo specs for query helpers
├── pkg/contrib/otel/                # Independent Go module: github.com/BeamFoundry/rays-data-mongo/pkg/contrib/otel
│   ├── go.mod / go.sum
│   ├── otel.go                      # MongoOtelConfiguration, MongoOtelCustomizer, ClientOptionsCustomizer
│   └── otel_test.go                 # Ginkgo specs for OTel CommandMonitor auto-configuration
├── docs/                            # Hugo site (hugo-book theme); source in docs/content/docs/
├── scripts/
│   ├── check-coverage.awk           # Enforces exact 100% statement coverage (no rounding)
│   └── release-preflight.sh         # Pre-release / release verification across main and next branches
├── Makefile                         # Primary dev, lint, test, coverage, cross-build, and release entrypoints
└── .golangci.yml                    # golangci-lint v2 configuration (shared by root and pkg/contrib/otel)
```

## Architecture & Key Internals

### 1. Auto-Configuration & Logging (`rays_data_mongo.go`, `internal/autoconfig`, `pkg/util/logging.go`)

- Consumers blank-import `_ "github.com/BeamFoundry/rays-data-mongo"`, which initializes `internal/autoconfig`, `pkg/core`, `pkg/tx`, and `rays`.
- **`MongoAutoConfig`** registers two default Beams guarded by `ConditionalOnMissingBeam` (any custom user-defined Beam takes precedence):
  - **`MongoLogSink`**: returns `options.LogSink` backed by `util.MongoLogSink{}.New().WithLogger(this.logger)`.
  - **`MongoTxManager`**: exposes a Prototype `MongoTransactional` method returning `MongoTransactionalManager{}.New()`.
- **`MongoLogSink`** maps driver verbosity levels (`level <= 1` -> `Debug`, `level > 1` -> `Trace`) and forwards driver errors to `Logging.Error`. `WithLogger` must be called before handing the sink to the driver (not swapped dynamically at runtime).

### 2. Client Construction (`pkg/tx/client_builder.go`)

- **`NewMongoClientBuilder()`** defaults to `127.0.0.1:27017` and `10s` connect/server-selection timeouts (preserving URI-specified timeouts unless explicitly overridden by builder setters).
- **`WithLogSink`** disables command payload logging by default (`LogLevel(0)`) to avoid leaking sensitive query parameters; call **`WithCommandLogging(true)`** to opt into debug-level command logging.
- **`Build` / `BuildDatabase`** connects, verifies reachability with `Ping`, and disconnects cleanly on ping failure, returning Rays `MongoConnectionError`.
- **`WithOptions`** provides an escape hatch to mutate `*options.ClientOptions` (e.g., installing an OpenTelemetry monitor via `otel.ClientOptionsCustomizer`).

### 3. Repository & Auto-Generated Queries (`pkg/core`)

- **`MongoRepository[T, K]`** embeds Rays `Repository`, injects `TransactionManager`, `MongoTransactional`, `Logging`, and optional `map[string]cachecore.CacheManager` (pure-pointer `map` preserves optimal `govet` `fieldalignment` on embedding repositories), implements `MongoRepositoryInterface[T, K]`, and exposes `EntityType() reflect.Type` and `Cache() *repo.RepositoryCache[T, K]`.
- **Repository-level caching (`pkg/core/cache.go`, `pkg/core/repository.go`):**
  - Opt-in by embedding `cachecore.Cacheable` in a repository struct; uncached repositories incur zero overhead (`Cache() == nil`).
  - `PostConstruct` fails fast on malformed tags, read-caching tags on `deleteBy...`, invalid standalone `@:"CacheEvict"` signatures (including non-nilable struct errors), cache/wrapper setup errors, cross-database region collisions keyed by `(*mongo.Client, databaseName)`, or combining `Cacheable` with `MongoTransactionalResolver`. Missing `CacheManager` logs a warning and runs uncached (with safe no-op standalone evict triggers).
  - `FindById` uses `EntityCache().GetOrLoad` with merged provider/loader context (retaining any active `mongo.Session`), never negative-caches DB/session errors (`dbLoadError`), and falls back to MongoDB on cache backend errors. `ExistsById` uses `RepositoryCache.ExistsById`; `FindAll`/`Count` remain uncached.
  - `buildIDExtractor` matches MongoDB BSON `_id` rules (treating `NilObjectID`, nil pointers, and `omitempty` zero values as unextractable, while extracting explicit non-`omitempty` zero values).
  - Derived `deleteBy...` queries are never read-cached: untagged fields auto-invalidate (`InvalidateAll`), `@:"CacheSkip"` skips invalidation, and `@:"CacheEvict{...}"` runs targeted eviction. Partial and ambiguous (`UnknownTransactionCommitResult` / `commitPending`) multi-client commits track per-session commit outcomes via `MongoTransactionalManager.MarkPartialCommitHook` and invalidate affected caches in `AfterRollback`.
- **Collection resolution:** Uses `CollectionNamer` (`CollectionName() string`, value or pointer receiver) if implemented on `T` and non-empty; otherwise pluralizes `CaseUtils(entity.Name()).SnakeCase()` (fallback `"documents"` for anonymous structs).
- **`Save` / `SaveAll` `_id` semantics (`pkg/core/repository.go`):**
  - Inspects the collection's internal BSON registry and `options.BSONOptions` (including `UseJSONStructTags`) to marshal documents consistently with driver configuration.
  - Supports shallowest-wins `_id` discovery across direct fields and `bson:",inline"` structs (including nil inline struct pointers).
  - If serialized BSON contains a non-zero `_id`, performs an upsert via `ReplaceOne(..., SetUpsert(true))` (or `ReplaceOneModel` in `BulkWrite`).
  - If `_id` is omitted or zero `primitive.ObjectID` / nil `*primitive.ObjectID`, generates a `primitive.NewObjectID()`, verifies the serialized document retains that exact ID, and inserts. Non-ObjectID `_id` fields omitted from BSON fail with `IllegalArgumentError` without writing, while explicit zero values are upserted as-is.
  - Captures pointer/ID snapshots (`entityMutation`) and rolls back in-memory mutations if validation or marshaling fails before writing to MongoDB.
- **Dynamic query binding (`pkg/core/query_builder.go`):**
  - During `PostConstruct(parent any)`, `MongoRepository` scans all `func` fields on the embedding struct, compiles each with `mongoQueryBuilder[T, K].Build`, unprotects unexported fields via `UnprotectValue`, and assigns a `reflect.MakeFunc` wrapper.
  - Note: If `Build` returns an error for a field, `PostConstruct` logs it (`err.LogError()`) and continues without binding that field (leaving it `nil`).
- **Method grammar:** `[Prefix][Subject]By[Conditions][OrderBy[SortRules]]`
  - **Prefixes:** `Find` / `Query` / `List` / `Stream` (find queries), `Count` (`int64`), `Exists` (`bool`), `Delete` (`Error`, `int64`, or `(int64, Error)`).
  - **Field discovery:** Recursively inspects exported fields respecting `bson:"..."` (and `json:"..."` when `UseJSONStructTags` is enabled), `bson:"-"`, and `bson:",inline"`. Nested structs (excluding `primitive.ObjectID`, `time.Time`, `encoding.TextUnmarshaler`, and `bson.Marshaler`) are flattened into camelCase paths mapped to dotted BSON paths (e.g., `AddressCity` -> `address.city`). Longest field names match first.
  - **Supported operators:** implicit/`Is`/`Equals`, `Not` (`$ne`), `GreaterThan`/`After` (`$gt`), `LessThan`/`Before` (`$lt`), `GreaterThanOrEqual` (`$gte`), `LessThanOrEqual` (`$lte`), `IsNull`/`Null`, `IsNotNull`/`NotNull`, `Between` (`$gte` + `$lte`, 2 args), `Like`/`NotLike` (anchored SQL `%`/`_` -> regex with escaping), `Regex`/`Matches`/`NotRegex`, `Containing`/`NotContaining`, `StartingWith`, `EndingWith` (regex-escaped), `In`/`NotIn` (`$in`/`$nin`), `True`/`IsTrue`, `False`/`IsFalse`.
  - **Optional trailing `...MongoQueryFunc`:** Supported on derived query signatures.
  - **Return types (find queries):** `*T`, `[]T`, `Optional[*T]`, `Stream[T]` (buffers matching documents via `Find` before creating the `Stream`), `*MongoQuery`, plus optional second `lang.Error`.
  - **Miss vs. error behavior:** Derived single-row queries returning `Error` yield `NotFoundError` (wrapping `mongo.ErrNoDocuments`) on miss and `MongoError` on DB error. Single-row lookups without an `Error` return (`FindById`, or `findBy...` returning `*T` / `Optional[*T]`) do not treat `mongo.ErrNoDocuments` as a transaction error, whereas DB/session errors are reported to `MongoTransactional.SetError`.
- **Immutable `*MongoQuery` (`pkg/core/query.go`):**
  - Builder methods clone the query and deep-copy filter maps/slices/pointers (`copyFilter`) so shared base scopes cannot be mutated accidentally.
  - Conditions combine in **Disjunctive Normal Form** (`$or` of `$and` groups).
  - `Order` rejects multi-key `bson.M` / `map[string]any` (requiring `bson.D` for deterministic sort key order).
  - Explicit `Limit(0)` short-circuits `Find` (empty slice), `First` (`NotFoundError`), `Count` (`0`), and `Exists` (`false`) without querying unbounded documents.
  - `Distinct` converts driver return values into the target slice element type with strict numeric range and fractional-float-to-integer checks.
  - Terminal errors report through `newQueryErrorReporter` to the `MongoSession` captured at query creation (or rebound via `WithContext`).

### 4. ThreadLocal Transactions & Multi-DB Routing (`pkg/tx`, `pkg/core`)

- **Architectural split:**
  - **Application services** inject Rays core `TransactionManager` (`github.com/BeamFoundry/rays/pkg/core`) to bind request context (`SetContext` / `ClearContext`) and control transactions (`Transactional`, or manual `Start` / `Commit` / `Rollback` / `End`).
  - **Repositories** inject `MongoTransactional` (`Transactional[MongoSession]`), implemented by `MongoTransactionalManager` (which intentionally has no Stereotype so multiple instances can be constructed via `Configuration` Beams).
  - MongoDB multi-document transactions require a replica set or sharded cluster (including single-node replica sets such as `rs0`).
- **Per-goroutine, per-client session stacking (`pkg/tx/transaction.go`):**
  - `MongoTransactionalManager` maintains `activeSessions[routine.Goid()][*mongo.Client][]*MongoSession` protected by a mutex.
  - Repositories resolving to the **same** `*mongo.Client` on a goroutine (even across different `*mongo.Database` names) automatically share the active `mongo.Session` transaction.
  - Repositories resolving to **different** `*mongo.Client` clusters enlist independently in `TransactionManager` for best-effort coordination (not atomic 2PC).
  - `Get()` lazily enlists in `TransactionManager` when `IsActive()` is true, or returns an ambient `MongoSession` wrapping `txManager.GetContext()`.
  - `MongoSession` implements `context.Context` directly, validates lifecycle state (`ended`, `err`, `commitPending`, `aborted`, `committed`), retries `CommitTransaction` with a fresh 10s context when `UnknownTransactionCommitResult` occurs on a canceled context, and uses bounded 10s cleanup contexts for `AbortTransaction` and `EndSession`.
- **Multi-DB routing helpers (`pkg/core/repository.go`):**
  - **Type splitting:** Inside a Prototype `Database(ctx context.Context) *mongo.Database` method, call `MongoEntityTypeFromContext(ctx)` or `MongoRepositoryTypeFromContext(ctx)` to route by entity `T` or repository type.
  - **Context splitting (multi-tenancy):** Implement `MongoTransactionalResolver` (`MongoTransactional(ctx context.Context) MongoTransactional`) on a repository (typically backed by `Foundry[MongoTransactional]`). `MongoRepository` caches resolved instances per goroutine in `txCache` when the context value is comparable.

### 5. Query Helpers (`pkg/util/query_func.go`)

- All helpers return `MongoQueryFunc` (`func(*MongoQuery) *MongoQuery`) and compose via `Combine(...)`.
- Notable semantics:
  - `Paginate(page, pageSize)` is 1-indexed, defaults non-positive values (`page = 1`, `pageSize = DefaultPageSize` = `10`), and guards against `int64` multiplication overflow by attaching `PaginationOverflowError` via `q.AddError(...)`.
  - `WithLimit(0)` / `Limit(0)` enforces zero results for `Find`, `First`, `Count`, and `Exists`.
  - `WithSkip(0)` / `WithOffset(0)` clears any previously set skip.
  - `WithOr(B)` after `WithWhere(A)` combines as `A OR B`; `WithOr(B, C)` appends `AND (B OR C)`.

### 6. OpenTelemetry Submodule (`pkg/contrib/otel`)

- Separate Go module (`github.com/BeamFoundry/rays-data-mongo/pkg/contrib/otel`) to keep OpenTelemetry dependencies out of the root module.
- **`MongoOtelConfiguration`** registers a default `*event.CommandMonitor` Beam (`ConditionalOnMissingBeam`) backed by `otelmongo.NewMonitor`:
  - Reads `rays.data.mongo.otel` (`commandAttributeDisabled`, defaulting to `true` when omitted so command payloads are not emitted to spans by default). Non-`KeyNotFoundError` config errors are returned.
  - Applies the container's `Optional[oteltrace.TracerProvider]` when present and invokes all injected `MongoOtelCustomizer` Beams last.
- **`ClientOptionsCustomizer(monitor)`** returns a callback compatible with `MongoClientBuilder.WithOptions(...)`.

## Build, Lint & Test Commands

Always prefer `Makefile` targets over raw `go test ./...` because the repository has two Go modules (`root` and `pkg/contrib/otel`) and strict coverage/linting gates. Note that `pkg/core` integration tests require a running **Docker** daemon for `testcontainers-go` (MongoDB replica set `rs0`).

| Command | Purpose |
| :--- | :--- |
| `make validate` | **Primary local verification loop:** runs `pre-commit` (`go fix`, `golangci-lint fmt`), `vet`, `mod-check`, `lint`, and silent `test` on both modules. |
| `make check` (or `make all`) | Read-only quality gate suite: `vet`, `fmt-check`, `fix-check`, `mod-check`, `lint`, `test`. |
| `make test` | Runs Ginkgo v2 with `--race --covermode=atomic` on root and `pkg/contrib/otel`, enforcing **exact 100% statement coverage** via `scripts/check-coverage.awk`. |
| `make coverage` | Prints per-function coverage reports for both modules (regenerating profiles if stale). |
| `make lint` | Runs `golangci-lint run` with `.golangci.yml` on both modules. |
| `make pre-commit` | Mutating source normalization: `make fix` (`go fix ./...`) followed by `make fmt` (`golangci-lint fmt`). |
| `make tidy` | Runs `go mod tidy` in both modules. |
| `make build-check` | Cross-compiles both modules with `CGO_ENABLED=0 GOWORK=off` for `linux/amd64`, `darwin/arm64`, and `windows/amd64`. |
| `make vulncheck` | Runs `govulncheck` across both modules (requires network). |
| `make clean` | Removes generated coverage files. |
| `make prerelease` / `make release` | Runs `scripts/release-preflight.sh` (verifies git branch, clean tree, remote sync, `main`->`next` cherry-pick sync, `go.mod` non-regression, `check`, `build-check`, `vulncheck`). |

> **Workspace note:** `mod-check`, `build-check`, `vulncheck`, and `release-preflight.sh` set `GOWORK=off` so ambient `go.work` files do not mask module boundary or dependency issues.

## Coding Standards & Conventions

### Formatting & Linting (`.golangci.yml`, `.editorconfig`)

- **Indentation:** Tabs in `.go` and `Makefile`; 2 spaces in `.yml`, `.yaml`, `.json`, `.md`; LF line endings.
- **Formatters:** `gofmt`, `gofumpt` (with `extra.group-params: true` and `extra.clothe-returns: true`), and `goimports`. Run `make fmt` or `make pre-commit`.
- **Key enabled linters to keep in mind:**
  - `govet` with `enable-all: true` (includes `fieldalignment`—order struct fields by descending alignment size).
  - `grouper`: single grouped `import (...)` block per file.
  - `forbidigo`: `print`, `println`, `fmt.Print*`, and `http.Default{Client,ServeMux,Transport}` are forbidden.
  - `wrapcheck`: external errors must be wrapped (packages matching `github.com/BeamFoundry/*` are ignored).
  - `nolintlint`: every `//nolint:<linter>` directive **must** name specific linter(s) and include an explanation (`//nolint:revive // reason`).
  - `testpackage` (`skip-regexp: ^$`): test files must use external `*_test` packages (e.g., `core_test`, `tx_test`). Expose unexported helpers for white-box tests via `export_test.go` in the package itself (as done in `pkg/core/export_test.go` and `pkg/tx/export_test.go`).
  - `tagalign` (strict), `tagliatelle` (`json: snake`), `containedctx`, `contextcheck`, `exhaustive`, `errorlint`, `gosec`, `gocritic`, `revive` (`dot-imports` and `receiver-naming` intentionally disabled), `staticcheck`, `ginkgolinter`, `sloglint`, `loggercheck`, `unparam`, `unconvert`, `misspell` (US English).

### Project-Specific Go Idioms

- **Dot imports:** Idiomatic in this codebase for Rays and Rays Data Mongo packages (`. "github.com/BeamFoundry/rays/pkg/core"`, `. "github.com/BeamFoundry/rays/pkg/lang"`, `. "github.com/BeamFoundry/rays-data-mongo/pkg/core"`, etc.).
- **Method receivers:** Consistently named `this` across packages.
- **Rays Stereotypes & errors:** Register stereotypes with a compile-time assertion (`var _, _ = any(&MyType{}).(Stereotype)`), use `@:"Inject"` tags for DI, and return Rays `lang.Error` (`NewError`, `NewWrappedError`) on Rays-integrated APIs.
- **Pure-Go production builds:** All packages must cross-compile with `CGO_ENABLED=0` (`make build-check`).
- **IoC boundary on document models:** MongoDB entities are decoded by `mongo-driver`, not constructed by the Rays container; never place `@:"Inject"` fields on document structs.

### Testing Requirements

- **Exact 100% statement coverage is mandatory** in both the root module and `pkg/contrib/otel`. `scripts/check-coverage.awk` fails `make test` if even a single statement is uncovered (no rounding to `100.0%`).
- **Test style:**
  - Use **Ginkgo v2** + **Gomega** in external `*_test` packages (`core_test`, `tx_test`, `util_test`, `otel_test`; `internal/autoconfig` uses `autoconfig`), paired with `github.com/BeamFoundry/rays/pkg/testing` (`AddBeamFor`, `GetContainer`, `GetBeamScopedInstance`, `GetLogger`).
  - `pkg/core` runs real MongoDB integration tests via `testcontainers-go/modules/mongodb` with a single-node replica set (`container.WithReplicaSet("rs0")`) so multi-document ACID transactions are exercised end-to-end.
  - Keep unit/white-box bridges in `export_test.go` (compiled only during `go test`) so `testpackage` passes while maintaining 100% coverage of internal helpers and error branches.
- **Global state hygiene:** `rays.ApplicationContext()` is process-global. Always disconnect test `*mongo.Client` instances, clean up containers, and reset the Rays container (`DeferCleanup(...)`, `GetContainer().Reset()`) between specs.

## Branching, Commits & Releases

- **Conventional Commits** (`feat:`, `fix:`, `chore:`, `feat!:`, etc.) drive automated versioning via `release-please` (`.github/workflows/release.yml`).
- **Dual-branch model:**
  - `next`: active development and prereleases (`vX.Y.Z-rc.N`, tracked in `.release-please-next-manifest.json`, `skip-changelog: true`).
  - `main`: stable releases (`vX.Y.Z`, tracked in `.release-please-manifest.json`) and automatic Hugo docs deployment to GitHub Pages (`.github/workflows/hugo.yml`).
- **Cross-branch sync:** Maintenance commits and dependency updates landed on `main` should be cherry-picked to `next` using `git cherry-pick -x` so `scripts/release-preflight.sh` recognizes them during `make prerelease`.
- **Two released packages:** Root module tags are `vX.Y.Z`; OpenTelemetry submodule tags are `pkg/contrib/otel/vX.Y.Z`.
- **Documentation:** Update `docs/content/docs/` (and `README.md` where applicable) when changing user-facing APIs or configuration. Do not commit generated `docs/public/` output (gitignored).
