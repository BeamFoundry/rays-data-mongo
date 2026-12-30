---
title: "10. Repository Caching"
weight: 10
---

# Repository Caching

Rays Data Mongo integrates directly with **`github.com/BeamFoundry/rays-cache`** (`pkg/repo`) to provide opt-in,
entity- and query-level caching for any repository embedding `MongoRepository[T, K]`.

Repositories that do **not** embed `Cacheable` incur zero caching overhead.

---

## 1. Enabling Caching

### Register `rays-cache` Auto-Configuration

Blank-import `github.com/BeamFoundry/rays-cache` in your `main.go` alongside `rays-data-mongo` so the Rays container
registers the default `CacheManager` Beam:

```go
package main

import (
    "os"

    "github.com/BeamFoundry/rays"

    _ "github.com/BeamFoundry/rays-cache"
    _ "github.com/BeamFoundry/rays-data-mongo"
)

func main() {
    ctx := rays.ApplicationContext()
    if err := ctx.Initialize(); err != nil {
        err.LogErrorWithStackTrace()
        os.Exit(1)
    }
    ctx.Run()
}
```

### Opt In with `Cacheable`

Embed `cachecore.Cacheable` (`github.com/BeamFoundry/rays-cache/pkg/core`) in your repository struct and optionally
annotate derived query and eviction `func` fields with `@:"Cache{...}"`, `@:"CacheSkip"`, or `@:"CacheEvict{...}"`:

```go
package repositories

import (
    "go.mongodb.org/mongo-driver/bson/primitive"

    cachecore "github.com/BeamFoundry/rays-cache/pkg/core"
    . "github.com/BeamFoundry/rays-data-mongo/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
)

type User struct {
    ID    primitive.ObjectID `bson:"_id,omitempty"`
    Email string             `bson:"email"`
    Role  string             `bson:"role"`
}

type UserRepository struct {
    cachecore.Cacheable `Name:"users" TTL:"5m" TxAware:"true" CloneMode:"AUTO"`
    findByEmail         func(string) Optional[*User]          `@:"Cache{TTL=2m,CacheNil=true}"`
    findByRole          func(string, ...MongoQueryFunc) []User `@:"Cache{Region=users.roles,TTL=30s}"`
    countByRole         func(string) (int64, Error)           `@:"Cache{TTL=1m}"`
    findLiveByID        func(primitive.ObjectID) *User        `@:"CacheSkip"`
    deleteByRole        func(string) (int64, Error)
    evictByEmail        func(string) Error                    `@:"CacheEvict{Key=findByEmail}"`
    resetAll            func() Error                          `@:"CacheEvict{All=true}"`
    MongoRepository[User, primitive.ObjectID]
}

func (this *UserRepository) FindByEmail(email string) Optional[*User] {
    return this.findByEmail(email)
}

func (this *UserRepository) EvictByEmail(email string) Error {
    return this.evictByEmail(email)
}

func (this *UserRepository) ResetCache() Error {
    return this.resetAll()
}
```

`Cacheable` and field directives support all Rays declarative annotation forms, including `${path:default}` YAML
placeholders and direct config object binding (see the `rays-cache` documentation for full YAML configuration).

### Common `Cacheable` Tags

| Tag | Default | Description |
| :--- | :--- | :--- |
| `Name` | Lowercase entity/repo name | Entity cache region name (also reads `rays.cache.caches.<Name>` from YAML). |
| `QueryRegion` | `<Name>.queries` | Default region for cached derived query methods. |
| `L2` | *(from YAML)* | Optional L2 provider override (e.g. `"redis:primary"`). |
| `TTL` / `TTI` | *(from YAML)* | Default expiration / sliding idle timeout. |
| `L1Only` | `false` | Force L1-only caching even when an L2 provider is configured. |
| `TxAware` | `true` | Bypass cache reads inside active transactions and defer writes/evictions until post-commit. |
| `CacheNil` | `false` | Enable negative caching for missing entities (`mongo.ErrNoDocuments`). |
| `CloneMode` | `AUTO` | L1 value isolation mode (`NONE`, `AUTO`, `DEEP_COPY`, `CODEC`). |
| `SaveMode` | `AUTO` | Entity cache write strategy on `Save`/`SaveAll` (`AUTO`, `UPDATE`, `INVALIDATE`). |

---

## 2. CRUD & Entity Caching Semantics

When `Cacheable` is enabled, `MongoRepository[T, K]` automatically coordinates caching across base CRUD methods:

* **`FindById(id)`**: Captures the provider `MongoSession` on the calling goroutine before entering singleflight
  `GetOrLoad` so custom `MongoTransactional` context values, deadlines, and any active `mongo.Session` are preserved.
  Genuine `mongo.ErrNoDocuments` misses can be negative-cached when `CacheNil:"true"`, while database/session/connection
  errors are **never** negative-cached and do not double-query MongoDB. If the database is not configured
  (`Collection() == nil`), `FindById` returns empty without caching. If the cache backend itself errors (e.g. closed
  cache or `FAIL_CLOSED` L2 failure), `FindById` falls back to MongoDB.
* **`ExistsById(id)`**: Routes through `RepositoryCache.ExistsById`, serving `true` immediately on entity-cache hit
  (when not bypassed by an active transaction) and falling back to MongoDB on miss or active transaction.
* **`FindAll()` & `Count()`**: Remain uncached pass-throughs to MongoDB to avoid unbounded collection caching.
* **`Save(object)` & `SaveAll(objects)`**: Extracts entity `_id` values automatically according to MongoDB BSON rules
  (respecting `bson` / `json` struct tags, `UseJSONStructTags`, `bson:",inline"` structs, and verifying the serialized
  `_id` via the collection's BSON encoding so custom `MarshalBSON` transformations never cache under a mismatched key).
  `primitive.NilObjectID`, nil pointer `_id` fields, `omitempty` zero values, lossy BSON datetime struct IDs (such as
  `time.Time`, where sub-millisecond precision and timezones are dropped by BSON), and mismatched serialized `_id`
  values are treated as unextractable and fall back to invalidating the entity cache (preserving post-commit timing
  inside transactions). Explicit non-`omitempty` zero values (such as `""` or `0`) are extracted as valid cache keys matching
  `MongoRepository`'s upsert semantics. If `SaveAll`'s `BulkWrite` returns an error after execution starts (potentially
  partial progress outside a transaction), affected caches are conservatively invalidated (transaction-aware) while
  preserving the original write error. For high-concurrency non-transactional updates to the same document, set
  `SaveMode:"INVALIDATE"` on `Cacheable` so out-of-order writers cannot overwrite a newer cached snapshot with an older
  one.
* **`Delete(object)` & `DeleteById(id)`**: Evicts the deleted document from the entity cache and clears all linked
  query caches.

---

## 3. Derived Queries, Deletes, Eviction Triggers & Bypass Rules

* **Cached derived queries:** `find*`, `query*`, `list*`, `countBy*`, and `existsBy*` fields returning cacheable types
  (`*T`, `[]T`, `Optional[*T]`, `int64`, `bool`, with or without a trailing `Error`) are automatically wrapped by
  `RepositoryCache.WrapQueryFunc`. Database/session errors are **never** cached as empty, `0`, `false`, or negative
  results even when the field omits an `Error` return value and `CacheNil=true` is enabled.
* **Derived `deleteBy...` queries:**
  * Never read-cached: annotating a `deleteBy...` field with `@:"Cache{...}"` (read caching) fails fast at startup with
    `IllegalArgumentError`.
  * Untagged `deleteBy...` fields automatically invalidate the repository cache (`InvalidateAll`, respecting `TxAware`
    and partial-commit hooks) when the delete succeeds. DB errors never trigger invalidation.
  * `@:"CacheSkip"` executes the delete directly without cache invalidation.
  * `@:"CacheEvict{...}"` (or `@:"Cache{Evict=true}"` / `@:"Cache{EvictAll=true}"`) runs the configured eviction on
    success (and registers partial-commit invalidation when `TxAware` is active).
* **Standalone `@:"CacheEvict"` triggers:** `func` fields annotated with `@:"CacheEvict{...}"` that are not derived
  query names (such as `evictByEmail func(string) Error` or `resetAll func()`) bind as pure cache eviction triggers.
  Standalone eviction fields must return either nothing or a single nilable error (`Error` / `error`); non-nilable
  struct error types fail fast at startup in `PostConstruct`.
* **Automatic cache bypass:**
  * `@:"CacheSkip"` (or `@:"Cache{Skip=true}"`) executes directly against MongoDB.
  * Lazy `Stream[T]` return types automatically bypass caching.
  * `*MongoQuery` query builder return types are **never** cached.
  * Methods declaring `...MongoQueryFunc` cache calls with no dynamic scopes, and automatically bypass caching whenever
    one or more `MongoQueryFunc` arguments are passed.

> **Known limitation (`rays-cache v0.1.0-rc.1`):** On a cache miss for derived query methods, `WrapQueryFunc` runs the
> generated query inside `singleflight.Do` on a separate goroutine where Rays' goroutine-local `TransactionManager`
> request context is absent, so MongoDB receives `context.Background()` instead (tracked upstream alongside
> `rays-orm#29`). `FindById` is unaffected and preserves request/provider context and deadlines.

---

## 4. Transaction Awareness

With `TxAware:"true"` (the default) and an active Rays `TransactionManager` transaction on the current goroutine:

1. **Reads bypass the cache** (`FindById`, `ExistsById`, and derived queries without `BypassTx` hit MongoDB directly)
   so transactional isolation and read-your-own-writes are preserved. A derived query field annotated with
   `@:"Cache{BypassTx=true}"` explicitly opts out of transaction-aware reads and may serve committed cached entries
   during an active transaction.
2. **Writes, deletes, and evictions defer to `TransactionManager.AfterCommit`**: `Save`, `SaveAll`, `Delete`,
   `DeleteById`, untagged `deleteBy...`, and `@:"CacheEvict"` (unless `BypassTx=true` is set on the eviction directive)
   capture snapshots/IDs and execute in FIFO order during `TransactionManager.End()` strictly after the MongoDB
   transaction commits.
3. **Rollbacks, partial multi-database commits, and ambiguous commits:** On an ordinary rollback, all queued
   `AfterCommit` cache updates are discarded and cached entries remain untouched. In a best-effort multi-client
   transaction, if one `MongoTransactionalManager` commits — or returns `UnknownTransactionCommitResult`
   (`commitPending`), meaning the server may have committed — and a subsequent provider fails, `rays` discards
   `AfterCommit` and runs `AfterRollback`. For base repository write methods (`Save`, `SaveAll`, `Delete`, `DeleteById`)
   and derived `deleteBy...` methods (unless `@:"CacheSkip"`), `MongoRepository` tracks per-session commit outcomes
   and automatically invalidates (`InvalidateAll`) the repository cache for any committed or ambiguous session while
   leaving cleanly rolled-back sessions untouched. Raw `repo.Query(...)` and `repo.Collection()` writes are **not**
   automatically tracked and require application-level cache invalidation.

---

## 5. Manual Invalidation (`repo.Cache()`)

Direct MongoDB operations executed via `repo.Query(...)` or `repo.Collection()` (such as bulk `UpdateMany`,
`DeleteMany`, or aggregation pipelines with `$merge`) bypass `Save` and `Delete`. Use `repo.Cache()` to access the
underlying `*repo.RepositoryCache[T, K]` for manual invalidation.

> **Important:** `InvalidateAll` and `InvalidateQueries` execute **immediately** — they do not check whether a Rays
> transaction is active. Calling them inside an active transaction clears the cache before commit, allowing concurrent
> readers to reload and cache the pre-commit document until TTL expires.

Outside a transaction (or after `txManager.Transactional(...)` returns):

```go
if _, err := userRepo.Query().Where(bson.M{"status": "EXPIRED"}).Delete(); err != nil {
    return err
}
if rc := userRepo.Cache(); rc != nil {
    if err := rc.InvalidateAll(ctx); err != nil {
        return err
    }
}
```

Inside an active transaction, register invalidation via `txManager.AfterCommit(...)` — and in multi-client
transactions, also via `txManager.AfterRollback(...)` so a partial or ambiguous commit still invalidates the cache (on
an ordinary rollback the extra invalidation simply triggers a reload on the next read):

```go
return txManager.Transactional(func() Error {
    if _, err := userRepo.Query().Where(bson.M{"status": "EXPIRED"}).Delete(); err != nil {
        return err
    }
    if rc := userRepo.Cache(); rc != nil {
        postCtx := context.WithoutCancel(txManager.GetContext())
        invalidate := func() Error {
            return rc.InvalidateAll(postCtx)
        }
        if err := txManager.AfterCommit(invalidate); err != nil {
            return err
        }
        return txManager.AfterRollback(invalidate)
    }
    return nil
})
```

---

## 6. Startup Validation & Multi-Tenancy Notes

* **Fail-fast validation:** Malformed `Cacheable` / `@:"Cache..."` tags, read-caching tags on `deleteBy...`, invalid
  standalone `@:"CacheEvict"` return signatures (including non-nilable struct errors), unknown L2 providers, and
  incompatible L1-only region targets fail container initialization during `PostConstruct`.
* **Missing `CacheManager`:** If a repository embeds `Cacheable` without a registered `CacheManager` Beam (for example,
  in unit tests that do not import `_ "github.com/BeamFoundry/rays-cache"`), `MongoRepository` logs a warning and runs
  uncached (standalone `@:"CacheEvict"` fields still bind to safe no-ops so calls never panic).
* **Multi-tenancy & multi-database routing:**
  * **Context splitting (`MongoTransactionalResolver`):** Combining `Cacheable` with `MongoTransactionalResolver` is
    rejected at startup in `PostConstruct` because a single `RepositoryCache` keys entries by entity ID and query
    arguments rather than runtime context values, which would otherwise risk cross-tenant cache leaks.
  * **Type splitting:** Because `rays-cache` derives default cache names from the entity type `T` (e.g. `"user"` and
    `"user.queries"`), two `Cacheable` repositories for the **same** entity type `T` routed to **different** databases
    must specify distinct `Cacheable` `Name:"..."` (and `QueryRegion:"..."` / field `Region` when overridden) tags.
    `PostConstruct` validates cache region ownership per `(*mongo.Client, databaseName)` identity at startup (falling
    back to the `MongoTransactional` instance when `Database()` is nil), isolating distinct databases hosted on the
    same `*mongo.Client` while still allowing cross-repository eviction on the same database.
