package core

import (
	"context"
	"reflect"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"

	cachecore "github.com/BeamFoundry/rays-cache/pkg/core"
	"github.com/BeamFoundry/rays-cache/pkg/repo"
	. "github.com/BeamFoundry/rays-data-mongo/pkg/tx"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

// ExportToBsonArray exposes toBsonArray for package core_test.
func ExportToBsonArray(val any) bson.A {
	return toBsonArray(val)
}

// ExportCopyFilter exposes copyFilter for package core_test.
func ExportCopyFilter(val any) any {
	return copyFilter(val)
}

// ExportExtractValidator exposes extractValidator for package core_test.
func ExportExtractValidator(ctx context.Context) interface{ Validate() Error } {
	return extractValidator(ctx)
}

// ExportConvertDistinctValue exposes convertDistinctValue for package core_test.
func ExportConvertDistinctValue(val any, targetType reflect.Type) (reflect.Value, Error) {
	return convertDistinctValue(val, targetType)
}

// ExportFitsNumericRange exposes fitsNumericRange for package core_test.
func ExportFitsNumericRange(val reflect.Value, targetType reflect.Type) bool {
	return fitsNumericRange(val, targetType)
}

// ExportEntityIDStatus exposes entityIDStatus for testing.
func ExportEntityIDStatus(object any) (val any, hasEncoded bool, err error) {
	st, encodeErr := entityIDStatus(nil, object)
	if encodeErr != nil {
		return nil, false, encodeErr
	}
	return st.val, st.hasEncoded, nil
}

// ExportAssignGeneratedID exposes assignGeneratedID for testing.
func ExportAssignGeneratedID(idField reflect.Value) bool {
	return assignGeneratedID(idField)
}

// ExportMarshalWithCollection exposes marshalWithCollection for testing.
func ExportMarshalWithCollection(coll *mongo.Collection, val any) ([]byte, error) {
	return marshalWithCollection(coll, val)
}

// ExportParseBSONTag exposes parseBSONTag for testing.
func ExportParseBSONTag(field *reflect.StructField, useJSONTags ...bool) (name string, inline, skip bool) {
	return parseBSONTag(field, useJSONTags...)
}

// ExportCollectionUseJSONStructTags exposes collectionUseJSONStructTags for testing.
func ExportCollectionUseJSONStructTags(coll *mongo.Collection) bool {
	return collectionUseJSONStructTags(coll)
}

// ExportFindIDField exposes findIDField for testing.
func ExportFindIDField(v reflect.Value, useJSONTags ...bool) reflect.Value {
	return findIDField(v, useJSONTags...)
}

// ExportFindIDPath exposes findIDPath for testing.
func ExportFindIDPath(t reflect.Type, useJSON bool) []int {
	return findIDPath(t, useJSON)
}

// ExportExtractObjectID exposes extractObjectID for testing.
func ExportExtractObjectID(idField reflect.Value) (primitive.ObjectID, bool) {
	return extractObjectID(idField)
}

// ExportUndoAllocations exposes undoAllocations for testing.
func ExportUndoAllocations(allocated []reflect.Value) {
	undoAllocations(allocated)
}

// ExportTerminalIDType exposes terminalIDType for testing.
func ExportTerminalIDType(t reflect.Type, path []int) reflect.Type {
	return terminalIDType(t, path)
}

// ExportSupportsGeneratedID exposes supportsGeneratedID for testing.
func ExportSupportsGeneratedID(t reflect.Type) bool {
	return supportsGeneratedID(t)
}

// ExportEntityMutation exposes entityMutation for testing.
type ExportEntityMutation = entityMutation

// ExportNewEntityMutation creates an ExportEntityMutation for testing.
func ExportNewEntityMutation(allocated []reflect.Value, idField, origID reflect.Value) ExportEntityMutation {
	return entityMutation{
		idField:   idField,
		origID:    origID,
		allocated: allocated,
	}
}

// ExportRollbackMutations exposes rollbackMutations for testing.
func ExportRollbackMutations(mutations []ExportEntityMutation) {
	rollbackMutations(mutations)
}

// ExportRawDocument exposes rawDocument for testing.
type ExportRawDocument = rawDocument

// ExportPointerSnapshot exposes pointerSnapshot for testing.
type ExportPointerSnapshot = pointerSnapshot

// ExportCaptureInlinePointers exposes captureInlinePointers for testing.
func ExportCaptureInlinePointers(v reflect.Value, path []int) []ExportPointerSnapshot {
	return captureInlinePointers(v, path)
}

// ExportCaptureIDSnapshot exposes captureIDSnapshot for testing.
func ExportCaptureIDSnapshot(origIDField reflect.Value) (origID, origVal reflect.Value) {
	return captureIDSnapshot(origIDField)
}

// ExportPartialCommitInvalidationTimeout exposes partialCommitInvalidationTimeout for testing.
const ExportPartialCommitInvalidationTimeout = partialCommitInvalidationTimeout

// ExportResetCacheRegionRegistry clears the process-global cache region ownership map for test isolation.
func ExportResetCacheRegionRegistry() {
	cacheRegionDriversMu.Lock()
	defer cacheRegionDriversMu.Unlock()
	clear(cacheRegionDrivers)
}

// ExportMergeLoadContext exposes mergeLoadContext for testing.
func ExportMergeLoadContext(loadCtx context.Context, ms *MongoSession) context.Context {
	return mergeLoadContext(loadCtx, ms)
}

// ExportResolveDatabaseIdentity exposes resolveDatabaseIdentity for testing.
func ExportResolveDatabaseIdentity(tx MongoTransactional) any {
	return resolveDatabaseIdentity(tx)
}

// ExportRegisterCacheRegions exposes registerCacheRegions for testing.
func ExportRegisterCacheRegions(cm cachecore.CacheManager, dbID any, meta *repo.RepoMetadata, cachedFields []string, repoName string) Error {
	return registerCacheRegions(cm, dbID, meta, cachedFields, repoName)
}

// ExportCollectRepoCacheRegions exposes collectRepoCacheRegions for testing.
func ExportCollectRepoCacheRegions(meta *repo.RepoMetadata, cachedFields []string) []string {
	return collectRepoCacheRegions(meta, cachedFields)
}

// ExportIsFieldCacheEligible exposes isFieldCacheEligible for testing.
func ExportIsFieldCacheEligible(ft reflect.Type, fm *repo.FieldCacheMetadata, isDelete bool) bool {
	return isFieldCacheEligible(ft, fm, isDelete)
}

// ExportDefaultEntityCacheName exposes defaultEntityCacheName for testing.
func ExportDefaultEntityCacheName[T any]() string {
	return defaultEntityCacheName[T]()
}

// ExportFieldHasOmitEmpty exposes fieldHasOmitEmpty for testing.
func ExportFieldHasOmitEmpty(t reflect.Type, path []int, useJSON bool) bool {
	return fieldHasOmitEmpty(t, path, useJSON)
}

// ExportBuildIDExtractor exposes buildIDExtractor for testing.
func ExportBuildIDExtractor[T any, ID comparable](coll ...*mongo.Collection) repo.IDExtractor[T, ID] {
	var c *mongo.Collection
	if len(coll) > 0 {
		c = coll[0]
	}
	return buildIDExtractor[T, ID](c)
}

// ExportBuildStandaloneEvictFn exposes buildStandaloneEvictFn for testing.
func ExportBuildStandaloneEvictFn(ft reflect.Type) (func([]reflect.Value) []reflect.Value, Error) {
	return buildStandaloneEvictFn(ft)
}

// ExportWithTrailingErrorType exposes withTrailingErrorType for testing.
func ExportWithTrailingErrorType(ft reflect.Type) reflect.Type {
	return withTrailingErrorType(ft)
}

// ExportSetRepoCacheState wires cache state fields directly on a MongoRepository for white-box testing.
func ExportSetRepoCacheState[T any, K comparable](
	r *MongoRepository[T, K],
	txMgr TransactionManager,
	tx MongoTransactional,
	logger Logging,
	rc *repo.RepositoryCache[T, K],
	idExt repo.IDExtractor[T, K],
) {
	r.txManager = txMgr
	r.transactionManager = tx
	r.logger = logger
	r.repoCache = rc
	r.idExtractor = idExt
	if txMgr != nil {
		r.txProvider = repo.NewCacheTransactionProvider(txMgr)
	}
}

// ExportInvalidateEntityCacheIfNeeded exposes invalidateEntityCacheIfNeeded for testing.
func ExportInvalidateEntityCacheIfNeeded[T any, K comparable](ctx context.Context, r *MongoRepository[T, K], objects ...*T) {
	r.invalidateEntityCacheIfNeeded(ctx, objects...)
}

// ExportInvalidateAllAfterDelete exposes invalidateAllAfterDelete for testing.
func ExportInvalidateAllAfterDelete[T any, K comparable](ctx context.Context, r *MongoRepository[T, K]) {
	r.invalidateAllAfterDelete(ctx)
}

// ExportRegisterPartialCommitInvalidation exposes registerPartialCommitInvalidation for testing.
func ExportRegisterPartialCommitInvalidation[T any, K comparable](ctx context.Context, r *MongoRepository[T, K], tx MongoTransactional) {
	r.registerPartialCommitInvalidation(ctx, tx)
}

// ExportCurrentContext exposes currentContext for testing.
func ExportCurrentContext[T any, K comparable](r *MongoRepository[T, K]) context.Context {
	return r.currentContext()
}

// ExportResolveCacheManager exposes resolveCacheManager for testing.
func ExportResolveCacheManager[T any, K comparable](r *MongoRepository[T, K], managers map[string]cachecore.CacheManager) cachecore.CacheManager {
	r.cacheManagers = managers
	return r.resolveCacheManager()
}
