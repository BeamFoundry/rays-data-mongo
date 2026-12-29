package core

import (
	"bytes"
	"context"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"

	cachecore "github.com/BeamFoundry/rays-cache/pkg/core"
	"github.com/BeamFoundry/rays-cache/pkg/repo"
	. "github.com/BeamFoundry/rays-data-mongo/pkg/tx"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

const partialCommitInvalidationTimeout = 10 * time.Second

var (
	errorInterfaceType   = reflect.TypeFor[error]()
	langErrorType        = reflect.TypeFor[Error]()
	mongoQueryType       = reflect.TypeFor[*MongoQuery]()
	cacheRegionDriversMu sync.Mutex
	cacheRegionDrivers   = make(map[cacheRegionKey]any)
)

type baseError = Error

type dbLoadError struct {
	baseError
}

type txCommitTracker interface {
	MarkPartialCommitHook(key any) (*atomic.Bool, bool)
}

type databaseIdentity struct {
	client *mongo.Client
	name   string
}

type cacheRegionKey struct {
	manager any
	region  string
}

type mergedLoadContext struct {
	context.Context                 //nolint:containedctx // Implements context.Context to merge provider and loader contexts
	primary         context.Context //nolint:containedctx // Preserves custom transaction provider values alongside loader context
	secondary       context.Context //nolint:containedctx // Fallback context for values propagated by the cache loader
}

// Value resolves keys from the primary provider context first and falls back to the cache loader context.
func (m *mergedLoadContext) Value(key any) any {
	if v := m.primary.Value(key); v != nil {
		return v
	}
	return m.secondary.Value(key)
}

func mergeLoadContext(loadCtx context.Context, ms *MongoSession) context.Context {
	providerCtx := ms.Context()
	sess := ms.Session()
	var merged context.Context
	if providerCtx == nil || providerCtx == context.Background() {
		merged = loadCtx
	} else {
		cancelCtx := providerCtx
		if providerCtx.Done() == nil && loadCtx.Done() != nil {
			cancelCtx = loadCtx
		}
		merged = &mergedLoadContext{
			Context:   cancelCtx,
			primary:   providerCtx,
			secondary: loadCtx,
		}
	}
	if sess != nil {
		return mongo.NewSessionContext(merged, sess)
	}
	return merged
}

func resolveDatabaseIdentity(tx MongoTransactional) any {
	if tx != nil {
		if db := tx.Database(); db != nil {
			return databaseIdentity{
				client: db.Client(),
				name:   db.Name(),
			}
		}
	}
	return tx
}

func registerCacheRegions(cm cachecore.CacheManager, dbID any, meta *repo.RepoMetadata, cachedFields []string, repoName string) Error {
	regions := collectRepoCacheRegions(meta, cachedFields)
	cacheRegionDriversMu.Lock()
	defer cacheRegionDriversMu.Unlock()

	for _, region := range regions {
		key := cacheRegionKey{manager: cm, region: region}
		if existing, ok := cacheRegionDrivers[key]; ok && existing != dbID {
			return NewError(
				"IllegalStateError",
				"Cache region is already bound to a different database; specify distinct Cacheable Name/Region tags",
				"region", region,
				"repository", repoName,
			)
		}
	}
	for _, region := range regions {
		cacheRegionDrivers[cacheRegionKey{manager: cm, region: region}] = dbID
	}
	return nil
}

func targetRegionName(name, region string) string {
	if name != "" {
		return name
	}
	return region
}

func isStreamReturnType(out0 reflect.Type) bool {
	return strings.Contains(out0.PkgPath(), "pkg/util/stream") || strings.HasPrefix(out0.Name(), "Stream[")
}

//nolint:revive // flag-parameter: isDelete distinguishes derived delete queries from read queries
func isFieldCacheEligible(ft reflect.Type, fm *repo.FieldCacheMetadata, isDelete bool) bool {
	if fm.Mode == repo.FieldCacheSkip {
		return false
	}
	if isEvictMode(fm.Mode) {
		return true
	}
	if isDelete {
		return false
	}
	numOut := ft.NumOut()
	if numOut == 0 || numOut > 2 || (numOut == 2 && ft.Out(1) != langErrorType) {
		return false
	}
	out0 := ft.Out(0)
	return out0 != mongoQueryType &&
		!out0.Implements(errorInterfaceType) &&
		out0.Kind() != reflect.Func &&
		out0.Kind() != reflect.Chan &&
		!isStreamReturnType(out0)
}

func collectRepoCacheRegions(meta *repo.RepoMetadata, cachedFields []string) []string {
	seen := make(map[string]struct{}, 2+len(cachedFields))
	var regions []string
	add := func(name string) {
		if name == "" {
			return
		}
		if _, ok := seen[name]; !ok {
			seen[name] = struct{}{}
			regions = append(regions, name)
		}
	}
	add(meta.Name)
	add(meta.QueryRegion)
	for _, fieldName := range cachedFields {
		fm := meta.Fields[fieldName]
		if len(fm.Evicts) > 0 {
			for _, ev := range fm.Evicts {
				add(targetRegionName(ev.Name, ev.Region))
			}
			continue
		}
		if target := targetRegionName(fm.Name, fm.Region); target != "" {
			add(target)
		} else if fm.L1Only && !meta.L1Only {
			add(meta.QueryRegion + ".l1")
		}
	}
	return regions
}

func defaultEntityCacheName[T any]() string {
	rt := reflect.TypeFor[T]()
	for rt.Kind() == reflect.Pointer {
		rt = rt.Elem()
	}
	if rt.Name() == "" {
		return "entity"
	}
	return strings.ToLower(rt.Name())
}

//nolint:revive // flag-parameter: useJSON matches MongoDB BSONOptions.UseJSONStructTags behavior
func fieldHasOmitEmpty(t reflect.Type, path []int, useJSON bool) bool {
	cur := t
	for k, idx := range path {
		for cur.Kind() == reflect.Pointer {
			cur = cur.Elem()
		}
		field := cur.Field(idx)
		if k == len(path)-1 {
			tag, ok := field.Tag.Lookup("bson")
			if !ok && useJSON {
				tag, ok = field.Tag.Lookup("json")
			}
			if !ok || tag == "-" {
				return false
			}
			parts := strings.Split(tag, ",")
			return slices.Contains(parts[1:], "omitempty")
		}
		cur = field.Type
	}
	return false
}

func encodedIDMatches(coll *mongo.Collection, docBytes []byte, fieldVal any) bool {
	expectedBytes, err := marshalWithCollection(coll, bson.D{{Key: bsonIDField, Value: fieldVal}})
	if err != nil {
		return false
	}
	got := bson.Raw(docBytes).Lookup(bsonIDField)
	if got.Type == bson.TypeDateTime && reflect.TypeOf(fieldVal).Kind() == reflect.Struct {
		// BSON datetimes truncate sub-millisecond precision and strip timezone info,
		// so distinct Go time.Time cache keys can map to the same MongoDB _id.
		return false
	}
	want := bson.Raw(expectedBytes).Lookup(bsonIDField)
	return got.Type == want.Type && bytes.Equal(got.Value, want.Value)
}

func buildIDExtractor[T any, ID comparable](coll *mongo.Collection) repo.IDExtractor[T, ID] {
	useJSON := collectionUseJSONStructTags(coll)
	entityType := reflect.TypeFor[T]()
	path := findIDPath(entityType, useJSON)
	if len(path) == 0 {
		return nil
	}
	omitEmpty := fieldHasOmitEmpty(entityType, path, useJSON)
	return func(entity *T) (ID, bool) {
		var zero ID
		if entity == nil {
			return zero, false
		}
		idField := findIDField(reflect.ValueOf(entity), useJSON)
		if !idField.IsValid() {
			return zero, false
		}
		val := idField
		if val.Kind() == reflect.Pointer {
			if val.IsNil() {
				return zero, false
			}
			val = val.Elem()
		}
		if oid, ok := val.Interface().(primitive.ObjectID); ok && oid.IsZero() {
			return zero, false
		}
		if omitEmpty && val.IsZero() {
			return zero, false
		}
		var (
			extracted ID
			matched   bool
		)
		if id, ok := idField.Interface().(ID); ok {
			extracted, matched = id, true
		} else if id, ok := val.Interface().(ID); ok {
			extracted, matched = id, true
		}
		if !matched {
			return zero, false
		}
		st, encErr := entityIDStatus(coll, entity)
		if encErr != nil || !st.hasEncoded || !encodedIDMatches(coll, st.docBytes, val.Interface()) {
			return zero, false
		}
		return extracted, true
	}
}

func isEvictMode(mode repo.FieldCacheMode) bool {
	return mode == repo.FieldCacheEvict || mode == repo.FieldCacheEvictAll
}

func isNilableKind(k reflect.Kind) bool {
	switch k {
	case reflect.Interface, reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return true
	default:
		return false
	}
}

func buildStandaloneEvictFn(ft reflect.Type) (func([]reflect.Value) []reflect.Value, Error) {
	numOut := ft.NumOut()
	if numOut > 1 || (numOut == 1 && (!ft.Out(0).Implements(errorInterfaceType) || !isNilableKind(ft.Out(0).Kind()))) {
		return nil, NewError(
			"IllegalArgumentError",
			"Standalone CacheEvict function must return nothing or a nilable error",
			"signature", ft.String(),
		)
	}
	return func([]reflect.Value) []reflect.Value {
		if numOut == 0 {
			return nil
		}
		return []reflect.Value{reflect.Zero(ft.Out(0))}
	}, nil
}

func withTrailingErrorType(ft reflect.Type) reflect.Type {
	in := make([]reflect.Type, ft.NumIn())
	for i := range ft.NumIn() {
		in[i] = ft.In(i)
	}
	out := make([]reflect.Type, ft.NumOut()+1)
	for i := range ft.NumOut() {
		out[i] = ft.Out(i)
	}
	out[ft.NumOut()] = langErrorType
	return reflect.FuncOf(in, out, ft.IsVariadic())
}
