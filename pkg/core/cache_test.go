package core_test

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/testcontainers/testcontainers-go"
	container "github.com/testcontainers/testcontainers-go/modules/mongodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/BeamFoundry/rays-cache/pkg/cache"
	cachecore "github.com/BeamFoundry/rays-cache/pkg/core"
	"github.com/BeamFoundry/rays-cache/pkg/repo"
	cachetesting "github.com/BeamFoundry/rays-cache/pkg/testing"
	. "github.com/BeamFoundry/rays-data-mongo/pkg/core"
	. "github.com/BeamFoundry/rays-data-mongo/pkg/tx"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	. "github.com/BeamFoundry/rays/pkg/testing"
	. "github.com/BeamFoundry/rays/pkg/util/stream"
)

type cacheTestDoc struct {
	Name   string             `bson:"name"`
	Role   string             `bson:"role"`
	ID     primitive.ObjectID `bson:"_id,omitempty"`
	Active bool               `bson:"active"`
}

func (cacheTestDoc) CollectionName() string {
	return "cache_test_docs"
}

type explicitZeroIDDoc struct {
	ID   string `bson:"_id"`
	Name string `bson:"name"`
}

func (explicitZeroIDDoc) CollectionName() string {
	return "explicit_zero_id_docs"
}

type omitEmptyZeroIDDoc struct {
	ID   string `bson:"_id,omitempty"`
	Name string `bson:"name"`
}

func (omitEmptyZeroIDDoc) CollectionName() string {
	return "omit_empty_zero_id_docs"
}

type jsonTagIDDoc struct {
	ID   string `json:"_id,omitempty"` //nolint:tagliatelle // MongoDB primary key field name is _id
	Name string `json:"name"`
}

func (jsonTagIDDoc) CollectionName() string {
	return "json_tag_id_docs"
}

type ptrIDDoc struct {
	ID   *string `bson:"_id,omitempty"`
	Name string  `bson:"name"`
}

type namedStringID string

type namedStringIDDoc struct {
	ID   namedStringID `bson:"_id"`
	Name string        `bson:"name"`
}

type timeIDDoc struct {
	ID   time.Time `bson:"_id"`
	Name string    `bson:"name"`
}

type intIDDoc struct {
	Name string `bson:"name"`
	ID   int    `bson:"_id"`
}

type failingMarshalField struct{}

func (failingMarshalField) MarshalBSONValue() (bsontype.Type, []byte, error) {
	return bsontype.Type(0), nil, errors.New("marshal failed")
}

type failingMarshalIDDoc struct {
	ID   failingMarshalField `bson:"_id"`
	Name string              `bson:"name"`
}

func (m failingMarshalIDDoc) MarshalBSON() ([]byte, error) {
	//nolint:wrapcheck // Test helper encoding a valid _id while the field itself fails direct BSON marshaling
	return bson.Marshal(bson.M{"_id": "ok", "name": m.Name})
}

type mismatchedMarshalIDDoc struct {
	ID   string `bson:"_id"`
	Name string `bson:"name"`
}

func (m mismatchedMarshalIDDoc) MarshalBSON() ([]byte, error) {
	//nolint:wrapcheck // Test helper simulating custom MarshalBSON rewriting _id
	return bson.Marshal(bson.M{"_id": "lower-" + m.ID, "name": m.Name})
}

type InlineIDStruct struct {
	ID string `bson:"_id,omitempty"`
}

type inlinePtrIDDoc struct {
	*InlineIDStruct `bson:",inline"`
	Name            string `bson:"name"`
}

type noIDDoc struct {
	Name string `bson:"name"`
}

func (noIDDoc) CollectionName() string {
	return "no_id_docs"
}

type plainUncachedRepo struct {
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type cachedDocRepo struct {
	cachecore.Cacheable  `Name:"cached_docs" TTL:"5m" TxAware:"true" CacheNil:"true"`
	findByName           func(string) *cacheTestDoc                     `@:"Cache{TTL=2m,CacheNil=true}"`
	findWithErrorByName  func(string) (*cacheTestDoc, Error)            `@:"Cache{TTL=2m}"`
	findOneByName        func(string) Optional[*cacheTestDoc]           `@:"Cache{TTL=2m,CacheNil=true}"`
	findAllByName        func(string, ...MongoQueryFunc) []cacheTestDoc `@:"Cache{Region=cached_docs.list,CacheNil=true}"`
	findFastByName       func(string) *cacheTestDoc                     `@:"Cache{BypassTx=true}"`
	findUncachedByName   func(string) *cacheTestDoc                     `@:"CacheSkip"`
	countByRole          func(string) int64                             `@:"Cache{TTL=2m}"`
	countWithErrByRole   func(string) (int64, Error)                    `@:"Cache{TTL=2m}"`
	existsByName         func(string) bool                              `@:"Cache{TTL=2m}"`
	existsWithErrByName  func(string) (bool, Error)                     `@:"Cache{TTL=2m}"`
	streamAllByName      func(string) Stream[cacheTestDoc]              `@:"Cache"`
	queryAllByName       func(string) *MongoQuery                       `@:"Cache"`
	deleteByRole         func(string) Error
	deleteCountByRole    func(string) int64
	deleteCountErrByRole func(string) (int64, Error)
	deleteSkipByRole     func(string) Error          `@:"CacheSkip"`
	deleteEvictByName    func(string) Error          `@:"CacheEvict{Key=findByName}"`
	deleteEvictCntByName func(string) int64          `@:"CacheEvict{Key=findByName}"`
	deleteEvictErrByName func(string) (int64, Error) `@:"CacheEvict{Key=findByName}"`
	evictByName          func(string) Error          `@:"CacheEvict{Key=findByName}"`
	evictAll             func()                      `@:"CacheEvict{All=true}"`
	evictIgnored         func()                      `@:"CacheEvict{Key=findByName}"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type cachedDocRepoNoCM struct {
	cachecore.Cacheable `Name:"cached_docs_nocm"`
	evictAll            func() `@:"CacheEvict{All=true}"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type badTagCachedRepo struct {
	cachecore.Cacheable `TTL:"-5s"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

//nolint:unused // Inspected via reflection in PostConstruct
type badDeleteReadCacheRepo struct {
	cachecore.Cacheable `Name:"bad_del_cache"`
	deleteByName        func(string) Error `@:"Cache{TTL=1m}"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

//nolint:unused // Inspected via reflection in PostConstruct
type badStandaloneEvictRepo struct {
	cachecore.Cacheable `Name:"bad_evict"`
	badEvict            func() *cacheTestDoc `@:"CacheEvict{All=true}"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type nonNilableErr struct{}

func (nonNilableErr) Error() string { return "non-nilable" }

//nolint:unused // Inspected via reflection in PostConstruct
type badStructErrEvictRepo struct {
	cachecore.Cacheable `Name:"bad_struct_evict"`
	badEvict            func() nonNilableErr `@:"CacheEvict{All=true}"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type conflictResolverCachedRepo struct {
	cachecore.Cacheable `Name:"conflict_resolver"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

func (this *conflictResolverCachedRepo) MongoTransactional(_ context.Context) MongoTransactional {
	return nil
}

type invalidL2CachedRepo struct {
	cachecore.Cacheable `Name:"invalid_l2" L2:"unknown:primary"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type fakeL2Engine struct {
	store cachecore.L2Store
}

func (this *fakeL2Engine) Store(_ string) (cachecore.L2Store, Error) {
	return this.store, nil
}

//nolint:unused // Inspected via reflection in PostConstruct
type conflictingL1FieldRepo struct {
	cachecore.Cacheable `Name:"l2_conflict" L2:"fake:primary"`
	findByName          func(string) *cacheTestDoc `@:"Cache{Region=l2_conflict.queries,L1Only=true}"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

//nolint:unused // Inspected via reflection in PostConstruct
type conflictingL1DeleteEvictRepo struct {
	cachecore.Cacheable `Name:"l2_del_conflict" L2:"fake:primary"`
	deleteByName        func(string) Error `@:"Cache{Region=l2_del_conflict.queries,L1Only=true,Evict=true}"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

//nolint:unused // Inspected via reflection in PostConstruct
type conflictingL1DeleteCountEvictRepo struct {
	cachecore.Cacheable `Name:"l2_del_cnt_conflict" L2:"fake:primary"`
	deleteByName        func(string) int64 `@:"Cache{Region=l2_del_cnt_conflict.queries,L1Only=true,Evict=true}"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

//nolint:unused // Inspected via reflection in PostConstruct
type conflictingL1WithErrFieldRepo struct {
	cachecore.Cacheable `Name:"l2_err_conflict" L2:"fake:primary"`
	findByName          func(string) (*cacheTestDoc, Error) `@:"Cache{Region=l2_err_conflict.queries,L1Only=true}"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type explicitZeroRepo struct {
	cachecore.Cacheable `Name:"explicit_zero_docs" TTL:"5m"`
	MongoRepository[explicitZeroIDDoc, string]
}

type noIDCachedRepo struct {
	cachecore.Cacheable `Name:"no_id_docs_cache" TTL:"5m" SaveMode:"AUTO"`
	MongoRepository[noIDDoc, string]
}

type noIDUpdateCachedRepo struct {
	cachecore.Cacheable `Name:"no_id_docs_update" TTL:"5m" SaveMode:"UPDATE"`
	MongoRepository[noIDDoc, string]
}

type invalidateModeCachedRepo struct {
	cachecore.Cacheable `Name:"inv_mode_docs" TTL:"5m" SaveMode:"INVALIDATE"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type collidingSplitDocRepoA struct {
	cachecore.Cacheable
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type collidingSplitDocRepoB struct {
	cachecore.Cacheable
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type isolatedSplitDocRepoA struct {
	cachecore.Cacheable `Name:"iso_docs_a" TTL:"5m"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type isolatedSplitDocRepoB struct {
	cachecore.Cacheable `Name:"iso_docs_b" TTL:"5m"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

//nolint:unused // Inspected via reflection in PostConstruct
type collidingImplicitL1RepoA struct {
	cachecore.Cacheable `Name:"l1_imp_a" QueryRegion:"l1_imp_shared"`
	findByName          func(string) *cacheTestDoc `@:"Cache{L1Only=true}"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type collidingImplicitL1RepoB struct {
	cachecore.Cacheable `Name:"l1_imp_b" QueryRegion:"l1_imp_shared.l1"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

//nolint:unused // Inspected via reflection in PostConstruct
type uncachedBuilderL1RepoA struct {
	cachecore.Cacheable `Name:"l1_builder_a" QueryRegion:"l1_builder_shared"`
	queryAllByName      func(string) *MongoQuery          `@:"Cache{L1Only=true}"`
	streamAllByName     func(string) Stream[cacheTestDoc] `@:"Cache{L1Only=true}"`
	deleteByName        func(string) Error                `@:"CacheSkip"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type uncachedBuilderL1RepoB struct {
	cachecore.Cacheable `Name:"l1_builder_b" QueryRegion:"l1_builder_shared.l1"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

//nolint:unused // Inspected via reflection in PostConstruct
type sameDBEvictRepoA struct {
	cachecore.Cacheable `Name:"same_db_docs_a" QueryRegion:"same_db_shared"`
	findByName          func(string) *cacheTestDoc `@:"Cache{TTL=2m}"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

//nolint:unused // Inspected via reflection in PostConstruct
type sameDBEvictRepoB struct {
	cachecore.Cacheable `Name:"same_db_docs_b" QueryRegion:"same_db_shared"`
	evictByName         func(string) Error `@:"CacheEvict{Region=same_db_shared,Key=findByName}"`
	MongoRepository[cacheTestDoc, primitive.ObjectID]
}

type customProviderCtxKey struct{}

type customCtxMongoTx struct {
	session mongo.Session
	err     Error
	db      *mongo.Database
	val     string
}

var _ MongoTransactional = &customCtxMongoTx{}

func (this *customCtxMongoTx) Start() Error                            { return nil }
func (this *customCtxMongoTx) Commit() Error                           { return nil }
func (this *customCtxMongoTx) Rollback() Error                         { return nil }
func (this *customCtxMongoTx) End()                                    {}
func (this *customCtxMongoTx) SetError(err Error)                      { this.err = err }
func (this *customCtxMongoTx) Error() Error                            { return this.err }
func (this *customCtxMongoTx) Database() *mongo.Database               { return this.db }
func (this *customCtxMongoTx) ReportSessionError(*MongoSession, Error) {}
func (this *customCtxMongoTx) Get() *MongoSession {
	baseCtx := context.WithValue(context.Background(), customProviderCtxKey{}, this.val)
	ms := NewMongoSession(baseCtx, this.session)
	if this.err != nil {
		ms.SetError(this.err)
	}
	return ms
}

type failingAfterRollbackTxMgr struct {
	TransactionManager
	active bool
}

func (f *failingAfterRollbackTxMgr) IsActive() bool              { return f.active }
func (f *failingAfterRollbackTxMgr) GetContext() context.Context { return context.Background() }
func (f *failingAfterRollbackTxMgr) AfterRollback(func() Error) Error {
	return NewError("HookError", "after rollback failed")
}

type recordingAfterRollbackTxMgr struct {
	TransactionManager
	hooks []func() Error
}

func (r *recordingAfterRollbackTxMgr) IsActive() bool              { return true }
func (r *recordingAfterRollbackTxMgr) GetContext() context.Context { return context.Background() }
func (r *recordingAfterRollbackTxMgr) AfterRollback(fn func() Error) Error {
	r.hooks = append(r.hooks, fn)
	return nil
}

type fakeCommitTrackerTx struct {
	MongoTransactional
	committed atomic.Bool
	marked    bool
}

func (f *fakeCommitTrackerTx) MarkPartialCommitHook(any) (*atomic.Bool, bool) {
	if f.marked {
		return &f.committed, false
	}
	f.marked = true
	return &f.committed, true
}

func (f *fakeCommitTrackerTx) Database() *mongo.Database { return nil }

func newTestCacheManager(extra ...cachecore.L2StoreEngine) *cache.DefaultCacheManager {
	cfg := cachecore.DefaultCacheConfig()
	cfg.TTL = 5 * time.Minute
	var l2Engines map[string]cachecore.L2StoreEngine
	if len(extra) > 0 {
		l2Engines = map[string]cachecore.L2StoreEngine{"fake": extra[0]}
	}
	cm := cache.NewCacheManager(
		&cache.ManagerConfig{Defaults: cfg},
		l2Engines,
		nil,
		OptionalEmpty[cachecore.InvalidationBus](),
		nil,
		GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"),
	)
	DeferCleanup(func() {
		Expect(cm.Close()).NotTo(HaveOccurred())
	})
	return cm
}

var _ = Describe("Repository Caching Helpers", func() {
	BeforeEach(func() {
		ExportResetCacheRegionRegistry()
	})

	It("covers helper utilities, ID extraction, region registration, and eligibility rules", func() {
		Expect(ExportDefaultEntityCacheName[cacheTestDoc]()).To(Equal("cachetestdoc"))
		Expect(ExportDefaultEntityCacheName[*cacheTestDoc]()).To(Equal("cachetestdoc"))
		type anonWrap = struct{ X int }
		Expect(ExportDefaultEntityCacheName[anonWrap]()).To(Equal("entity"))

		// fieldHasOmitEmpty
		Expect(ExportFieldHasOmitEmpty(reflect.TypeFor[explicitZeroIDDoc](), []int{0}, false)).To(BeFalse())
		Expect(ExportFieldHasOmitEmpty(reflect.TypeFor[omitEmptyZeroIDDoc](), []int{0}, false)).To(BeTrue())
		Expect(ExportFieldHasOmitEmpty(reflect.TypeFor[jsonTagIDDoc](), []int{0}, true)).To(BeTrue())
		Expect(ExportFieldHasOmitEmpty(reflect.TypeFor[jsonTagIDDoc](), []int{0}, false)).To(BeFalse())
		Expect(ExportFieldHasOmitEmpty(reflect.TypeFor[inlinePtrIDDoc](), []int{0, 0}, false)).To(BeTrue())
		Expect(ExportFieldHasOmitEmpty(reflect.TypeFor[noIDDoc](), nil, false)).To(BeFalse())

		// buildIDExtractor: no _id field
		Expect(ExportBuildIDExtractor[noIDDoc, string]()).To(BeNil())

		// buildIDExtractor: explicit non-omitempty zero value IS extractable
		expExt := ExportBuildIDExtractor[explicitZeroIDDoc, string]()
		Expect(expExt).NotTo(BeNil())
		_, ok := expExt(nil)
		Expect(ok).To(BeFalse())
		id, ok := expExt(&explicitZeroIDDoc{ID: ""})
		Expect(ok).To(BeTrue())
		Expect(id).To(Equal(""))
		id, ok = expExt(&explicitZeroIDDoc{ID: "abc"})
		Expect(ok).To(BeTrue())
		Expect(id).To(Equal("abc"))

		// buildIDExtractor: omitempty zero value is NOT extractable
		omitExt := ExportBuildIDExtractor[omitEmptyZeroIDDoc, string]()
		_, ok = omitExt(&omitEmptyZeroIDDoc{ID: ""})
		Expect(ok).To(BeFalse())
		id, ok = omitExt(&omitEmptyZeroIDDoc{ID: "xyz"})
		Expect(ok).To(BeTrue())
		Expect(id).To(Equal("xyz"))

		// buildIDExtractor: ObjectID zero is NOT extractable
		oidExt := ExportBuildIDExtractor[cacheTestDoc, primitive.ObjectID]()
		_, ok = oidExt(&cacheTestDoc{})
		Expect(ok).To(BeFalse())
		genOID := primitive.NewObjectID()
		gotOID, ok := oidExt(&cacheTestDoc{ID: genOID})
		Expect(ok).To(BeTrue())
		Expect(gotOID).To(Equal(genOID))

		// buildIDExtractor: wrong K type returns false
		wrongExt := ExportBuildIDExtractor[cacheTestDoc, uint64]()
		_, ok = wrongExt(&cacheTestDoc{ID: genOID})
		Expect(ok).To(BeFalse())

		// buildIDExtractor: pointer ID field (nil, non-nil as value K, non-nil as ptr K)
		ptrValExt := ExportBuildIDExtractor[ptrIDDoc, string]()
		_, ok = ptrValExt(&ptrIDDoc{})
		Expect(ok).To(BeFalse())
		sVal := "p1"
		gotS, ok := ptrValExt(&ptrIDDoc{ID: &sVal})
		Expect(ok).To(BeTrue())
		Expect(gotS).To(Equal("p1"))
		ptrKeyExt := ExportBuildIDExtractor[ptrIDDoc, *string]()
		gotP, ok := ptrKeyExt(&ptrIDDoc{ID: &sVal})
		Expect(ok).To(BeTrue())
		Expect(gotP).To(Equal(&sVal))

		// buildIDExtractor: nil inline struct pointer
		inlineExt := ExportBuildIDExtractor[inlinePtrIDDoc, string]()
		_, ok = inlineExt(&inlinePtrIDDoc{})
		Expect(ok).To(BeFalse())

		// buildIDExtractor: int and named-string IDs match BSON-encoded _id despite Go/decoded type difference
		intExt := ExportBuildIDExtractor[intIDDoc, int]()
		gotIntID, ok := intExt(&intIDDoc{ID: 42, Name: "n"})
		Expect(ok).To(BeTrue())
		Expect(gotIntID).To(Equal(42))

		namedExt := ExportBuildIDExtractor[namedStringIDDoc, namedStringID]()
		gotNamedID, ok := namedExt(&namedStringIDDoc{ID: "user-1", Name: "n"})
		Expect(ok).To(BeTrue())
		Expect(gotNamedID).To(Equal(namedStringID("user-1")))

		// buildIDExtractor: lossy time.Time IDs stay unextractable so fallback invalidation prevents stale keys
		timeExt := ExportBuildIDExtractor[timeIDDoc, time.Time]()
		_, ok = timeExt(&timeIDDoc{ID: time.Date(2026, 12, 29, 0, 0, 0, 1, time.UTC), Name: "t"})
		Expect(ok).To(BeFalse())

		// buildIDExtractor: field that fails direct BSON marshaling returns false cleanly
		failFieldExt := ExportBuildIDExtractor[failingMarshalIDDoc, failingMarshalField]()
		_, ok = failFieldExt(&failingMarshalIDDoc{Name: "x"})
		Expect(ok).To(BeFalse())

		// buildIDExtractor: custom MarshalBSON rewriting _id returns false so invalidation fallback runs
		mismatchExt := ExportBuildIDExtractor[mismatchedMarshalIDDoc, string]()
		_, ok = mismatchExt(&mismatchedMarshalIDDoc{ID: "A", Name: "alice"})
		Expect(ok).To(BeFalse())

		// buildStandaloneEvictFn
		fn0, err := ExportBuildStandaloneEvictFn(reflect.TypeFor[func()]())
		Expect(err).NotTo(HaveOccurred())
		Expect(fn0(nil)).To(BeNil())

		fn1, err := ExportBuildStandaloneEvictFn(reflect.TypeFor[func(string) Error]())
		Expect(err).NotTo(HaveOccurred())
		outs := fn1(nil)
		Expect(outs).To(HaveLen(1))
		Expect(outs[0].IsNil()).To(BeTrue())

		_, err = ExportBuildStandaloneEvictFn(reflect.TypeFor[func() (int, Error)]())
		Expect(err).To(HaveOccurred())
		_, err = ExportBuildStandaloneEvictFn(reflect.TypeFor[func() nonNilableErr]())
		Expect(err).To(HaveOccurred())
		_, err = ExportBuildStandaloneEvictFn(reflect.TypeFor[func() string]())
		Expect(err).To(HaveOccurred())

		// withTrailingErrorType
		syn := ExportWithTrailingErrorType(reflect.TypeFor[func(string) int64]())
		Expect(syn.NumIn()).To(Equal(1))
		Expect(syn.NumOut()).To(Equal(2))
		Expect(syn.Out(1)).To(Equal(reflect.TypeFor[Error]()))

		// isFieldCacheEligible
		Expect(ExportIsFieldCacheEligible(reflect.TypeFor[func() *cacheTestDoc](), &repo.FieldCacheMetadata{Mode: repo.FieldCacheSkip}, false)).To(BeFalse())
		Expect(ExportIsFieldCacheEligible(reflect.TypeFor[func() Error](), &repo.FieldCacheMetadata{Mode: repo.FieldCacheEvict}, true)).To(BeTrue())
		Expect(ExportIsFieldCacheEligible(reflect.TypeFor[func() Error](), &repo.FieldCacheMetadata{Mode: repo.FieldCacheDefault}, true)).To(BeFalse())
		Expect(ExportIsFieldCacheEligible(reflect.TypeFor[func()](), &repo.FieldCacheMetadata{Mode: repo.FieldCacheDefault}, false)).To(BeFalse())
		Expect(ExportIsFieldCacheEligible(reflect.TypeFor[func() (*cacheTestDoc, error)](), &repo.FieldCacheMetadata{Mode: repo.FieldCacheDefault}, false)).To(BeFalse())
		Expect(ExportIsFieldCacheEligible(reflect.TypeFor[func() error](), &repo.FieldCacheMetadata{Mode: repo.FieldCacheDefault}, false)).To(BeFalse())
		Expect(ExportIsFieldCacheEligible(reflect.TypeFor[func() *MongoQuery](), &repo.FieldCacheMetadata{Mode: repo.FieldCacheDefault}, false)).To(BeFalse())
		Expect(ExportIsFieldCacheEligible(reflect.TypeFor[func() Stream[cacheTestDoc]](), &repo.FieldCacheMetadata{Mode: repo.FieldCacheDefault}, false)).To(BeFalse())
		Expect(ExportIsFieldCacheEligible(reflect.TypeFor[func() func()](), &repo.FieldCacheMetadata{Mode: repo.FieldCacheDefault}, false)).To(BeFalse())
		Expect(ExportIsFieldCacheEligible(reflect.TypeFor[func() chan int](), &repo.FieldCacheMetadata{Mode: repo.FieldCacheDefault}, false)).To(BeFalse())
		Expect(ExportIsFieldCacheEligible(reflect.TypeFor[func() (*cacheTestDoc, Error)](), &repo.FieldCacheMetadata{Mode: repo.FieldCacheDefault}, false)).To(BeTrue())

		// collectRepoCacheRegions: Name > Region precedence, Evicts, implicit .l1, dedupe, empty skip
		meta := &repo.RepoMetadata{
			Name:        "ent",
			QueryRegion: "ent.q",
			Fields: map[string]repo.FieldCacheMetadata{
				"evField": {
					Evicts: []repo.FieldEvictMetadata{
						{Name: "ev_name", Region: "ev_ignored_region"},
						{Region: "ev_region_only"},
						{},
					},
				},
				"namedField":  {Name: "f_name", Region: "f_ignored_region"},
				"regionField": {Region: "f_region"},
				"l1Field":     {L1Only: true},
				"dupField":    {Name: "ent"},
			},
		}
		regions := ExportCollectRepoCacheRegions(meta, []string{"evField", "namedField", "regionField", "l1Field", "dupField"})
		Expect(regions).To(Equal([]string{"ent", "ent.q", "ev_name", "ev_region_only", "f_name", "f_region", "ent.q.l1"}))

		// registerCacheRegions & resolveDatabaseIdentity
		cm := newTestCacheManager()
		txNil := &customCtxMongoTx{db: nil}
		Expect(ExportResolveDatabaseIdentity(txNil)).To(BeIdenticalTo(txNil))
		Expect(ExportRegisterCacheRegions(cm, "db1", meta, []string{"namedField"}, "repo1")).NotTo(HaveOccurred())
		Expect(ExportRegisterCacheRegions(cm, "db1", meta, []string{"namedField"}, "repo1b")).NotTo(HaveOccurred())
		Expect(ExportRegisterCacheRegions(cm, "db2", meta, []string{"namedField"}, "repo2")).To(HaveOccurred())

		// mergeLoadContext: background provider, custom provider with value/deadline, loadCtx deadline fallback
		type k1 struct{}
		type k2 struct{}
		loadCtx := context.WithValue(context.Background(), k2{}, "from-load")
		merged := ExportMergeLoadContext(loadCtx, NewMongoSession(context.Background(), nil))
		Expect(merged.Value(k2{})).To(Equal("from-load"))

		providerCtx := context.WithValue(context.Background(), k1{}, "from-provider")
		loadWithCancel, cancelLoad := context.WithCancel(loadCtx)
		defer cancelLoad()
		merged2 := ExportMergeLoadContext(loadWithCancel, NewMongoSession(providerCtx, nil))
		Expect(merged2.Value(k1{})).To(Equal("from-provider"))
		Expect(merged2.Value(k2{})).To(Equal("from-load"))
		_, hasDeadline := merged2.Deadline()
		Expect(hasDeadline).To(BeFalse())

		providerCancelCtx, cancelProv := context.WithTimeout(providerCtx, time.Minute)
		defer cancelProv()
		merged3 := ExportMergeLoadContext(loadCtx, NewMongoSession(providerCancelCtx, nil))
		_, hasDeadline = merged3.Deadline()
		Expect(hasDeadline).To(BeTrue())

		// currentContext & resolveCacheManager
		var bareRepo MongoRepository[cacheTestDoc, primitive.ObjectID]
		Expect(ExportCurrentContext(&bareRepo)).To(Equal(context.Background()))
		Expect(ExportResolveCacheManager(&bareRepo, map[string]cachecore.CacheManager{"a": nil, "b": cm})).To(BeIdenticalTo(cm))
		Expect(ExportResolveCacheManager(&bareRepo, map[string]cachecore.CacheManager{"a": nil})).To(BeNil())

		// Defensive cache error warning branches
		logger := GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core")
		closedCM := cache.NewCacheManager(
			&cache.ManagerConfig{Defaults: cachecore.DefaultCacheConfig()},
			nil,
			nil,
			OptionalEmpty[cachecore.InvalidationBus](),
			nil,
			logger,
		)
		closedRC, rcErr := repo.NewRepositoryCache[cacheTestDoc, primitive.ObjectID](reflect.TypeFor[*cachedDocRepo](), closedCM, nil, nil)
		Expect(rcErr).NotTo(HaveOccurred())
		Expect(closedCM.Close()).NotTo(HaveOccurred())

		var r MongoRepository[cacheTestDoc, primitive.ObjectID]
		failTxMgr := &failingAfterRollbackTxMgr{active: false}
		ExportSetRepoCacheState(&r, failTxMgr, nil, logger, closedRC, nil)
		// nil object skipped in hasUnextractableID
		ExportInvalidateEntityCacheIfNeeded(context.Background(), &r, nil)
		// non-nil object with nil idExtractor triggers Clear -> logs warn on closed cache
		ExportInvalidateEntityCacheIfNeeded(context.Background(), &r, &cacheTestDoc{Name: "x"})
		// non-nil idExtractor returning false triggers Clear -> logs warn on closed cache
		ExportSetRepoCacheState(&r, failTxMgr, nil, logger, closedRC, ExportBuildIDExtractor[cacheTestDoc, primitive.ObjectID]())
		ExportInvalidateEntityCacheIfNeeded(context.Background(), &r, &cacheTestDoc{Name: "no-id"})
		ExportSetRepoCacheState(&r, failTxMgr, nil, logger, closedRC, nil)
		// invalidateAllAfterDelete triggers InvalidateAll -> logs warn on closed cache
		ExportInvalidateAllAfterDelete(context.Background(), &r)
		// registerPartialCommitInvalidation: inactive tx, non-tracker tx, AfterRollback registration error, and partial-commit invalidation failure
		ExportRegisterPartialCommitInvalidation(context.Background(), &r, &fakeCommitTrackerTx{})
		failTxMgr.active = true
		ExportRegisterPartialCommitInvalidation(context.Background(), &r, nil)
		tracker := &fakeCommitTrackerTx{}
		ExportRegisterPartialCommitInvalidation(context.Background(), &r, tracker)
		// duplicate hook registration returns early
		ExportRegisterPartialCommitInvalidation(context.Background(), &r, tracker)

		recTxMgr := &recordingAfterRollbackTxMgr{}
		ExportSetRepoCacheState(&r, recTxMgr, nil, logger, closedRC, nil)
		tracker2 := &fakeCommitTrackerTx{}
		ExportRegisterPartialCommitInvalidation(context.Background(), &r, tracker2)
		Expect(recTxMgr.hooks).To(HaveLen(1))
		// Before commit flag is set, hook is a no-op
		Expect(recTxMgr.hooks[0]()).NotTo(HaveOccurred())
		// Once commit flag is set, hook invokes InvalidateAll (logs warn on closed cache)
		tracker2.committed.Store(true)
		Expect(recTxMgr.hooks[0]()).NotTo(HaveOccurred())
	})
})

var _ = Describe("MongoRepository Caching Integration", Ordered, func() {
	var (
		mongodbContainer *container.MongoDBContainer
		mongoHost        string
		mongoPort        int
		clientA          *mongo.Client
		clientB          *mongo.Client
		dbA              *mongo.Database
		dbB              *mongo.Database
		cmdCount         atomic.Int64
	)

	BeforeAll(func() {
		ctx := context.Background()
		var err error
		mongodbContainer, err = container.Run(ctx, "mongo:7", container.WithReplicaSet("rs0"))
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			Expect(testcontainers.TerminateContainer(mongodbContainer)).NotTo(HaveOccurred())
		})

		host, err := mongodbContainer.Host(ctx)
		Expect(err).NotTo(HaveOccurred())
		mappedPort, err := mongodbContainer.MappedPort(ctx, "27017/tcp")
		Expect(err).NotTo(HaveOccurred())
		mongoHost = host
		mongoPort = int(mappedPort.Num())

		monitor := &event.CommandMonitor{
			Started: func(_ context.Context, _ *event.CommandStartedEvent) {
				cmdCount.Add(1)
			},
		}
		clientA, err = NewMongoClientBuilder().
			WithHost(mongoHost).
			WithPort(mongoPort).
			WithDirectConnection(true).
			WithOptions(func(opts *options.ClientOptions) {
				opts.SetMonitor(monitor)
			}).
			Build(ctx)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_ = clientA.Disconnect(context.Background())
		})

		clientB, err = NewMongoClientBuilder().
			WithHost(mongoHost).
			WithPort(mongoPort).
			WithDirectConnection(true).
			Build(ctx)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_ = clientB.Disconnect(context.Background())
		})

		dbA = clientA.Database("cache_test_db_a")
		dbB = clientB.Database("cache_test_db_b")
	})

	BeforeEach(func() {
		ExportResetCacheRegionRegistry()
		GetContainer().Reset()
		Expect(dbA.Drop(context.Background())).NotTo(HaveOccurred())
		Expect(dbB.Drop(context.Background())).NotTo(HaveOccurred())
		cmdCount.Store(0)
	})

	mustAddBeam := func(beam any) {
		_, err := GetContainer().AddBeamFor(beam)
		Expect(err).NotTo(HaveOccurred())
	}

	wireRepo := func(target any, tx MongoTransactional, cm cachecore.CacheManager) Error {
		mustAddBeam(tx)
		if cm != nil {
			mustAddBeam(cm)
		}
		mustAddBeam(target)
		GetContainer().EnableScanning()
		return GetContainer().Initialize()
	}

	newMgr := func(db *mongo.Database, txMgr ...TransactionManager) *MongoTransactionalManager {
		mgr := MongoTransactionalManager{}.New().WithDatabase(db)
		if len(txMgr) > 0 {
			mgr = mgr.WithTransactionManager(txMgr[0])
		}
		return mgr
	}

	initTxMgr := func() TransactionManager {
		GetContainer().Reset()
		ExportResetCacheRegionRegistry()
		GetContainer().EnableScanning()
		Expect(GetContainer().Initialize()).NotTo(HaveOccurred())
		return GetBeamScopedInstance[TransactionManager]()
	}

	It("leaves uncached repositories with Cache() == nil", func() {
		r := &plainUncachedRepo{}
		Expect(wireRepo(r, newMgr(dbA), nil)).NotTo(HaveOccurred())
		Expect(r.Cache()).To(BeNil())
		exists, err := r.ExistsById(primitive.NewObjectID())
		Expect(err).NotTo(HaveOccurred())
		Expect(exists).To(BeFalse())
	})

	It("supports Cacheable CRUD, ExistsById fast path, uncached FindAll/Count, derived queries, bypasses, and standalone evictions", func() {
		cm := newTestCacheManager()
		r := &cachedDocRepo{}
		Expect(wireRepo(r, newMgr(dbA), cm)).NotTo(HaveOccurred())
		Expect(r.Cache()).NotTo(BeNil())

		// Save + FindById hit + ExistsById cache hit fast path
		saved, err := r.Save(&cacheTestDoc{Name: "alice", Role: "admin", Active: true})
		Expect(err).NotTo(HaveOccurred())
		Expect(saved.ID.IsZero()).To(BeFalse())

		cmdCount.Store(0)
		found, ok := r.FindById(saved.ID).Get()
		Expect(ok).To(BeTrue())
		Expect(found.Name).To(Equal("alice"))
		Expect(cmdCount.Load()).To(Equal(int64(0)))

		exists, err := r.ExistsById(saved.ID)
		Expect(err).NotTo(HaveOccurred())
		Expect(exists).To(BeTrue())
		Expect(cmdCount.Load()).To(Equal(int64(0)))
		// Cache miss delegates to existsByIdDB
		existsMiss, err := r.ExistsById(primitive.NewObjectID())
		Expect(err).NotTo(HaveOccurred())
		Expect(existsMiss).To(BeFalse())

		// FindAll & Count remain uncached
		all, err := r.FindAll()
		Expect(err).NotTo(HaveOccurred())
		Expect(all).To(HaveLen(1))
		Expect(cmdCount.Load()).To(BeNumerically(">", 0))
		beforeCount := cmdCount.Load()
		cnt, err := r.Count()
		Expect(err).NotTo(HaveOccurred())
		Expect(cnt).To(Equal(int64(1)))
		Expect(cmdCount.Load()).To(BeNumerically(">", beforeCount))

		// CacheNil on missing FindById
		missingID := primitive.NewObjectID()
		Expect(r.FindById(missingID).IsEmpty()).To(BeTrue())
		cmdCount.Store(0)
		Expect(r.FindById(missingID).IsEmpty()).To(BeTrue())
		Expect(cmdCount.Load()).To(Equal(int64(0)))

		// Derived queries: find*, countBy*, existsBy* (1-return and 2-return)
		cmdCount.Store(0)
		Expect(r.findByName("alice").Name).To(Equal("alice"))
		Expect(r.findByName("alice").Name).To(Equal("alice"))
		Expect(cmdCount.Load()).To(Equal(int64(1)))

		cmdCount.Store(0)
		uErr, err := r.findWithErrorByName("alice")
		Expect(err).NotTo(HaveOccurred())
		Expect(uErr.Name).To(Equal("alice"))
		uErr, err = r.findWithErrorByName("alice")
		Expect(err).NotTo(HaveOccurred())
		Expect(uErr.Name).To(Equal("alice"))
		Expect(cmdCount.Load()).To(Equal(int64(1)))

		cmdCount.Store(0)
		opt, ok := r.findOneByName("nobody").Get()
		Expect(ok).To(BeFalse())
		Expect(opt).To(BeNil())
		Expect(r.findOneByName("nobody").IsEmpty()).To(BeTrue())
		Expect(cmdCount.Load()).To(Equal(int64(1)))

		// Variadic MongoQueryFunc caches when empty and bypasses when non-empty
		cmdCount.Store(0)
		Expect(r.findAllByName("alice")).To(HaveLen(1))
		Expect(r.findAllByName("alice")).To(HaveLen(1))
		Expect(cmdCount.Load()).To(Equal(int64(1)))
		Expect(r.findAllByName("alice", func(q *MongoQuery) *MongoQuery { return q.Limit(1) })).To(HaveLen(1))
		Expect(cmdCount.Load()).To(Equal(int64(2)))

		// countBy* & existsBy*
		cmdCount.Store(0)
		Expect(r.countByRole("admin")).To(Equal(int64(1)))
		Expect(r.countByRole("admin")).To(Equal(int64(1)))
		Expect(cmdCount.Load()).To(Equal(int64(1)))

		cmdCount.Store(0)
		cVal, err := r.countWithErrByRole("admin")
		Expect(err).NotTo(HaveOccurred())
		Expect(cVal).To(Equal(int64(1)))
		cVal, err = r.countWithErrByRole("admin")
		Expect(err).NotTo(HaveOccurred())
		Expect(cVal).To(Equal(int64(1)))
		Expect(cmdCount.Load()).To(Equal(int64(1)))

		cmdCount.Store(0)
		Expect(r.existsByName("alice")).To(BeTrue())
		Expect(r.existsByName("alice")).To(BeTrue())
		Expect(cmdCount.Load()).To(Equal(int64(1)))

		cmdCount.Store(0)
		eVal, err := r.existsWithErrByName("alice")
		Expect(err).NotTo(HaveOccurred())
		Expect(eVal).To(BeTrue())
		eVal, err = r.existsWithErrByName("alice")
		Expect(err).NotTo(HaveOccurred())
		Expect(eVal).To(BeTrue())
		Expect(cmdCount.Load()).To(Equal(int64(1)))

		// CacheSkip, Stream[T], *MongoQuery always bypass caching
		cmdCount.Store(0)
		Expect(r.findUncachedByName("alice")).NotTo(BeNil())
		Expect(r.findUncachedByName("alice")).NotTo(BeNil())
		Expect(cmdCount.Load()).To(Equal(int64(2)))

		cmdCount.Store(0)
		Expect(r.streamAllByName("alice").ToSlice()).To(HaveLen(1))
		Expect(r.streamAllByName("alice").ToSlice()).To(HaveLen(1))
		Expect(cmdCount.Load()).To(Equal(int64(2)))

		q := r.queryAllByName("alice")
		Expect(q).NotTo(BeNil())

		// Standalone @:"CacheEvict" triggers
		Expect(r.evictByName("alice")).NotTo(HaveOccurred())
		cmdCount.Store(0)
		Expect(r.findByName("alice").Name).To(Equal("alice"))
		Expect(cmdCount.Load()).To(Equal(int64(1)))

		r.evictIgnored()
		r.evictAll()
		cmdCount.Store(0)
		Expect(r.FindById(saved.ID).IsPresent()).To(BeTrue())
		Expect(cmdCount.Load()).To(Equal(int64(1)))

		// SaveAll + Delete + DeleteById (+ cached error return branches)
		_, err = r.Save(nil)
		Expect(err).To(HaveOccurred())
		_, err = r.SaveAll([]*cacheTestDoc{nil})
		Expect(err).To(HaveOccurred())
		Expect(r.Delete(nil)).To(HaveOccurred())
		d1 := &cacheTestDoc{Name: "bob", Role: "user", Active: true}
		d2 := &cacheTestDoc{Name: "carol", Role: "user", Active: true}
		_, err = r.SaveAll([]*cacheTestDoc{d1, d2})
		Expect(err).NotTo(HaveOccurred())
		Expect(r.Delete(d1)).NotTo(HaveOccurred())
		Expect(r.DeleteById(d2.ID)).NotTo(HaveOccurred())

		// SaveAll partial bulk-write error conservatively invalidates cache (unique index violation on 2nd doc)
		_, idxErr := r.EnsureIndexes(context.Background(), mongo.IndexModel{
			Keys:    bson.D{{Key: "name", Value: 1}},
			Options: options.Index().SetUnique(true),
		})
		Expect(idxErr).NotTo(HaveOccurred())
		first, err := r.Save(&cacheTestDoc{Name: "bulk-first", Role: "u"})
		Expect(err).NotTo(HaveOccurred())
		_, err = r.Save(&cacheTestDoc{Name: "bulk-dup", Role: "u"})
		Expect(err).NotTo(HaveOccurred())
		Expect(r.FindById(first.ID).IsPresent()).To(BeTrue())
		first.Name = "bulk-first-updated"
		_, bulkErr := r.SaveAll([]*cacheTestDoc{first, {Name: "bulk-dup", Role: "u"}})
		Expect(bulkErr).To(HaveOccurred())
		reloaded, ok := r.FindById(first.ID).Get()
		Expect(ok).To(BeTrue())
		Expect(reloaded.Name).To(Equal("bulk-first-updated"))

		// Partial bulk-write recovery detaches from canceled request context so L2/L1 invalidation still completes
		fakeL2 := cachetesting.NewFakeL2Store("fake:primary", nil)
		l2Cfg := cachecore.DefaultCacheConfig()
		l2Cfg.TTL = 5 * time.Minute
		l2Cfg.L2.Provider = "fake:primary"
		canceledL2CM := cache.NewCacheManager(
			&cache.ManagerConfig{Defaults: l2Cfg},
			map[string]cachecore.L2StoreEngine{"fake": &fakeL2Engine{store: fakeL2}},
			nil,
			OptionalEmpty[cachecore.InvalidationBus](),
			nil,
			GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"),
		)
		DeferCleanup(func() {
			Expect(canceledL2CM.Close()).NotTo(HaveOccurred())
		})
		txMgrBulk := GetBeamScopedInstance[TransactionManager]()
		canceledL2RC, rcErr := repo.NewRepositoryCache[cacheTestDoc, primitive.ObjectID](reflect.TypeFor[*cachedDocRepo](), canceledL2CM, txMgrBulk, ExportBuildIDExtractor[cacheTestDoc, primitive.ObjectID](dbA.Collection("cache_test_docs")))
		Expect(rcErr).NotTo(HaveOccurred())
		var cancelBulkRepo cachedDocRepo
		ExportSetRepoCacheState(&cancelBulkRepo.MongoRepository, txMgrBulk, newMgr(dbA, txMgrBulk), GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"), canceledL2RC, ExportBuildIDExtractor[cacheTestDoc, primitive.ObjectID](dbA.Collection("cache_test_docs")))

		cancelDoc, err := cancelBulkRepo.Save(&cacheTestDoc{Name: "bulk-cancel-old", Role: "u"})
		Expect(err).NotTo(HaveOccurred())
		// Warm both L1 and L2 with "bulk-cancel-old"
		warmed, ok := cancelBulkRepo.FindById(cancelDoc.ID).Get()
		Expect(ok).To(BeTrue())
		Expect(warmed.Name).To(Equal("bulk-cancel-old"))

		// Cancel request context right after partial bulk progress so SaveAll fails while doc 1 is updated
		cancelDoc.Name = "bulk-cancel-new"
		var cancelBulkFn context.CancelFunc
		var canceledCtx context.Context
		canceledCtx, cancelBulkFn = context.WithCancel(context.Background())
		var hookArmed atomic.Bool
		hookClient, err := NewMongoClientBuilder().
			WithHost(mongoHost).
			WithPort(mongoPort).
			WithDirectConnection(true).
			WithOptions(func(opts *options.ClientOptions) {
				opts.SetMonitor(&event.CommandMonitor{
					Succeeded: func(_ context.Context, evt *event.CommandSucceededEvent) {
						if hookArmed.Load() && evt.CommandName == "update" {
							cancelBulkFn()
						}
					},
				})
			}).
			Build(context.Background())
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_ = hookClient.Disconnect(context.Background())
		})
		hookDB := hookClient.Database(dbA.Name())
		ExportSetRepoCacheState(&cancelBulkRepo.MongoRepository, txMgrBulk, newMgr(hookDB, txMgrBulk), GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"), canceledL2RC, ExportBuildIDExtractor[cacheTestDoc, primitive.ObjectID](hookDB.Collection("cache_test_docs")))

		hookArmed.Store(true)
		txMgrBulk.SetContext(canceledCtx)
		_, cancelBulkErr := cancelBulkRepo.SaveAll([]*cacheTestDoc{cancelDoc, {Name: "bulk-dup", Role: "u"}})
		hookArmed.Store(false)
		txMgrBulk.ClearContext()
		Expect(cancelBulkErr).To(HaveOccurred())

		// A fresh CacheManager sharing the same L2 store proves L2 generation was bumped despite the canceled request context.
		// Without context.WithoutCancel, L2 Clear aborts on ctx.Done() and this read returns stale "bulk-cancel-old".
		verifyL2CM := cache.NewCacheManager(
			&cache.ManagerConfig{Defaults: l2Cfg},
			map[string]cachecore.L2StoreEngine{"fake": &fakeL2Engine{store: fakeL2}},
			nil,
			OptionalEmpty[cachecore.InvalidationBus](),
			nil,
			GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"),
		)
		DeferCleanup(func() {
			Expect(verifyL2CM.Close()).NotTo(HaveOccurred())
		})
		verifyL2RC, rcErr := repo.NewRepositoryCache[cacheTestDoc, primitive.ObjectID](reflect.TypeFor[*cachedDocRepo](), verifyL2CM, txMgrBulk, ExportBuildIDExtractor[cacheTestDoc, primitive.ObjectID](dbA.Collection("cache_test_docs")))
		Expect(rcErr).NotTo(HaveOccurred())
		var verifyRepo cachedDocRepo
		ExportSetRepoCacheState(&verifyRepo.MongoRepository, txMgrBulk, newMgr(dbA, txMgrBulk), GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"), verifyL2RC, ExportBuildIDExtractor[cacheTestDoc, primitive.ObjectID](dbA.Collection("cache_test_docs")))
		afterCancel, ok := verifyRepo.FindById(cancelDoc.ID).Get()
		Expect(ok).To(BeTrue())
		Expect(afterCancel.Name).To(Equal("bulk-cancel-new"))

		// Partial bulk-write invalidation failure on closed cache logs warning without masking write error
		closedBulkCM := cache.NewCacheManager(
			&cache.ManagerConfig{Defaults: cachecore.DefaultCacheConfig()},
			nil,
			nil,
			OptionalEmpty[cachecore.InvalidationBus](),
			nil,
			GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"),
		)
		closedBulkRC, rcErr := repo.NewRepositoryCache[cacheTestDoc, primitive.ObjectID](reflect.TypeFor[*cachedDocRepo](), closedBulkCM, txMgrBulk, nil)
		Expect(rcErr).NotTo(HaveOccurred())
		Expect(closedBulkCM.Close()).NotTo(HaveOccurred())
		var warnRepo cachedDocRepo
		ExportSetRepoCacheState(&warnRepo.MongoRepository, txMgrBulk, newMgr(dbA, txMgrBulk), GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"), closedBulkRC, nil)
		_, warnBulkErr := warnRepo.SaveAll([]*cacheTestDoc{{Name: "bulk-dup", Role: "u"}})
		Expect(warnBulkErr).To(HaveOccurred())

		// Derived deleteBy...: untagged auto-invalidates, CacheSkip does not, CacheEvict evicts target key
		_, err = r.Save(&cacheTestDoc{Name: "dave", Role: "temp", Active: true})
		Expect(err).NotTo(HaveOccurred())
		Expect(r.findByName("dave")).NotTo(BeNil())
		Expect(r.deleteSkipByRole("temp")).NotTo(HaveOccurred())
		// CacheSkip did not invalidate cached entry
		cmdCount.Store(0)
		Expect(r.findByName("dave")).NotTo(BeNil())
		Expect(cmdCount.Load()).To(Equal(int64(0)))

		Expect(r.deleteByRole("temp")).NotTo(HaveOccurred())
		Expect(r.findByName("dave")).To(BeNil())

		_, err = r.Save(&cacheTestDoc{Name: "eve", Role: "temp2", Active: true})
		Expect(err).NotTo(HaveOccurred())
		Expect(r.deleteCountByRole("temp2")).To(Equal(int64(1)))
		Expect(r.findByName("eve")).To(BeNil())

		_, err = r.Save(&cacheTestDoc{Name: "frank", Role: "temp3", Active: true})
		Expect(err).NotTo(HaveOccurred())
		delN, err := r.deleteCountErrByRole("temp3")
		Expect(err).NotTo(HaveOccurred())
		Expect(delN).To(Equal(int64(1)))
		Expect(r.findByName("frank")).To(BeNil())

		_, err = r.Save(&cacheTestDoc{Name: "grace", Role: "ev", Active: true})
		Expect(err).NotTo(HaveOccurred())
		Expect(r.findByName("grace")).NotTo(BeNil())
		Expect(r.deleteEvictByName("grace")).NotTo(HaveOccurred())
		Expect(r.findByName("grace")).To(BeNil())

		_, err = r.Save(&cacheTestDoc{Name: "heidi", Role: "ev", Active: true})
		Expect(err).NotTo(HaveOccurred())
		Expect(r.findByName("heidi")).NotTo(BeNil())
		Expect(r.deleteEvictCntByName("heidi")).To(Equal(int64(1)))
		Expect(r.findByName("heidi")).To(BeNil())

		_, err = r.Save(&cacheTestDoc{Name: "ivan", Role: "ev", Active: true})
		Expect(err).NotTo(HaveOccurred())
		Expect(r.findByName("ivan")).NotTo(BeNil())
		delN, err = r.deleteEvictErrByName("ivan")
		Expect(err).NotTo(HaveOccurred())
		Expect(delN).To(Equal(int64(1)))
		Expect(r.findByName("ivan")).To(BeNil())
	})

	It("handles explicit non-omitempty zero _id, unextractable _id fallback, and INVALIDATE SaveMode", func() {
		cm := newTestCacheManager()
		zeroRepo := &explicitZeroRepo{}
		Expect(wireRepo(zeroRepo, newMgr(dbA), cm)).NotTo(HaveOccurred())

		_, err := zeroRepo.Save(&explicitZeroIDDoc{ID: "", Name: "zero-v1"})
		Expect(err).NotTo(HaveOccurred())
		got, ok := zeroRepo.FindById("").Get()
		Expect(ok).To(BeTrue())
		Expect(got.Name).To(Equal("zero-v1"))

		// Unextractable _id fallback clears entity cache on SaveMode=AUTO and UPDATE
		GetContainer().Reset()
		ExportResetCacheRegionRegistry()
		noIDRepo := &noIDCachedRepo{}
		noIDUpd := &noIDUpdateCachedRepo{}
		mustAddBeam(newMgr(dbA))
		mustAddBeam(cm)
		mustAddBeam(noIDRepo)
		mustAddBeam(noIDUpd)
		GetContainer().EnableScanning()
		Expect(GetContainer().Initialize()).NotTo(HaveOccurred())
		_, err = noIDRepo.Save(&noIDDoc{Name: "auto-1"})
		Expect(err).NotTo(HaveOccurred())
		_, err = noIDUpd.Save(&noIDDoc{Name: "upd-1"})
		Expect(err).NotTo(HaveOccurred())

		// SaveMode=INVALIDATE evicts entity cache on Save
		GetContainer().Reset()
		ExportResetCacheRegionRegistry()
		invRepo := &invalidateModeCachedRepo{}
		Expect(wireRepo(invRepo, newMgr(dbA), cm)).NotTo(HaveOccurred())
		saved, err := invRepo.Save(&cacheTestDoc{Name: "inv1", Role: "r"})
		Expect(err).NotTo(HaveOccurred())
		Expect(invRepo.FindById(saved.ID).IsPresent()).To(BeTrue())
		saved.Name = "inv2"
		_, err = invRepo.Save(saved)
		Expect(err).NotTo(HaveOccurred())
		cmdCount.Store(0)
		updated, ok := invRepo.FindById(saved.ID).Get()
		Expect(ok).To(BeTrue())
		Expect(updated.Name).To(Equal("inv2"))
		Expect(cmdCount.Load()).To(Equal(int64(1)))
	})

	It("handles FindById errors, nil collection, cache backend failure fallback, and custom provider contexts", func() {
		cm := newTestCacheManager()

		// nil DB -> FindById returns empty without caching
		nilDBRepo := &cachedDocRepo{}
		Expect(wireRepo(nilDBRepo, &customCtxMongoTx{db: nil, val: "v"}, cm)).NotTo(HaveOccurred())
		Expect(nilDBRepo.FindById(primitive.NewObjectID()).IsEmpty()).To(BeTrue())

		// Custom provider context error -> DB/session error is never negative-cached or double-queried
		GetContainer().Reset()
		ExportResetCacheRegionRegistry()
		errTx := &customCtxMongoTx{db: dbA, val: "req-1", err: NewError("SessionFail", "boom")}
		errRepo := &cachedDocRepo{}
		Expect(wireRepo(errRepo, errTx, cm)).NotTo(HaveOccurred())
		Expect(errRepo.FindById(primitive.NewObjectID()).IsEmpty()).To(BeTrue())

		// FindById DB error on direct bypass path & decode error via closed client
		GetContainer().Reset()
		ExportResetCacheRegionRegistry()
		closedClient, err := NewMongoClientBuilder().WithHost(mongoHost).WithPort(mongoPort).WithDirectConnection(true).Build()
		Expect(err).NotTo(HaveOccurred())
		Expect(closedClient.Disconnect(context.Background())).NotTo(HaveOccurred())
		badRepo := &cachedDocRepo{}
		Expect(wireRepo(badRepo, newMgr(closedClient.Database("closed_db")), cm)).NotTo(HaveOccurred())
		Expect(badRepo.FindById(primitive.NewObjectID()).IsEmpty()).To(BeTrue())
		Expect(badRepo.DeleteById(primitive.NewObjectID())).To(HaveOccurred())
		Expect(badRepo.findByName("x")).To(BeNil())
		Expect(badRepo.deleteByRole("x")).To(HaveOccurred())
		Expect(badRepo.deleteCountByRole("x")).To(Equal(int64(0)))
		_, delErr := badRepo.deleteEvictErrByName("x")
		Expect(delErr).To(HaveOccurred())
		Expect(badRepo.deleteEvictCntByName("x")).To(Equal(int64(0)))

		// Cache backend error falls back to DB
		GetContainer().Reset()
		ExportResetCacheRegionRegistry()
		fallbackCM := cache.NewCacheManager(
			&cache.ManagerConfig{Defaults: cachecore.DefaultCacheConfig()},
			nil,
			nil,
			OptionalEmpty[cachecore.InvalidationBus](),
			nil,
			GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"),
		)
		fbRepo := &cachedDocRepo{}
		Expect(wireRepo(fbRepo, newMgr(dbA), fallbackCM)).NotTo(HaveOccurred())
		saved, saveErr := fbRepo.Save(&cacheTestDoc{Name: "fb", Role: "r"})
		Expect(saveErr).NotTo(HaveOccurred())
		Expect(fallbackCM.Close()).NotTo(HaveOccurred())
		got, ok := fbRepo.FindById(saved.ID).Get()
		Expect(ok).To(BeTrue())
		Expect(got.Name).To(Equal("fb"))

		// Custom provider context merged with active mongo.Session
		sess, sessErr := clientA.StartSession()
		Expect(sessErr).NotTo(HaveOccurred())
		defer sess.EndSession(context.Background())
		merged := ExportMergeLoadContext(context.Background(), NewMongoSession(context.WithValue(context.Background(), customProviderCtxKey{}, "sess-val"), sess))
		Expect(mongo.SessionFromContext(merged)).To(BeIdenticalTo(sess))
		Expect(merged.Value(customProviderCtxKey{})).To(Equal("sess-val"))
	})

	It("coordinates transactions, BypassTx, rollback, and multi-client partial commits", func() {
		cm := newTestCacheManager()
		rA := &cachedDocRepo{}
		Expect(wireRepo(rA, newMgr(dbA), cm)).NotTo(HaveOccurred())
		txMgr := GetBeamScopedInstance[TransactionManager]()

		saved, err := rA.Save(&cacheTestDoc{Name: "tx-initial", Role: "r"})
		Expect(err).NotTo(HaveOccurred())
		Expect(rA.FindById(saved.ID).IsPresent()).To(BeTrue())
		Expect(rA.findByName("tx-initial")).NotTo(BeNil())
		Expect(rA.findFastByName("tx-initial")).NotTo(BeNil())

		// Inside active tx: FindById bypasses cache, BypassTx field hits cache, rollback discards deferred update
		txErr := txMgr.Transactional(func() Error {
			saved.Name = "tx-rolled-back"
			_, sErr := rA.Save(saved)
			Expect(sErr).NotTo(HaveOccurred())
			inTx, ok := rA.FindById(saved.ID).Get()
			Expect(ok).To(BeTrue())
			Expect(inTx.Name).To(Equal("tx-rolled-back"))

			// BypassTx reads committed cached entry even inside active tx
			cmdCount.Store(0)
			Expect(rA.findFastByName("tx-initial").Name).To(Equal("tx-initial"))
			Expect(cmdCount.Load()).To(Equal(int64(0)))

			return NewError("RollbackErr", "rollback")
		})
		Expect(txErr).To(HaveOccurred())
		afterRB, ok := rA.FindById(saved.ID).Get()
		Expect(ok).To(BeTrue())
		Expect(afterRB.Name).To(Equal("tx-initial"))

		// Partial multi-client commit: dbA commits, dbB fails commit -> AfterRollback invalidates dbA cache
		txMgr = initTxMgr()
		mgrA := newMgr(dbA, txMgr)
		mgrB := newMgr(dbB, txMgr)
		isoA := &isolatedSplitDocRepoA{}
		isoB := &isolatedSplitDocRepoB{}
		logger := GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core")
		rcA, rcErr := repo.NewRepositoryCache[cacheTestDoc, primitive.ObjectID](reflect.TypeFor[*isolatedSplitDocRepoA](), cm, txMgr, ExportBuildIDExtractor[cacheTestDoc, primitive.ObjectID](dbA.Collection("cache_test_docs")))
		Expect(rcErr).NotTo(HaveOccurred())
		rcB, rcErr := repo.NewRepositoryCache[cacheTestDoc, primitive.ObjectID](reflect.TypeFor[*isolatedSplitDocRepoB](), cm, txMgr, ExportBuildIDExtractor[cacheTestDoc, primitive.ObjectID](dbB.Collection("cache_test_docs")))
		Expect(rcErr).NotTo(HaveOccurred())
		ExportSetRepoCacheState(&isoA.MongoRepository, txMgr, mgrA, logger, rcA, ExportBuildIDExtractor[cacheTestDoc, primitive.ObjectID](dbA.Collection("cache_test_docs")))
		ExportSetRepoCacheState(&isoB.MongoRepository, txMgr, mgrB, logger, rcB, ExportBuildIDExtractor[cacheTestDoc, primitive.ObjectID](dbB.Collection("cache_test_docs")))

		docA, err := isoA.Save(&cacheTestDoc{Name: "p-a-1"})
		Expect(err).NotTo(HaveOccurred())
		docB, err := isoB.Save(&cacheTestDoc{Name: "p-b-1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(isoA.FindById(docA.ID).IsPresent()).To(BeTrue())
		Expect(isoB.FindById(docB.ID).IsPresent()).To(BeTrue())

		partialErr := txMgr.Transactional(func() Error {
			docA.Name = "p-a-2"
			_, sErr := isoA.Save(docA)
			Expect(sErr).NotTo(HaveOccurred())
			docB.Name = "p-b-2"
			_, sErr = isoB.Save(docB)
			Expect(sErr).NotTo(HaveOccurred())
			// Force dbB's transaction to abort server-side so dbA commits while dbB fails commit
			Expect(mgrB.Rollback()).NotTo(HaveOccurred())
			return nil
		})
		Expect(partialErr).To(HaveOccurred())

		// dbA committed so its cache was invalidated -> reloads "p-a-2"
		cmdCount.Store(0)
		gotA, ok := isoA.FindById(docA.ID).Get()
		Expect(ok).To(BeTrue())
		Expect(gotA.Name).To(Equal("p-a-2"))
		Expect(cmdCount.Load()).To(BeNumerically(">", 0))

		// dbB rolled back so its cache entry stays intact ("p-b-1")
		gotB, ok := isoB.FindById(docB.ID).Get()
		Expect(ok).To(BeTrue())
		Expect(gotB.Name).To(Equal("p-b-1"))
	})

	It("handles missing CacheManager with warning and safe no-op standalone evict", func() {
		r := &cachedDocRepoNoCM{}
		Expect(wireRepo(r, newMgr(dbA), nil)).NotTo(HaveOccurred())
		Expect(r.Cache()).To(BeNil())
		Expect(func() { r.evictAll() }).NotTo(Panic())
	})

	It("fails fast on invalid tags, standalone evict signatures, delete read-caching, resolver conflict, L2/L1 conflicts, and cross-DB collisions", func() {
		cm := newTestCacheManager()

		Expect(wireRepo(&badTagCachedRepo{}, newMgr(dbA), cm)).To(HaveOccurred())

		GetContainer().Reset()
		ExportResetCacheRegionRegistry()
		Expect(wireRepo(&badDeleteReadCacheRepo{}, newMgr(dbA), cm)).To(HaveOccurred())

		GetContainer().Reset()
		ExportResetCacheRegionRegistry()
		Expect(wireRepo(&badStandaloneEvictRepo{}, newMgr(dbA), cm)).To(HaveOccurred())

		GetContainer().Reset()
		ExportResetCacheRegionRegistry()
		Expect(wireRepo(&badStructErrEvictRepo{}, newMgr(dbA), cm)).To(HaveOccurred())

		GetContainer().Reset()
		ExportResetCacheRegionRegistry()
		Expect(wireRepo(&conflictResolverCachedRepo{}, newMgr(dbA), cm)).To(HaveOccurred())

		GetContainer().Reset()
		ExportResetCacheRegionRegistry()
		Expect(wireRepo(&invalidL2CachedRepo{}, newMgr(dbA), cm)).To(HaveOccurred())

		// L1-only conflict on existing L2 region (1-return, 2-return, delete Error, delete int64)
		for _, badRepo := range []any{
			&conflictingL1FieldRepo{},
			&conflictingL1WithErrFieldRepo{},
			&conflictingL1DeleteEvictRepo{},
			&conflictingL1DeleteCountEvictRepo{},
		} {
			GetContainer().Reset()
			ExportResetCacheRegionRegistry()
			l2CM := newTestCacheManager(&fakeL2Engine{store: cachetesting.NewFakeL2Store("fake:primary", nil)})
			Expect(wireRepo(badRepo, newMgr(dbA), l2CM)).To(HaveOccurred())
		}

		// Cross-DB collision on same *mongo.Client with distinct db names
		GetContainer().Reset()
		ExportResetCacheRegionRegistry()
		mustAddBeam(cm)
		mustAddBeam(newMgr(clientA.Database("split_1")))
		mustAddBeam(&collidingSplitDocRepoA{})
		GetContainer().EnableScanning()
		Expect(GetContainer().Initialize()).NotTo(HaveOccurred())
		txMgr := GetBeamScopedInstance[TransactionManager]()
		repoB := &collidingSplitDocRepoB{}
		ExportSetRepoCacheState(&repoB.MongoRepository, txMgr, newMgr(clientA.Database("split_2"), txMgr), GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"), nil, nil)
		Expect(ExportResolveCacheManager(&repoB.MongoRepository, map[string]cachecore.CacheManager{"default": cm})).NotTo(BeNil())
		errB := repoB.PostConstruct(repoB)
		Expect(errB).To(HaveOccurred())

		// Implicit .l1 region collision
		txMgr = initTxMgr()
		impA := &collidingImplicitL1RepoA{}
		ExportSetRepoCacheState(&impA.MongoRepository, txMgr, newMgr(clientA.Database("imp_1"), txMgr), GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"), nil, nil)
		ExportResolveCacheManager(&impA.MongoRepository, map[string]cachecore.CacheManager{"default": cm})
		Expect(impA.PostConstruct(impA)).NotTo(HaveOccurred())
		impB := &collidingImplicitL1RepoB{}
		ExportSetRepoCacheState(&impB.MongoRepository, txMgr, newMgr(clientA.Database("imp_2"), txMgr), GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"), nil, nil)
		ExportResolveCacheManager(&impB.MongoRepository, map[string]cachecore.CacheManager{"default": cm})
		Expect(impB.PostConstruct(impB)).To(HaveOccurred())

		// Uncached query builder / Stream / CacheSkip delete excluded from implicit .l1 reservation
		txMgr = initTxMgr()
		ubA := &uncachedBuilderL1RepoA{}
		ExportSetRepoCacheState(&ubA.MongoRepository, txMgr, newMgr(clientA.Database("ub_1"), txMgr), GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"), nil, nil)
		ExportResolveCacheManager(&ubA.MongoRepository, map[string]cachecore.CacheManager{"default": cm})
		Expect(ubA.PostConstruct(ubA)).NotTo(HaveOccurred())
		ubB := &uncachedBuilderL1RepoB{}
		ExportSetRepoCacheState(&ubB.MongoRepository, txMgr, newMgr(clientA.Database("ub_2"), txMgr), GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"), nil, nil)
		ExportResolveCacheManager(&ubB.MongoRepository, map[string]cachecore.CacheManager{"default": cm})
		Expect(ubB.PostConstruct(ubB)).NotTo(HaveOccurred())

		// Same (client, dbName) allows cross-repo eviction sharing the same region
		txMgr = initTxMgr()
		sameA := &sameDBEvictRepoA{}
		ExportSetRepoCacheState(&sameA.MongoRepository, txMgr, newMgr(clientA.Database("shared_db"), txMgr), GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"), nil, nil)
		ExportResolveCacheManager(&sameA.MongoRepository, map[string]cachecore.CacheManager{"default": cm})
		Expect(sameA.PostConstruct(sameA)).NotTo(HaveOccurred())
		sameB := &sameDBEvictRepoB{}
		ExportSetRepoCacheState(&sameB.MongoRepository, txMgr, newMgr(clientA.Database("shared_db"), txMgr), GetContainer().LoggerForPackage("github.com/BeamFoundry/rays-data-mongo/pkg/core"), nil, nil)
		ExportResolveCacheManager(&sameB.MongoRepository, map[string]cachecore.CacheManager{"default": cm})
		Expect(sameB.PostConstruct(sameB)).NotTo(HaveOccurred())
	})
})

var _ = Describe("Cache error helper type check", func() {
	It("does not confuse non-dbLoadError with dbLoadError", func() {
		Expect(errors.Is(NewError("CacheError", "fail"), errors.New("other"))).To(BeFalse())
	})
})
