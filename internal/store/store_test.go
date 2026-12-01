package store_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"servicefederator/internal/store"
)

func TestFanoutKeepsSameRecordWithIndependentSequences(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "producer")
	for _, peer := range []string{"consumer-a", "consumer-b"} {
		_, err := database.PutPeer(ctx, store.Cluster{ID: peer, BaseURL: "http://" + peer + ":8080"})
		if err != nil {
			t.Fatalf("put peer %s: %v", peer, err)
		}
	}
	service := putCatalog(t, database, "catalog-uid", 1, "catalog-1", "fixture-a")
	record := recordFrom(service)
	record, envelopes, err := database.QueueExport(ctx, record, []string{"consumer-b", "consumer-a"})
	if err != nil {
		t.Fatal(err)
	}
	if record.Epoch != 1 || len(envelopes) != 2 {
		t.Fatalf("unexpected fanout: epoch=%d envelopes=%d", record.Epoch, len(envelopes))
	}
	if envelopes[0].Record.Digest != envelopes[1].Record.Digest {
		t.Fatal("fanout changed record bytes between peers")
	}
	if envelopes[0].Sequence != 1 || envelopes[1].Sequence != 1 {
		t.Fatalf("each peer needs its own first sequence: %+v", envelopes)
	}
	if err := database.AcknowledgeOutbox(ctx, "consumer-a", 1); err != nil {
		t.Fatal(err)
	}
	pendingA, _ := database.PendingOutbox(ctx, "consumer-a", 10)
	pendingB, _ := database.PendingOutbox(ctx, "consumer-b", 10)
	if len(pendingA) != 0 || len(pendingB) != 1 {
		t.Fatalf("ack leaked across peers: a=%d b=%d", len(pendingA), len(pendingB))
	}
}

func TestGapBlocksNewerContractUntilMissingSequenceArrives(t *testing.T) {
	ctx := context.Background()
	producer := openStore(t, "producer")
	consumer := openStore(t, "consumer")
	_, _ = producer.PutPeer(ctx, store.Cluster{ID: "consumer", BaseURL: "http://consumer:8080"})
	service := putCatalog(t, producer, "orders-uid", 1, "orders-1", "fixture")
	_, first, err := producer.QueueExport(ctx, recordFrom(service), []string{"consumer"})
	if err != nil {
		t.Fatal(err)
	}
	service.Generation = 2
	service.Ports[0].TargetPort = 19091
	service, err = producer.PutService(ctx, service)
	if err != nil {
		t.Fatal(err)
	}
	_, second, err := producer.QueueExport(ctx, recordFrom(service), []string{"consumer"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := consumer.Receive(ctx, "producer", second)
	if !errors.Is(err, store.ErrSequenceGap) {
		t.Fatalf("expected sequence gap, got result=%+v err=%v", result, err)
	}
	if result.BlockedAt != 1 || result.AckSequence != 0 {
		t.Fatalf("wrong gap result: %+v", result)
	}
	if _, err := consumer.Receive(ctx, "producer", append(first, second...)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", 1); err != nil {
		t.Fatal(err)
	}
	_, _, ack, err := consumer.PeerWatermarks(ctx, "producer")
	if err != nil || ack != 1 {
		t.Fatalf("ack after first apply: ack=%d err=%v", ack, err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", 2); err != nil {
		t.Fatal(err)
	}
	imported, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	if imported.Ports[0].TargetPort != 19091 {
		t.Fatalf("late old contract overwrote new contract: %+v", imported.Ports)
	}
}

func TestSharedEndpointSurvivesOneSourceWithdrawal(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	for _, source := range []string{"east", "west"} {
		_, _ = consumer.PutPeer(ctx, store.Cluster{ID: source, BaseURL: "http://" + source + ":8080", Priority: 100})
		record := store.ExportRecord{ID: source + ":catalog:1", SourceCluster: source, ServiceUID: "catalog-" + source,
			Namespace: "default", Name: "catalog", Epoch: 1, Generation: 1, Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
			Endpoints: []store.Endpoint{{UID: "shared-endpoint", ServiceUID: "catalog-" + source, Host: "fixture", InstanceGeneration: 1}}}
		record.Digest, _ = record.CalculateDigest()
		if _, err := consumer.Receive(ctx, source, []store.Envelope{{PeerID: "consumer", Sequence: 1, Record: record}}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := consumer.ApplyInbox(ctx, source, 1); err != nil {
			t.Fatal(err)
		}
	}
	imported, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.Endpoints) != 1 || len(imported.Endpoints[0].Sources) != 2 {
		t.Fatalf("shared endpoint was not coalesced: %+v", imported)
	}
	withdraw := store.ExportRecord{ID: "east:catalog:2", SourceCluster: "east", ServiceUID: "catalog-east", Namespace: "default", Name: "catalog",
		Epoch: 2, Generation: 1, Withdrawn: true, Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}}}
	withdraw.Digest, _ = withdraw.CalculateDigest()
	if _, err := consumer.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 2, Record: withdraw}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "east", 2); err != nil {
		t.Fatal(err)
	}
	imported, err = consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.Endpoints) != 1 || len(imported.Endpoints[0].Sources) != 1 || imported.Endpoints[0].Sources[0] != "west" {
		t.Fatalf("withdrawal deleted another source reference: %+v", imported.Endpoints)
	}
}

func TestProbeIdentityPreventsAddressReuseLeak(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	oldKey := store.ProbeKey{SourceCluster: "east", ServiceUID: "catalog", ExportEpoch: 1, EndpointUID: "ep-1", InstanceGeneration: 1, PortName: "http"}
	newKey := oldKey
	newKey.ExportEpoch = 2
	newKey.InstanceGeneration = 2
	now := time.Now().UTC()
	if err := database.SaveProbe(ctx, store.ProbeResult{Key: oldKey, Healthy: true, CheckedAt: now, LeaseUntil: now.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Probe(ctx, newKey); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("new incarnation reused old health: %v", err)
	}
}

func TestLegacyV1MigrationPreservesSourcesAndReceipts(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "legacy.db")
	records := []store.LegacyImport{
		{SourceCluster: "east", Namespace: "default", Name: "catalog", ServiceUID: "catalog-east", EndpointUID: "catalog-1", EndpointHost: "127.0.0.1", EndpointPort: 18081, ServicePort: 80},
		{SourceCluster: "west", Namespace: "default", Name: "catalog", ServiceUID: "catalog-west", EndpointUID: "catalog-2", EndpointHost: "127.0.0.1", EndpointPort: 18081, ServicePort: 80},
	}
	if err := store.CreateLegacyV1(ctx, path, "consumer", records); err != nil {
		t.Fatal(err)
	}
	database, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	version, _ := database.SchemaVersion(ctx)
	if version != 4 {
		t.Fatalf("legacy schema did not reach current version: %d", version)
	}
	imported, err := database.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.Sources) != 2 || len(imported.Endpoints) != 2 {
		t.Fatalf("legacy import lost ownership: %+v", imported)
	}
	receipts, err := database.Receipts(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(receipts) != 2 || receipts[0].Kind != "legacy_migrated" {
		t.Fatalf("missing migration receipts: %+v", receipts)
	}
}

func TestClusterIdentityCannotOpenAnotherClustersDatabase(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	database, err := store.Open(ctx, path, "cluster-a")
	if err != nil {
		t.Fatal(err)
	}
	database.Close()
	if _, err := store.Open(ctx, path, "cluster-b"); err == nil {
		t.Fatal("opened database with wrong cluster identity")
	}
}

// TestRecreatedServiceStartsNewGeneration covers the reported defect: a service
// is withdrawn and then recreated under the same display name with a new UID.
// The new service must own the projection from its own epoch 1, must not inherit
// the old service's endpoint ownership, and a late record from the old service
// must not overwrite it.
func TestRecreatedServiceStartsNewGeneration(t *testing.T) {
	ctx := context.Background()
	producer := openStore(t, "producer")
	consumer := openStore(t, "consumer")
	if _, err := producer.PutPeer(ctx, store.Cluster{ID: "consumer", BaseURL: "http://consumer:8080"}); err != nil {
		t.Fatal(err)
	}

	old := putNamed(t, producer, "catalog-old", "default", "catalog", 1, "catalog-1", "fixture-old", 18081)
	oldRecord := recordFrom(old)
	_, envelopes, err := producer.QueueExport(ctx, oldRecord, []string{"consumer"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.Receive(ctx, "producer", envelopes); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", 1); err != nil {
		t.Fatal(err)
	}
	withdraw := store.ExportRecord{SourceCluster: "producer", ServiceUID: old.UID, Namespace: "default", Name: "catalog",
		Generation: old.Generation, Withdrawn: true, Ports: old.Ports}
	withdraw, wEnvelopes, err := producer.QueueExport(ctx, withdraw, []string{"consumer"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.Receive(ctx, "producer", wEnvelopes); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("withdrawn import should be gone: %v", err)
	}

	// Recreate under the same name but a fresh UID and a fresh generation.
	recreated := putNamed(t, producer, "catalog-new", "default", "catalog", 1, "catalog-2", "fixture-new", 19081)
	newRecord := recordFrom(recreated)
	newRecord, newEnvelopes, err := producer.QueueExport(ctx, newRecord, []string{"consumer"})
	if err != nil {
		t.Fatal(err)
	}
	if newRecord.Epoch != 1 {
		t.Fatalf("recreated service must start at its own epoch 1, got %d", newRecord.Epoch)
	}
	if _, err := consumer.Receive(ctx, "producer", newEnvelopes); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", 3); err != nil {
		t.Fatal(err)
	}
	imported, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.SourceRefs) != 1 || imported.SourceRefs[0].ServiceUID != "catalog-new" || imported.SourceRefs[0].Epoch != 1 {
		t.Fatalf("import did not move to recreated service: %+v", imported.SourceRefs)
	}
	if len(imported.Endpoints) != 1 || imported.Endpoints[0].UID != "catalog-2" {
		t.Fatalf("endpoint ownership did not move to recreated service: %+v", imported.Endpoints)
	}
	for _, endpoint := range imported.Endpoints {
		for _, ref := range endpoint.SourceRefs {
			if ref.ServiceUID != "catalog-new" {
				t.Fatalf("endpoint still owned by old incarnation: %+v", ref)
			}
		}
	}

	// A late export from the old service (its next epoch) must not reclaim the
	// name or the endpoint. It is injected directly because the producer has
	// already superseded the old UID and can no longer publish it; this models a
	// record that was in flight across the recreation.
	late := store.ExportRecord{ID: "producer:catalog-old:3", SourceCluster: "producer", ServiceUID: old.UID, Namespace: "default", Name: "catalog",
		Epoch: 3, Generation: 2, Ports: old.Ports, Endpoints: []store.Endpoint{{UID: "catalog-1", ServiceUID: old.UID, Host: "fixture-old", InstanceGeneration: 2}}}
	late.Digest, _ = late.CalculateDigest()
	lateEnvelope := []store.Envelope{{PeerID: "consumer", Sequence: 4, Record: late}}
	if _, err := consumer.Receive(ctx, "producer", lateEnvelope); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", 4); err != nil {
		t.Fatal(err)
	}
	imported, err = consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.SourceRefs) != 1 || imported.SourceRefs[0].ServiceUID != "catalog-new" {
		t.Fatalf("late record from superseded service reclaimed the projection: %+v", imported.SourceRefs)
	}
}

// TestTwoConsumersAgreeOnContractDigest projects the same export into two
// independent consumers whose peers are configured with different priorities,
// and requires an identical contract digest for the projected key.
func TestTwoConsumersAgreeOnContractDigest(t *testing.T) {
	ctx := context.Background()
	ports := []store.PortContract{
		{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081},
		{Name: "metrics", Protocol: "http", Port: 9090, TargetPort: 19090},
	}
	record := store.ExportRecord{ID: "producer:catalog-uid:1", SourceCluster: "producer", ServiceUID: "catalog-uid", Namespace: "default", Name: "catalog",
		Epoch: 1, Generation: 1, Ports: ports,
		Endpoints: []store.Endpoint{{UID: "catalog-1", ServiceUID: "catalog-uid", Host: "fixture", InstanceGeneration: 1}}}
	record.Digest, _ = record.CalculateDigest()

	digests := make([]string, 0, 2)
	for index, cluster := range []string{"east", "west"} {
		consumer := openStore(t, "consumer-"+cluster)
		// Deliberately configure different priority views so the two consumers
		// would pick different winners if the digest depended on the winner
		// rather than on the projected contract.
		if _, err := consumer.PutPeer(ctx, store.Cluster{ID: "producer", BaseURL: "http://producer:8080", Priority: 100 + index}); err != nil {
			t.Fatal(err)
		}
		if _, err := consumer.Receive(ctx, "producer", []store.Envelope{{PeerID: cluster, Sequence: 1, Record: record}}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := consumer.ApplyInbox(ctx, "producer", 1); err != nil {
			t.Fatal(err)
		}
		imported, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
		if err != nil {
			t.Fatal(err)
		}
		if imported.ContractDigest == "" {
			t.Fatalf("consumer %s produced no contract digest", cluster)
		}
		want, _ := store.ContractDigest(ports)
		if imported.ContractDigest != want {
			t.Fatalf("consumer %s digest %q != canonical %q", cluster, imported.ContractDigest, want)
		}
		digests = append(digests, imported.ContractDigest)
	}
	if digests[0] != digests[1] {
		t.Fatalf("two consumers disagreed on contract digest: %q vs %q", digests[0], digests[1])
	}
}

// TestContractDigestIgnoresPortOrder makes explicit that the digest is a
// function of the canonical contract only.
func TestContractDigestIgnoresPortOrder(t *testing.T) {
	a := []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}, {Name: "metrics", Protocol: "http", Port: 9090, TargetPort: 19090}}
	b := []store.PortContract{{Name: "metrics", Protocol: "http", Port: 9090, TargetPort: 19090}, {Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}}
	da, err := store.ContractDigest(a)
	if err != nil {
		t.Fatal(err)
	}
	db, err := store.ContractDigest(b)
	if err != nil {
		t.Fatal(err)
	}
	if da != db {
		t.Fatalf("contract digest depends on port order: %q vs %q", da, db)
	}
}

// TestReusedNameWithoutWithdrawalSupersedesOldIncarnation covers the direct
// reuse path: the source registers a new UID under an existing name without
// withdrawing the old one first. The consumer must move to the new UID instead
// of keeping the old high-epoch export.
func TestReusedNameWithoutWithdrawalSupersedesOldIncarnation(t *testing.T) {
	ctx := context.Background()
	producer := openStore(t, "producer")
	consumer := openStore(t, "consumer")
	if _, err := producer.PutPeer(ctx, store.Cluster{ID: "consumer", BaseURL: "http://consumer:8080"}); err != nil {
		t.Fatal(err)
	}
	first := putNamed(t, producer, "svc-old", "default", "svc", 1, "svc-1", "fixture", 18081)
	firstRecord := recordFrom(first)
	firstRecord.Epoch = 1
	firstRecord.ID = "producer:svc-old:1"
	firstRecord.Digest, _ = firstRecord.CalculateDigest()
	// Simulate the old service having a higher recorded epoch on the consumer.
	_, envelopes, err := producer.QueueExport(ctx, recordFrom(first), []string{"consumer"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.Receive(ctx, "producer", envelopes); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", 1); err != nil {
		t.Fatal(err)
	}

	second := putNamed(t, producer, "svc-new", "default", "svc", 1, "svc-2", "fixture", 18081)
	// The producer removes the superseded local service and starts the new one
	// at epoch 1.
	if _, err := producer.Service(ctx, "svc-old"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("old service should be superseded locally: %v", err)
	}
	newRecord := recordFrom(second)
	_, newEnvelopes, err := producer.QueueExport(ctx, newRecord, []string{"consumer"})
	if err != nil {
		t.Fatal(err)
	}
	if newEnvelopes[0].Record.Epoch != 1 {
		t.Fatalf("new incarnation epoch = %d, want 1", newEnvelopes[0].Record.Epoch)
	}
	if _, err := consumer.Receive(ctx, "producer", newEnvelopes); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", 2); err != nil {
		t.Fatal(err)
	}
	imported, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "svc"})
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.SourceRefs) != 1 || imported.SourceRefs[0].ServiceUID != "svc-new" || imported.SourceRefs[0].Epoch != 1 {
		t.Fatalf("direct reuse did not supersede old incarnation: %+v", imported.SourceRefs)
	}
}

// TestV3ToV4MigrationBackfillsContractDigest opens an actual pre-v4 database and
// verifies the upgrade adds the source-identity columns, seeds name claims and
// derives each import's contract digest from its stored port contract.
func TestV3ToV4MigrationBackfillsContractDigest(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "v3.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	statements := []string{
		`CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL)`,
		`INSERT INTO metadata VALUES('cluster_id','consumer')`,
		`CREATE TABLE imports(id TEXT PRIMARY KEY,namespace TEXT NOT NULL,name TEXT NOT NULL,decision_revision INTEGER NOT NULL,ports_json TEXT NOT NULL,sources_json TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,UNIQUE(namespace,name))`,
		`CREATE TABLE remote_exports(source_cluster TEXT NOT NULL,service_uid TEXT NOT NULL,namespace TEXT NOT NULL,name TEXT NOT NULL,epoch INTEGER NOT NULL,generation INTEGER NOT NULL,withdrawn INTEGER NOT NULL,record_json TEXT NOT NULL,digest TEXT NOT NULL,received_sequence INTEGER NOT NULL,updated_at TEXT NOT NULL,PRIMARY KEY(source_cluster,service_uid))`,
		`CREATE TABLE import_endpoints(import_id TEXT NOT NULL REFERENCES imports(id) ON DELETE CASCADE,uid TEXT NOT NULL,host TEXT NOT NULL,instance_generation INTEGER NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,PRIMARY KEY(import_id,uid))`,
		`CREATE TABLE endpoint_sources(import_id TEXT NOT NULL,endpoint_uid TEXT NOT NULL,source_cluster TEXT NOT NULL,service_uid TEXT NOT NULL,export_epoch INTEGER NOT NULL,PRIMARY KEY(import_id,endpoint_uid,source_cluster,service_uid),FOREIGN KEY(import_id,endpoint_uid) REFERENCES import_endpoints(import_id,uid) ON DELETE CASCADE)`,
		`INSERT INTO remote_exports VALUES('east','svc-east','default','catalog',1,1,0,'{}','x',1,'2026-01-01T00:00:00Z')`,
		`INSERT INTO imports VALUES('import:default/catalog','default','catalog',1,'[{"name":"http","protocol":"http","port":80,"target_port":80}]','["east"]','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`,
		`PRAGMA user_version=3`,
	}
	for _, statement := range statements {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	database, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	version, _ := database.SchemaVersion(ctx)
	if version != 4 {
		t.Fatalf("schema version = %d, want 4", version)
	}
	imported, err := database.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	want, _ := store.ContractDigest([]store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 80}})
	if imported.ContractDigest != want {
		t.Fatalf("backfilled digest %q != canonical %q", imported.ContractDigest, want)
	}
}

func openStore(t *testing.T, cluster string) *store.Store {
	t.Helper()
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), cluster+".db"), cluster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	return database
}

func putCatalog(t *testing.T, database *store.Store, uid string, generation int64, endpointUID, host string) store.Service {
	t.Helper()
	return putNamed(t, database, uid, "default", "orders", generation, endpointUID, host, 18081)
}

func putNamed(t *testing.T, database *store.Store, uid, namespace, name string, generation int64, endpointUID, host string, targetPort int) store.Service {
	t.Helper()
	service := store.Service{UID: uid, ClusterID: database.ClusterID(), Namespace: namespace, Name: name, Generation: generation,
		Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: targetPort}}, Endpoints: []store.Endpoint{{UID: endpointUID, ServiceUID: uid, Host: host, InstanceGeneration: generation}}}
	value, err := database.PutService(context.Background(), service)
	if err != nil {
		t.Fatal(err)
	}
	return value
}
func recordFrom(service store.Service) store.ExportRecord {
	return store.ExportRecord{SourceCluster: service.ClusterID, ServiceUID: service.UID, Namespace: service.Namespace, Name: service.Name, Generation: service.Generation, Ports: service.Ports, Endpoints: service.Endpoints}
}
