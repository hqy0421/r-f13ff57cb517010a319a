package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"servicefederator/internal/app"
	"servicefederator/internal/store"
)

func TestTwoProcessPublishSyncProjectAndWithdraw(t *testing.T) {
	ctx := context.Background()
	producerStore := openStore(t, "producer")
	consumerStore := openStore(t, "consumer")
	producer := app.New(app.Config{Store: producerStore})
	consumer := app.New(app.Config{Store: consumerStore})
	consumerServer := httptest.NewServer(consumer.Handler())
	defer consumerServer.Close()
	putJSON(t, producer.Handler(), "/v1/peers/consumer", map[string]any{"base_url": consumerServer.URL, "priority": 100}, http.StatusOK)
	service := map[string]any{"uid": "catalog-uid", "namespace": "default", "name": "catalog", "generation": 1,
		"ports":     []map[string]any{{"name": "http", "protocol": "http", "port": 80, "target_port": 18081}},
		"endpoints": []map[string]any{{"uid": "catalog-1", "host": "127.0.0.1", "instance_generation": 1}}}
	postJSON(t, producer.Handler(), "/v1/services", service, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exports/catalog-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	response := getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusOK)
	var imported store.Import
	if err := json.Unmarshal(response, &imported); err != nil {
		t.Fatal(err)
	}
	if len(imported.Endpoints) != 1 || imported.Endpoints[0].UID != "catalog-1" {
		t.Fatalf("missing projected endpoint: %+v", imported)
	}
	deleteJSON(t, producer.Handler(), "/v1/exports/catalog-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusNotFound)
	receipts := getJSON(t, consumer.Handler(), "/v1/receipts", http.StatusOK)
	var values []store.Receipt
	if err := json.Unmarshal(receipts, &values); err != nil {
		t.Fatal(err)
	}
	if len(values) < 2 || values[0].Kind != "withdrawn" {
		t.Fatalf("withdrawal receipt missing: %+v", values)
	}
	_, outboundAck, _, err := producerStore.PeerWatermarks(ctx, "consumer")
	if err != nil || outboundAck != 2 {
		t.Fatalf("producer ack=%d err=%v", outboundAck, err)
	}
}

func TestProjectionFailureDoesNotAcknowledgeMessage(t *testing.T) {
	producerStore := openStore(t, "producer")
	consumerStore := openStore(t, "consumer")
	producer := app.New(app.Config{Store: producerStore})
	faults := app.NewFaults()
	faults.Replace(map[string]bool{"projection-failure": true})
	consumer := app.New(app.Config{Store: consumerStore, Faults: faults})
	consumerServer := httptest.NewServer(consumer.Handler())
	defer consumerServer.Close()
	putJSON(t, producer.Handler(), "/v1/peers/consumer", map[string]any{"base_url": consumerServer.URL}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/services", map[string]any{"uid": "api-uid", "namespace": "default", "name": "api", "generation": 1,
		"ports":     []map[string]any{{"name": "http", "protocol": "http", "port": 80, "target_port": 18081}},
		"endpoints": []map[string]any{{"uid": "api-1", "host": "127.0.0.1", "instance_generation": 1}}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exports/api-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	pending, err := producerStore.PendingOutbox(context.Background(), "consumer", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 {
		t.Fatalf("receive-only message was incorrectly acknowledged: %d", len(pending))
	}
	faults.Replace(map[string]bool{})
	postJSON(t, consumer.Handler(), "/v1/reconcile", map[string]any{}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	pending, err = producerStore.PendingOutbox(context.Background(), "consumer", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("reconciled message did not acknowledge: %d", len(pending))
	}
}

// TestReusedNameDoesNotContinueOldService drives the full HTTP path for a
// service that is withdrawn and recreated under the same display name. The two
// consumers must both project the new UID, agree on the contract digest and
// report a healthy audit.
func TestReusedNameDoesNotContinueOldService(t *testing.T) {
	producerStore := openStore(t, "producer")
	producer := app.New(app.Config{Store: producerStore})

	consumers := make(map[string]*app.App)
	urls := make(map[string]string)
	for _, cluster := range []string{"consumer-east", "consumer-west"} {
		consumerStore := openStore(t, cluster)
		consumer := app.New(app.Config{Store: consumerStore})
		server := httptest.NewServer(consumer.Handler())
		t.Cleanup(server.Close)
		consumers[cluster] = consumer
		urls[cluster] = server.URL
		putJSON(t, producer.Handler(), "/v1/peers/"+cluster, map[string]any{"base_url": server.URL}, http.StatusOK)
	}
	peers := []string{"consumer-east", "consumer-west"}

	register := func(uid, endpoint, host string) {
		postJSON(t, producer.Handler(), "/v1/services", map[string]any{"uid": uid, "namespace": "default", "name": "catalog", "generation": 1,
			"ports":     []map[string]any{{"name": "http", "protocol": "http", "port": 80, "target_port": 18081}},
			"endpoints": []map[string]any{{"uid": endpoint, "host": host, "instance_generation": 1}}}, http.StatusCreated)
	}
	syncBoth := func() {
		for _, peer := range peers {
			postJSON(t, producer.Handler(), "/v1/exchange/sync/"+peer, map[string]any{}, http.StatusOK)
		}
	}
	publishBoth := func(uid string, method string) {
		if method == http.MethodDelete {
			deleteJSON(t, producer.Handler(), "/v1/exports/"+uid, map[string]any{"peers": peers}, http.StatusOK)
			return
		}
		postJSON(t, producer.Handler(), "/v1/exports/"+uid, map[string]any{"peers": peers}, http.StatusCreated)
	}

	register("catalog-old", "catalog-1", "fixture-old")
	publishBoth("catalog-old", http.MethodPost)
	syncBoth()
	publishBoth("catalog-old", http.MethodDelete)
	syncBoth()
	for _, cluster := range peers {
		getJSON(t, consumers[cluster].Handler(), "/v1/imports/default/catalog", http.StatusNotFound)
	}

	register("catalog-new", "catalog-2", "fixture-new")
	publishBoth("catalog-new", http.MethodPost)
	syncBoth()

	digests := make(map[string]string)
	for _, cluster := range peers {
		response := getJSON(t, consumers[cluster].Handler(), "/v1/imports/default/catalog", http.StatusOK)
		var imported map[string]any
		if err := json.Unmarshal(response, &imported); err != nil {
			t.Fatal(err)
		}
		refs, _ := imported["source_refs"].([]any)
		if len(refs) != 1 {
			t.Fatalf("%s source_refs = %+v", cluster, imported["source_refs"])
		}
		ref := refs[0].(map[string]any)
		if ref["service_uid"] != "catalog-new" {
			t.Fatalf("%s still projects the old service: %+v", cluster, ref)
		}
		digest, _ := imported["contract_digest"].(string)
		if digest == "" {
			t.Fatalf("%s reported no contract digest", cluster)
		}
		digests[cluster] = digest
		audit := getJSON(t, consumers[cluster].Handler(), "/v1/audit", http.StatusOK)
		var report struct {
			Counts map[string]int `json:"counts"`
		}
		if err := json.Unmarshal(audit, &report); err != nil {
			t.Fatal(err)
		}
		if report.Counts["error"] != 0 {
			t.Fatalf("%s audit not healthy: %s", cluster, audit)
		}
	}
	if digests["consumer-east"] != digests["consumer-west"] {
		t.Fatalf("consumers disagree on contract digest: %v", digests)
	}

	// A delayed export of the old service must not revive it.
	late := []store.Envelope{{PeerID: "consumer-east", Sequence: 3, Record: store.ExportRecord{
		ID: "producer:catalog-old:3", SourceCluster: "producer", ServiceUID: "catalog-old", Namespace: "default", Name: "catalog",
		Epoch: 3, Generation: 2, Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
		Endpoints: []store.Endpoint{{UID: "catalog-1", ServiceUID: "catalog-old", Host: "fixture-old", InstanceGeneration: 2}}}}}
	late[0].Record.Digest, _ = late[0].Record.CalculateDigest()
	lateBatch, _ := json.Marshal(map[string]any{"source_cluster": "producer", "envelopes": late})
	request := httptest.NewRequest(http.MethodPost, "/v1/exchange/receive", bytes.NewReader(lateBatch))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	consumers["consumer-east"].Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("late receive failed: %d %s", recorder.Code, recorder.Body.String())
	}
	response := getJSON(t, consumers["consumer-east"].Handler(), "/v1/imports/default/catalog", http.StatusOK)
	var after map[string]any
	if err := json.Unmarshal(response, &after); err != nil {
		t.Fatal(err)
	}
	refs, _ := after["source_refs"].([]any)
	if len(refs) != 1 || refs[0].(map[string]any)["service_uid"] != "catalog-new" {
		t.Fatalf("late old-service record revived the projection: %+v", after["source_refs"])
	}
	audit := getJSON(t, consumers["consumer-east"].Handler(), "/v1/audit", http.StatusOK)
	var report struct {
		Counts map[string]int `json:"counts"`
	}
	if err := json.Unmarshal(audit, &report); err != nil {
		t.Fatal(err)
	}
	if report.Counts["error"] != 0 {
		t.Fatalf("audit not healthy after late record: %s", audit)
	}
}

func openStore(t *testing.T, cluster string) *store.Store {
	t.Helper()
	value, err := store.Open(context.Background(), filepath.Join(t.TempDir(), cluster+".db"), cluster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { value.Close() })
	return value
}
func putJSON(t *testing.T, handler http.Handler, path string, value any, status int) []byte {
	return requestJSON(t, handler, http.MethodPut, path, value, status)
}
func postJSON(t *testing.T, handler http.Handler, path string, value any, status int) []byte {
	return requestJSON(t, handler, http.MethodPost, path, value, status)
}
func deleteJSON(t *testing.T, handler http.Handler, path string, value any, status int) []byte {
	return requestJSON(t, handler, http.MethodDelete, path, value, status)
}
func getJSON(t *testing.T, handler http.Handler, path string, status int) []byte {
	return requestJSON(t, handler, http.MethodGet, path, nil, status)
}
func requestJSON(t *testing.T, handler http.Handler, method, path string, value any, status int) []byte {
	t.Helper()
	var body bytes.Buffer
	if value != nil {
		if err := json.NewEncoder(&body).Encode(value); err != nil {
			t.Fatal(err)
		}
	}
	request := httptest.NewRequest(method, path, &body)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != status {
		t.Fatalf("%s %s: status=%d want=%d body=%s", method, path, recorder.Code, status, recorder.Body.String())
	}
	return recorder.Body.Bytes()
}
