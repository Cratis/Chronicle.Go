//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/captures"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/externalservices"
	"github.com/cratis/chronicle.go/secrets"
	"github.com/google/uuid"
)

// serveOnHost starts handler on a port the kernel can reach and returns its base URL.
func serveOnHost(t *testing.T, handler http.Handler) string {
	t.Helper()
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)
	host := os.Getenv("CHRONICLE_INTEGRATION_EXTERNAL_HOST")
	if host == "" {
		host = "host.docker.internal"
	}
	_, port, _ := net.SplitHostPort(listener.Addr().String())
	return "http://" + net.JoinHostPort(host, port)
}

func TestKernelOperationHeaderComesFromAStoredSecret(t *testing.T) {
	f := newKernelFixture(t)
	service := newExternalCustomerService(t)
	admin, err := f.client(chronicle.NewRegistry()).EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	withSecret := externalservices.HTTPPutUpsert("PutCustomer", "/customers/{key}", externalservices.WithSecretHeader("X-Api-Key", "customers-api-key"))

	// A secret that is not stored is refused when the service is registered, naming it.
	err = admin.ExternalServices().Register(f.ctx, "CustomersApi", externalservices.HTTP(service.url), externalservices.AllowWrites(), withSecret)
	var envelope *chronicle.EnvelopeError
	if !errors.As(err, &envelope) || !strings.Contains(fmt.Sprint(envelope.ValidationResults, envelope.ExceptionMessages), "customers-api-key") {
		t.Fatalf("registering with a missing secret = %v %+v, want a refusal naming it", err, envelope)
	}

	const eventStoreValue, namespaceValue = "event-store-secret-value", "namespace-secret-value"
	if err = admin.Secrets().Set(f.ctx, "customers-api-key", eventStoreValue, secrets.ScopeEventStore); err != nil {
		t.Fatal(err)
	}
	registerExternalCustomerServiceWith(t, f, service.url, withSecret)

	listed, err := admin.Secrets().List(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, secret := range listed {
		if secret.Name == "customers-api-key" && secret.Scope == secrets.ScopeEventStore {
			found = true
		}
	}
	if !found {
		t.Fatalf("the secret is not listed by name and scope: %+v", listed)
	}

	registry, _ := externalSinkRegistry(t, false)
	store, err := f.client(registry).EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.WaitForRegistration(f.ctx); err != nil {
		t.Fatal(err)
	}
	first := uuid.NewString()
	appendSuccessfully(t, f.ctx, store, events.SourceID(first), ExternalCustomerRegistered{Name: "Ada"})
	service.await(t, "upsert with the event store secret", func() bool { return service.count(http.MethodPut, first) >= 1 })
	if put, _ := service.last(http.MethodPut, first); put.APIKey != eventStoreValue {
		t.Fatalf("X-Api-Key = %q, want the stored event store secret", put.APIKey)
	}

	// The namespace secret of the same name wins, and the next write uses it.
	if err = admin.Secrets().Set(f.ctx, "customers-api-key", namespaceValue, secrets.ScopeNamespace); err != nil {
		t.Fatal(err)
	}
	second := uuid.NewString()
	appendSuccessfully(t, f.ctx, store, events.SourceID(second), ExternalCustomerRegistered{Name: "Grace"})
	service.await(t, "upsert with the namespace secret", func() bool { return service.count(http.MethodPut, second) >= 1 })
	if put, _ := service.last(http.MethodPut, second); put.APIKey != namespaceValue {
		t.Fatalf("X-Api-Key = %q, want the namespace secret", put.APIKey)
	}

	// Nothing the kernel answers about the secrets carries a value.
	listed, err = admin.Secrets().List(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range listed {
		if strings.Contains(secret.Name+secret.Namespace, eventStoreValue) || strings.Contains(secret.Name+secret.Namespace, namespaceValue) {
			t.Fatalf("a listed secret carries a value: %+v", secret)
		}
	}
	for _, scope := range []secrets.Scope{secrets.ScopeNamespace, secrets.ScopeEventStore} {
		if removed, removeErr := admin.Secrets().Remove(f.ctx, "customers-api-key", scope); removeErr != nil || !removed {
			t.Fatalf("remove %v = %v, %v", scope, removed, removeErr)
		}
	}
	if removed, err := admin.Secrets().Remove(f.ctx, "customers-api-key", secrets.ScopeEventStore); err != nil || removed {
		t.Fatalf("removing twice = %v, %v; want false and no error", removed, err)
	}
}

type pagedInventory struct {
	mu       sync.Mutex
	requests []string
}

func (p *pagedInventory) serve(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	p.requests = append(p.requests, r.URL.RequestURI())
	p.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Query().Get("after") {
	case "":
		_, _ = w.Write([]byte(`{"data":{"items":[{"id":"a","value":"one"},{"id":"b","value":"two"}]},"meta":{"cursor":"page2"}}`))
	case "page2":
		_, _ = w.Write([]byte(`{"data":{"items":[{"id":"c","value":"three"}]},"meta":{"cursor":"page3"}}`))
	default:
		_, _ = w.Write([]byte(`{"data":{"items":[{"id":"d","value":"four"}]},"meta":{"cursor":null}}`))
	}
}

func (p *pagedInventory) seen() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.requests...)
}

func TestKernelCaptureReadsAWrappedPagedResponse(t *testing.T) {
	f := newKernelFixture(t)
	inventory := &pagedInventory{}
	url := serveOnHost(t, http.HandlerFunc(inventory.serve))
	registry := chronicle.NewRegistry()
	event, err := chronicle.RegisterEvent[IntegrationPublished](registry, events.WithID("IntegrationPublished"))
	if err != nil {
		t.Fatal(err)
	}
	store, err := f.client(registry).EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.ExternalServices().Register(f.ctx, "Inventory", externalservices.HTTP(url)); err != nil {
		t.Fatal(err)
	}
	source := captures.API("Inventory", "/items", "1s").SelectFromResponse("data.items").PagedByNextToken("meta.cursor", "after").MaxPages(5)
	definition, err := new(captures.Builder).From(source).Key("id").Append(captures.Append(event, captures.Added(), map[string]string{"Value": "$.value"})).Build("PagedInventoryCapture")
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Captures().Validate(f.ctx, definition); err != nil {
		t.Fatalf("the kernel refused the declaration %q: %v", definition.Declaration(), err)
	}
	if err = store.Captures().Save(f.ctx, definition); err != nil {
		t.Fatal(err)
	}
	if err = store.Captures().Start(f.ctx, definition.ID()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Captures().Stop(f.ctx, definition.ID()) })

	deadline := time.Now().Add(45 * time.Second)
	for {
		captured, captureErr := store.Captures().CapturedEvents(f.ctx, "PagedInventoryCapture", "", 0)
		if captureErr != nil {
			t.Fatal(captureErr)
		}
		if len(captured) >= 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("captured %d events, want one per item of all three pages; requests: %v", len(captured), inventory.seen())
		}
		time.Sleep(500 * time.Millisecond)
	}
	seen := strings.Join(inventory.seen(), " ")
	if !strings.Contains(seen, "after=page2") || !strings.Contains(seen, "after=page3") {
		t.Fatalf("the next-page token was not followed: %v", inventory.seen())
	}
}

// The kernel acquires the token only for an identity, scope and host the operator approved, so a development kernel
// that approved nothing refuses the registration with a message that says so; the definition itself reached it.
func TestKernelRefusesAManagedIdentityTheOperatorDidNotApprove(t *testing.T) {
	f := newKernelFixture(t)
	store, err := f.client(chronicle.NewRegistry()).EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	err = store.ExternalServices().Register(f.ctx, "OrdersApi",
		externalservices.HTTP("https://orders.example.com"),
		externalservices.WithManagedIdentity("api://orders/.default"))
	var envelope *chronicle.EnvelopeError
	if !errors.As(err, &envelope) {
		t.Fatalf("registration = %v, want a refusal", err)
	}
	t.Logf("kernel said: %v %v", envelope.ValidationResults, envelope.ExceptionMessages)
	if !strings.Contains(strings.ToLower(fmt.Sprint(envelope.ValidationResults, envelope.ExceptionMessages)), "managed identity") {
		t.Fatalf("the refusal does not name managed identity: %+v", envelope)
	}
}
