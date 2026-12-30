//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	contracts "github.com/cratis/chronicle.go/contracts/observation"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/externalservices"
	"github.com/cratis/chronicle.go/metadata"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
	"github.com/google/uuid"
)

type ExternalCustomerRegistered struct {
	Name string `json:"name"`
}
type ExternalCustomerRenamed struct {
	Name string `json:"name"`
}
type ExternalCustomerClosed struct{}

// ExternalCustomer has the shape the external service stores.
type ExternalCustomer struct {
	ID   string `json:"id" chronicle:"key"`
	Name string `json:"name"`
}

type externalCall struct {
	Method, Path, Idempotency, Correlation, Body, APIKey string
}

// externalCustomerService is the external service: it stores customers by key and records every call.
type externalCustomerService struct {
	mu    sync.Mutex
	calls []externalCall
	state map[string]string
	url   string
}

func newExternalCustomerService(t *testing.T) *externalCustomerService {
	t.Helper()
	s := &externalCustomerService{state: map[string]string{}}
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(s.serve))
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)
	host := os.Getenv("CHRONICLE_INTEGRATION_EXTERNAL_HOST")
	if host == "" {
		host = "host.docker.internal"
	}
	_, port, _ := net.SplitHostPort(listener.Addr().String())
	s.url = "http://" + net.JoinHostPort(host, port)
	return s
}

func (s *externalCustomerService) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	key := strings.TrimPrefix(r.URL.Path, "/customers/")
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, externalCall{r.Method, r.URL.Path, r.Header.Get("Idempotency-Key"), r.Header.Get("X-Correlation-Id"), string(body), r.Header.Get("X-Api-Key")})
	switch r.Method {
	case http.MethodPut, http.MethodPost:
		s.state[key] = string(body)
		w.WriteHeader(http.StatusNoContent)
	case http.MethodDelete:
		delete(s.state, key)
		w.WriteHeader(http.StatusNoContent)
	case http.MethodGet:
		state, ok := s.state[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, state)
	default:
		http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
	}
}

func (s *externalCustomerService) snapshot() []externalCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]externalCall(nil), s.calls...)
}

func (s *externalCustomerService) count(method, key string) int {
	n := 0
	for _, c := range s.snapshot() {
		if c.Method == method && c.Path == "/customers/"+key {
			n++
		}
	}
	return n
}

func (s *externalCustomerService) await(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s; calls: %+v", what, s.snapshot())
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (s *externalCustomerService) last(method, key string) (externalCall, bool) {
	calls := s.snapshot()
	for i := len(calls) - 1; i >= 0; i-- {
		if calls[i].Method == method && calls[i].Path == "/customers/"+key {
			return calls[i], true
		}
	}
	return externalCall{}, false
}

// registerExternalCustomerService registers the service before any observer names it, as an application's
// startup does, using a client of its own that has no declarations.
func registerExternalCustomerService(t *testing.T, f *kernelFixture, url string) {
	t.Helper()
	registerExternalCustomerServiceWith(t, f, url, externalservices.HTTPPutUpsert("PutCustomer", "/customers/{key}"))
}

// registerExternalCustomerServiceWith registers the service with the given upsert operation named PutCustomer.
func registerExternalCustomerServiceWith(t *testing.T, f *kernelFixture, url string, upsert externalservices.Option) {
	t.Helper()
	store, err := f.client(chronicle.NewRegistry()).EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.ExternalServices().Register(f.ctx, "CustomersApi",
		externalservices.HTTP(url),
		externalservices.AllowWrites(),
		upsert,
		externalservices.HTTPDeleteRemove("DeleteCustomer", "/customers/{key}", externalservices.WithoutBody()),
		externalservices.HTTPGetRead("GetCustomer", "/customers/{key}")); err != nil {
		t.Fatal(err)
	}
}

func externalSinkRegistry(t *testing.T, reduced bool, sinkOptions ...readmodels.ExternalServiceSinkOption) (*chronicle.Registry, readmodels.Model[ExternalCustomer]) {
	t.Helper()
	r := chronicle.NewRegistry()
	registered, err := chronicle.RegisterEvent[ExternalCustomerRegistered](r)
	if err != nil {
		t.Fatal(err)
	}
	renamed, err := chronicle.RegisterEvent[ExternalCustomerRenamed](r)
	if err != nil {
		t.Fatal(err)
	}
	closed, err := chronicle.RegisterEvent[ExternalCustomerClosed](r)
	if err != nil {
		t.Fatal(err)
	}
	sinkOptions = append([]readmodels.ExternalServiceSinkOption{readmodels.WithRemoveOperation("DeleteCustomer")}, sinkOptions...)
	model, err := chronicle.RegisterReadModel[ExternalCustomer](r, readmodels.WithExternalServiceSink("CustomersApi", "PutCustomer", "GetCustomer", sinkOptions...))
	if err != nil {
		t.Fatal(err)
	}
	if reduced {
		if err = chronicle.RegisterReducer[externalCustomerReducer](r, model, func() externalCustomerReducer { return externalCustomerReducer{} }, reducers.WithID("external-customers-reducer")); err != nil {
			t.Fatal(err)
		}
		return r, model
	}
	if err = r.AddProjection(projections.ModelBound(model, projections.WithIdentifier("external-customers-projection"),
		projections.FromEvent(registered), projections.FromEvent(renamed), projections.RemovedWith(closed))); err != nil {
		t.Fatal(err)
	}
	return r, model
}

type externalCustomerReducer struct{}

func (externalCustomerReducer) Registered(e ExternalCustomerRegistered, _ *ExternalCustomer, ec events.Context) *ExternalCustomer {
	return &ExternalCustomer{ID: string(ec.SourceID), Name: e.Name}
}
func (externalCustomerReducer) Renamed(e ExternalCustomerRenamed, current *ExternalCustomer, ec events.Context) *ExternalCustomer {
	if current == nil {
		current = &ExternalCustomer{ID: string(ec.SourceID)}
	}
	return &ExternalCustomer{ID: current.ID, Name: e.Name}
}
func (externalCustomerReducer) Closed(ExternalCustomerClosed, *ExternalCustomer) *ExternalCustomer {
	return nil
}

func TestKernelExternalServiceSinkWritesRemovesAndReadsBack(t *testing.T) {
	for _, kind := range []string{"projection", "reducer"} {
		t.Run(kind, func(t *testing.T) {
			f := newKernelFixture(t)
			service := newExternalCustomerService(t)
			registerExternalCustomerService(t, f, service.url)
			registry, model := externalSinkRegistry(t, kind == "reducer")
			client := f.client(registry)
			store, err := client.EventStore(f.ctx, f.storeName)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = store.WaitForRegistration(f.ctx); err != nil {
				t.Fatal(err)
			}
			key := uuid.NewString()
			correlation, err := metadata.NewCorrelationID()
			if err != nil {
				t.Fatal(err)
			}
			appendSuccessfully(t, metadata.WithCorrelation(f.ctx, correlation), store, events.SourceID(key), ExternalCustomerRegistered{Name: "Ada"})

			service.await(t, "upsert", func() bool { return service.count(http.MethodPut, key) >= 1 })
			put, _ := service.last(http.MethodPut, key)
			if put.Idempotency == "" {
				t.Fatalf("upsert has no Idempotency-Key: %+v", put)
			}
			if !strings.EqualFold(put.Correlation, correlation.String()) {
				t.Fatalf("X-Correlation-Id = %q, want %q", put.Correlation, correlation)
			}
			var written ExternalCustomer
			if err = json.Unmarshal([]byte(put.Body), &written); err != nil || written.Name != "Ada" {
				t.Fatalf("upsert body %q: %v", put.Body, err)
			}
			// Chronicle holds no instances: listing and watching are refused before the kernel is called.
			reader := readmodels.For(store.ReadModels(), model)
			if _, err = reader.GetAll(f.ctx, nil); !errors.Is(err, chronicle.ErrUnsupported) {
				t.Fatalf("GetAll of an external service model = %v, want ErrUnsupported", err)
			}
			if _, err = reader.Watch(f.ctx); !errors.Is(err, chronicle.ErrUnsupported) {
				t.Fatalf("Watch of an external service model = %v, want ErrUnsupported", err)
			}

			// A second event gives a distinct idempotency key.
			appendSuccessfully(t, f.ctx, store, events.SourceID(key), ExternalCustomerRenamed{Name: "Grace"})
			service.await(t, "second upsert", func() bool { return service.count(http.MethodPut, key) >= 2 })
			second, _ := service.last(http.MethodPut, key)
			if second.Idempotency == "" || second.Idempotency == put.Idempotency || !strings.Contains(second.Body, "Grace") {
				t.Fatalf("second upsert %+v after %+v", second, put)
			}

			// An event that leaves the state unchanged is read back and not written.
			writes := service.count(http.MethodPut, key)
			appendSuccessfully(t, f.ctx, store, events.SourceID(key), ExternalCustomerRenamed{Name: "Grace"})
			service.await(t, "read-back", func() bool { return service.count(http.MethodGet, key) >= 3 })
			time.Sleep(2 * time.Second)
			if got := service.count(http.MethodPut, key); got != writes {
				t.Fatalf("unchanged state was written again: %d writes, want %d; calls %+v", got, writes, service.snapshot())
			}

			appendSuccessfully(t, f.ctx, store, events.SourceID(key), ExternalCustomerClosed{})
			service.await(t, "remove", func() bool { return service.count(http.MethodDelete, key) >= 1 })
			del, _ := service.last(http.MethodDelete, key)
			if del.Idempotency == "" || del.Correlation == "" || del.Body != "" {
				t.Fatalf("remove call %+v", del)
			}
			service.mu.Lock()
			_, stored := service.state[key]
			service.mu.Unlock()
			if stored {
				t.Fatal("service still holds the removed customer")
			}
		})
	}
}

func TestKernelExternalServiceSinkDisallowReplayIsNonReplayable(t *testing.T) {
	for _, tc := range []struct {
		kind     string
		observer string
	}{{"projection", "external-customers-projection"}, {"reducer", "external-customers-reducer"}} {
		for _, disallow := range []bool{false, true} {
			name := tc.kind + "-replayable"
			if disallow {
				name = tc.kind + "-disallowed"
			}
			t.Run(name, func(t *testing.T) {
				f := newKernelFixture(t)
				service := newExternalCustomerService(t)
				registerExternalCustomerService(t, f, service.url)
				var options []readmodels.ExternalServiceSinkOption
				if disallow {
					options = append(options, readmodels.DisallowReplay())
				}
				registry, _ := externalSinkRegistry(t, tc.kind == "reducer", options...)
				store, err := f.client(registry).EventStore(f.ctx, f.storeName)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = store.WaitForRegistration(f.ctx); err != nil {
					t.Fatal(err)
				}
				key := uuid.NewString()
				appendSuccessfully(t, f.ctx, store, events.SourceID(key), ExternalCustomerRegistered{Name: "Ada"})
				service.await(t, "upsert", func() bool { return service.count(http.MethodPut, key) >= 1 })
				observers := contracts.NewObserversClient(f.conn)
				info, err := observers.GetObserverInformation(f.ctx, &contracts.GetObserverInformationRequest{EventStore: string(f.storeName), Namespace: string(store.Namespace()), EventSequenceId: "event-log", ObserverId: tc.observer})
				if err != nil {
					t.Fatal(err)
				}
				if info.IsReplayable == disallow {
					t.Fatalf("observer %s replayable = %v, want %v", tc.observer, info.IsReplayable, !disallow)
				}
				if disallow {
					replay, err := observers.Replay(f.ctx, &contracts.Replay{EventStore: string(f.storeName), Namespace: string(store.Namespace()), ObserverId: tc.observer, EventSequenceId: "event-log"})
					if err != nil {
						t.Fatal(err)
					}
					if job, perr := uuid.Parse(replay.JobId); perr != nil || job != uuid.Nil {
						t.Fatalf("non-replayable observer started replay job %q", replay.JobId)
					}
				}
			})
		}
	}
}

// TestKernelExternalServiceSinkReplayFollowsTheIdempotencyOfTheWriteOperations needs a kernel that knows per-operation
// idempotency. Run it against a kernel built from Chronicle after the idempotency change (see the README of this
// package); an older kernel ignores the field and the default replay stays allowed.
func TestKernelExternalServiceSinkReplayFollowsTheIdempotencyOfTheWriteOperations(t *testing.T) {
	post := externalservices.HTTPPostUpsert("PutCustomer", "/customers/{key}")
	postIdempotent := externalservices.HTTPPostUpsert("PutCustomer", "/customers/{key}", externalservices.Idempotent())
	putNotIdempotent := externalservices.HTTPPutUpsert("PutCustomer", "/customers/{key}", externalservices.NotIdempotent())
	put := externalservices.HTTPPutUpsert("PutCustomer", "/customers/{key}")
	for _, tc := range []struct {
		name       string
		upsert     externalservices.Option
		method     string
		replay     []readmodels.ExternalServiceSinkOption
		replayable bool
		refused    bool
	}{
		{"derived over put is replayable", put, http.MethodPut, nil, true, false},
		{"derived over post is not replayable", post, http.MethodPost, nil, false, false},
		{"derived over put stated not idempotent is not replayable", putNotIdempotent, http.MethodPut, nil, false, false},
		{"derived over post stated idempotent is replayable", postIdempotent, http.MethodPost, nil, true, false},
		{"allowed over put is replayable", put, http.MethodPut, []readmodels.ExternalServiceSinkOption{readmodels.AllowReplay()}, true, false},
		{"allowed over post stated idempotent is replayable", postIdempotent, http.MethodPost, []readmodels.ExternalServiceSinkOption{readmodels.AllowReplay()}, true, false},
		{"none over put is not replayable", put, http.MethodPut, []readmodels.ExternalServiceSinkOption{readmodels.DisallowReplay()}, false, false},
		{"none over post is not replayable", post, http.MethodPost, []readmodels.ExternalServiceSinkOption{readmodels.DisallowReplay()}, false, false},
		{"allowed over post is refused", post, http.MethodPost, []readmodels.ExternalServiceSinkOption{readmodels.AllowReplay()}, false, true},
		{"allowed over put stated not idempotent is refused", putNotIdempotent, http.MethodPut, []readmodels.ExternalServiceSinkOption{readmodels.AllowReplay()}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newKernelFixture(t)
			service := newExternalCustomerService(t)
			registerExternalCustomerServiceWith(t, f, service.url, tc.upsert)
			registry, _ := externalSinkRegistry(t, false, tc.replay...)
			store, err := f.client(registry).EventStore(f.ctx, f.storeName)
			if err != nil {
				if tc.refused {
					requireRefusalNamingTheOperation(t, err)
					return
				}
				t.Fatal(err)
			}
			_, err = store.WaitForRegistration(f.ctx)
			if tc.refused {
				requireRefusalNamingTheOperation(t, err)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			key := uuid.NewString()
			appendSuccessfully(t, f.ctx, store, events.SourceID(key), ExternalCustomerRegistered{Name: "Ada"})
			service.await(t, "upsert", func() bool { return service.count(tc.method, key) >= 1 })
			observers := contracts.NewObserversClient(f.conn)
			info, err := observers.GetObserverInformation(f.ctx, &contracts.GetObserverInformationRequest{EventStore: string(f.storeName), Namespace: string(store.Namespace()), EventSequenceId: "event-log", ObserverId: "external-customers-projection"})
			if err != nil {
				t.Fatal(err)
			}
			if info.IsReplayable != tc.replayable {
				t.Fatalf("replayable = %v, want %v", info.IsReplayable, tc.replayable)
			}
		})
	}
}

func requireRefusalNamingTheOperation(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("replay allowed over a write that is not idempotent was accepted")
	}
	if !strings.Contains(err.Error(), "PutCustomer") {
		t.Fatalf("the refusal does not name the operation: %v", err)
	}
	t.Logf("refusal: %v", err)
}
