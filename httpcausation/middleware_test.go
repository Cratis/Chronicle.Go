// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package httpcausation_test

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/cratis/chronicle.go/httpcausation"
	"github.com/cratis/chronicle.go/metadata"
)

func TestMiddlewareRecordsOnlyMethodAndMatchedTemplate(t *testing.T) {
	var chain []metadata.Causation
	mux := http.NewServeMux()
	mux.Handle("POST example.com/customers/{email}", httpcausation.Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		chain = metadata.CausationChain(r.Context())
	})))

	request := httptest.NewRequest(http.MethodPost, "https://example.com/customers/jane@example.com?token=secret", nil)
	request.Header.Set("Origin", "https://client.example.com")
	request.Header.Set("Referer", "https://client.example.com/customers/jane@example.com")
	request.Header.Set("Authorization", "Bearer example-token")
	request.Header.Set("Cookie", "session=example-session")
	request.Header.Set("X-Forwarded-For", "192.0.2.1")
	mux.ServeHTTP(httptest.NewRecorder(), request)

	if len(chain) != 1 {
		t.Fatalf("causation count = %d, want 1", len(chain))
	}
	cause := chain[0]
	if cause.Type != "ASP.NET Request" {
		t.Errorf("causation type = %q, want ASP.NET Request", cause.Type)
	}
	want := map[string]string{"method": "POST", "routeTemplate": "/customers/{email}"}
	if !maps.Equal(cause.Properties, want) {
		t.Errorf("causation properties = %v, want exactly %v", cause.Properties, want)
	}
	if cause.Occurred.IsZero() || cause.Occurred.Location() != time.UTC {
		t.Errorf("causation time = %v, want a nonzero UTC time", cause.Occurred)
	}
}

func TestMiddlewareOmitsTemplateOutsideMux(t *testing.T) {
	var chain []metadata.Causation
	mux := http.NewServeMux()
	mux.HandleFunc("GET /customers/{id}", func(_ http.ResponseWriter, r *http.Request) {
		chain = metadata.CausationChain(r.Context())
	})

	httpcausation.Middleware(mux).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/customers/42", nil))

	if len(chain) != 1 {
		t.Fatalf("causation count = %d, want 1", len(chain))
	}
	want := map[string]string{"method": "GET"}
	if !maps.Equal(chain[0].Properties, want) {
		t.Errorf("causation properties = %v, want exactly %v", chain[0].Properties, want)
	}
}

func TestMiddlewareExtendsCausationInOrder(t *testing.T) {
	var chain []metadata.Causation
	mux := http.NewServeMux()
	mux.Handle("/customers", httpcausation.Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx := metadata.WithCausation(r.Context(), metadata.Causation{Type: "Command"})
		chain = metadata.CausationChain(ctx)
	})))

	request := httptest.NewRequest(http.MethodPost, "/customers", nil)
	request = request.WithContext(metadata.WithCausation(request.Context(), metadata.Causation{Type: "Upstream"}))
	mux.ServeHTTP(httptest.NewRecorder(), request)

	want := []string{"Upstream", "ASP.NET Request", "Command"}
	if len(chain) != len(want) {
		t.Fatalf("causation count = %d, want %d", len(chain), len(want))
	}
	for i, cause := range chain {
		if cause.Type != want[i] {
			t.Errorf("causation type at %d = %q, want %q", i, cause.Type, want[i])
		}
	}
	original := metadata.CausationChain(request.Context())
	if len(original) != 1 || original[0].Type != "Upstream" {
		t.Errorf("original request causation = %v, want only the upstream cause", original)
	}
}

func TestMiddlewareSkipsCratisPaths(t *testing.T) {
	cases := []struct {
		path      string
		wantCount int
	}{
		{path: "/.cratis", wantCount: 0},
		{path: "/.Cratis/health", wantCount: 0},
		{path: "/.cratisfoo", wantCount: 1},
	}
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			var received *http.Request
			mux := http.NewServeMux()
			mux.Handle("/", httpcausation.Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				received = r
			})))

			request := httptest.NewRequest(http.MethodGet, tc.path, nil)
			mux.ServeHTTP(httptest.NewRecorder(), request)

			if received == nil {
				t.Fatal("the registered handler did not receive the request")
			}
			if got := len(metadata.CausationChain(received.Context())); got != tc.wantCount {
				t.Errorf("causation count = %d, want %d", got, tc.wantCount)
			}
			if tc.wantCount == 0 && received != request {
				t.Error("the registered handler did not receive the original request")
			}
		})
	}
}

func TestMiddlewarePassesThroughResponseWriter(t *testing.T) {
	var received http.ResponseWriter
	mux := http.NewServeMux()
	mux.Handle("/events", httpcausation.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		received = w
	})))

	writer := httptest.NewRecorder()
	mux.ServeHTTP(writer, httptest.NewRequest(http.MethodGet, "/events", nil))

	if received != writer {
		t.Errorf("handler writer = %T, want the original %T", received, writer)
	}
}
