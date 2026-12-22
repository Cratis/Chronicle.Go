// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cratis/chronicle.go/contracts/clients"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	authorityTestPrincipal = "authority-fixture-id"
	authorityTestSecret    = "fixture-secret-marker"
	authorityTestBearer    = "fixture-bearer-marker"
)

func authorityKernelFixture(t *testing.T) (*httptest.Server, *lifecycleKernel, *atomic.Int32) {
	t.Helper()
	var kernelExchanges atomic.Int32
	kernel := &lifecycleKernel{endStream: make(chan error, 1)}
	rpc := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		if auth := md.Get("authorization"); len(auth) != 1 || auth[0] != "Bearer "+authorityTestBearer {
			t.Error("kernel RPC did not carry the authority's bearer token")
			return nil, status.Error(codes.Unauthenticated, "test bearer required")
		}
		return handler(ctx, request)
	}))
	clients.RegisterConnectionServiceServer(rpc, kernel)
	t.Cleanup(rpc.Stop)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/connect/token" {
			kernelExchanges.Add(1)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		rpc.ServeHTTP(w, r)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	return server, kernel, &kernelExchanges
}

func authorityKernelURI(server *httptest.Server) string {
	return "chronicle://" + authorityTestPrincipal + ":" + authorityTestSecret + "@" + strings.TrimPrefix(server.URL, "https://")
}

func authorityFixtureRoots(server *httptest.Server) *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())
	return pool
}

func trustTestAuthority(server *httptest.Server) ClientOption {
	return func(c *clientConfig) { c.authorityTLS = &tls.Config{RootCAs: authorityFixtureRoots(server)} }
}

func checkAuthorityExchange(t *testing.T, r *http.Request) {
	t.Helper()
	if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/x-www-form-urlencoded" ||
		r.Header.Get("Authorization") != "" || r.ParseForm() != nil ||
		r.PostForm.Get("grant_type") != "client_credentials" || r.PostForm.Get("client_id") != authorityTestPrincipal ||
		r.PostForm.Get("client_secret") != authorityTestSecret {
		t.Error("incorrect authority client-credentials exchange")
	}
}

func TestExternalAuthorityDiscoversAndReusesTokenOnReconnect(t *testing.T) {
	kernel, session, kernelExchanges := authorityKernelFixture(t)
	var discoveries, exchanges atomic.Int32
	authority := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.TLS.PeerCertificates) != 0 {
			t.Error("authority received a kernel client certificate")
		}
		switch r.URL.Path {
		case "/tenant/.well-known/openid-configuration":
			discoveries.Add(1)
			if r.Method != http.MethodGet || r.Header.Get("Authorization") != "" || r.ContentLength != 0 || r.URL.RawQuery != "" {
				t.Error("discovery must be an unauthenticated GET")
			}
			_, _ = fmt.Fprintf(w, `{"token_endpoint":%q}`, "https://"+r.Host+"/token")
		case "/token":
			exchanges.Add(1)
			checkAuthorityExchange(t, r)
			if r.PostForm.Get("scope") != "read write" {
				t.Error("exchange did not use the captured scopes")
			}
			_, _ = fmt.Fprintf(w, `{"access_token":%q}`, authorityTestBearer)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	authority.TLS = &tls.Config{ClientAuth: tls.RequestClientCert}
	authority.StartTLS()
	t.Cleanup(authority.Close)

	connected := make(chan uint64, 2)
	scopes := []string{"read", "write"}
	option := WithAuthority(authority.URL+"/tenant/", scopes...)
	scopes[0] = "changed"
	client, err := NewClient(WithConnectionString(authorityKernelURI(kernel)), option,
		WithTLS(&tls.Config{RootCAs: authorityFixtureRoots(kernel), Certificates: kernel.TLS.Certificates}),
		trustTestAuthority(authority), WithOnConnected(func(_ context.Context, e ConnectionEvent) { connected <- e.Generation }))
	if err != nil {
		t.Fatal("constructing the client failed")
	}
	t.Cleanup(func() { _ = client.Close() })
	if discoveries.Load() != 0 || exchanges.Load() != 0 || kernelExchanges.Load() != 0 {
		t.Fatal("construction performed I/O")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err = client.Connect(ctx); err != nil {
		t.Fatal("connecting with a discovered token failed")
	}
	for want := uint64(1); want <= 2; want++ {
		select {
		case generation := <-connected:
			if generation != want {
				t.Fatalf("got generation %d, want %d", generation, want)
			}
		case <-ctx.Done():
			t.Fatal("kernel session did not connect")
		}
		if want == 1 {
			session.endStream <- status.Error(codes.Unavailable, "test disconnect")
		}
	}
	if discoveries.Load() != 1 || exchanges.Load() != 1 || kernelExchanges.Load() != 0 {
		t.Fatalf("discoveries=%d exchanges=%d kernel exchanges=%d", discoveries.Load(), exchanges.Load(), kernelExchanges.Load())
	}
}

func TestExternalTokenEndpointSkipsDiscoveryAndOmitsUnspecifiedScope(t *testing.T) {
	kernel, _, kernelExchanges := authorityKernelFixture(t)
	var exchanges atomic.Int32
	authority := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/token" || r.URL.Query().Get("tenant") != "fixture" {
			t.Error("request did not go directly to the configured endpoint")
			w.WriteHeader(http.StatusNotFound)
			return
		}
		exchanges.Add(1)
		checkAuthorityExchange(t, r)
		if r.PostForm.Has("scope") {
			t.Error("exchange sent an unspecified scope")
		}
		_, _ = fmt.Fprintf(w, `{"access_token":%q}`, authorityTestBearer)
	}))
	t.Cleanup(authority.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, err := Dial(ctx, WithConnectionString(authorityKernelURI(kernel)), WithDevelopmentDefaults(),
		WithTokenEndpoint("", "overridden"), WithTokenEndpoint(authority.URL+"/token?tenant=fixture"), trustTestAuthority(authority))
	if err != nil {
		t.Fatal("connecting with a configured token endpoint failed")
	}
	t.Cleanup(func() { _ = client.Close() })
	if exchanges.Load() != 1 || kernelExchanges.Load() != 0 {
		t.Fatal("the configured endpoint must be the only token source")
	}
}

func TestExternalAuthorityRejectsInvalidConfiguration(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)
	uri := authorityKernelURI(server)
	authority := WithAuthority(server.URL)
	const marker = "private-input-marker"
	for _, tc := range []struct {
		name, uri string
		options   []ClientOption
	}{
		{"empty", uri, []ClientOption{WithAuthority("")}},
		{"relative", uri, []ClientOption{WithTokenEndpoint("/" + marker)}},
		{"plaintext", uri, []ClientOption{WithAuthority("http://" + strings.TrimPrefix(server.URL, "https://"))}},
		{"hostless", uri, []ClientOption{WithAuthority("https:///" + marker)}},
		{"userinfo", uri, []ClientOption{WithTokenEndpoint("https://" + marker + "@" + strings.TrimPrefix(server.URL, "https://"))}},
		{"fragment", uri, []ClientOption{WithTokenEndpoint(server.URL + "#" + marker)}},
		{"empty fragment", uri, []ClientOption{WithTokenEndpoint(server.URL + "#")}},
		{"query", uri, []ClientOption{WithAuthority(server.URL + "?" + marker)}},
		{"empty query", uri, []ClientOption{WithAuthority(server.URL + "?")}},
		{"blank scope", uri, []ClientOption{WithTokenEndpoint(server.URL, marker, " \t")}},
		{"both endpoints", uri, []ClientOption{authority, WithTokenEndpoint(server.URL)}},
		{"token source", DefaultConnectionString, []ClientOption{authority, WithTokenSource(&invalidatingSource{})}},
		{"no authentication option", DefaultConnectionString, []ClientOption{authority, WithNoAuthentication()}},
		{"no authentication URI", "chronicle://localhost?auth=none", []ClientOption{authority}},
		{"api key URI", "chronicle://localhost?apiKey=" + marker, []ClientOption{authority}},
		{"implicit credentials", DefaultConnectionString, []ClientOption{authority}},
		{"development credentials", DevelopmentConnectionString, []ClientOption{authority}},
		{"plaintext kernel", uri + "?disableTls=true", []ClientOption{authority}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, err := NewClient(append([]ClientOption{WithConnectionString(tc.uri), trustTestAuthority(server)}, tc.options...)...)
			if client != nil {
				_ = client.Close()
			}
			if !errors.Is(err, ErrInvalidConfiguration) {
				t.Fatal("expected invalid configuration")
			}
			for _, format := range []string{"%v", "%+v", "%#v"} {
				for _, value := range []string{server.URL, authorityTestSecret, marker} {
					if strings.Contains(fmt.Sprintf(format, err), value) {
						t.Fatalf("configuration error exposed input under %s", format)
					}
				}
			}
		})
	}
	if requests.Load() != 0 {
		t.Fatal("invalid configuration contacted the authority")
	}
}

func TestExternalAuthorityDoesNotTrustKernelTLS(t *testing.T) {
	for _, style := range []string{"skip validation", "development defaults", "custom roots"} {
		t.Run(style, func(t *testing.T) {
			kernel, _, kernelCalls := authorityKernelFixture(t)
			var requests atomic.Int32
			authority := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.Method == http.MethodGet {
					_, _ = fmt.Fprintf(w, `{"token_endpoint":%q}`, "https://"+r.Host+"/token")
					return
				}
				_, _ = io.WriteString(w, `{"access_token":"`+authorityTestBearer+`"}`)
			}))
			t.Cleanup(authority.Close)
			uri := authorityKernelURI(kernel)
			options := []ClientOption{WithAuthority(authority.URL)}
			switch style {
			case "skip validation":
				uri += "?skipTlsValidation=true"
			case "development defaults":
				options = append(options, WithDevelopmentDefaults())
			case "custom roots":
				options = append(options, WithTLS(&tls.Config{RootCAs: authorityFixtureRoots(authority)}))
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			client, err := Dial(ctx, append(options, WithConnectionString(uri))...)
			if client != nil {
				_ = client.Close()
			}
			if requests.Load() != 0 || kernelCalls.Load() != 0 {
				t.Fatal("the SDK sent an HTTP request using the kernel's trust policy or fell back to kernel exchange")
			}
			var rejected *AuthenticationError
			var invalidCertificate *tls.CertificateVerificationError
			if !errors.As(err, &invalidCertificate) || errors.As(err, &rejected) {
				t.Fatal("Dial must surface a retryable discovery TLS failure")
			}
		})
	}
}
