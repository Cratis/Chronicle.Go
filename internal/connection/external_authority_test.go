// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package connection

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	testAuthoritySecret = "test-external-secret-marker"
	testAuthorityBearer = "test-external-bearer-marker"
	testAuthorityBody   = "test-external-body-marker"
)

func testExternalOAuth(t *testing.T, server *httptest.Server, discover bool) *OAuth {
	t.Helper()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	endpoint, discovery := server.URL+"/token", ""
	if discover {
		endpoint, discovery = "", server.URL+"/.well-known/openid-configuration"
	}
	source := NewExternalOAuth(endpoint, discovery, "", "authority-test-id", testAuthoritySecret, &tls.Config{RootCAs: roots})
	t.Cleanup(source.Close)
	return source
}

func respondWithAuthorityToken(w http.ResponseWriter) {
	_, _ = fmt.Fprintf(w, `{"access_token":%q}`, testAuthorityBearer)
}

func requireAuthorityToken(t *testing.T, source *OAuth, ctx context.Context) {
	t.Helper()
	if token, err := source.Token(ctx); err != nil || token.AccessToken != testAuthorityBearer {
		t.Error("the authority did not issue the expected bearer token")
	}
}

func requireRedactedAuthorityError(t *testing.T, err error, forbidden ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("expected the external OAuth request to fail")
	}
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		if _, ok := cause.(*url.Error); ok {
			t.Error("error chain retained a URL-bearing cause")
		}
		for _, format := range []string{"%v", "%+v", "%#v", "%s", "%q"} {
			for _, marker := range forbidden {
				if strings.Contains(fmt.Sprintf(format, cause), marker) {
					t.Errorf("error cause %T exposed sensitive data under %s", cause, format)
				}
			}
		}
	}
}

func TestExternalOAuthRefusesRedirects(t *testing.T) {
	for _, stage := range []string{"discovery", "exchange"} {
		for _, code := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
			t.Run(fmt.Sprintf("%s/%d", stage, code), func(t *testing.T) {
				var targetRequests atomic.Int32
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/redirect-target" {
						targetRequests.Add(1)
						respondWithAuthorityToken(w)
						return
					}
					w.Header().Set("Location", "https://"+r.Host+"/redirect-target?private-location-marker")
					w.WriteHeader(code)
				}))
				t.Cleanup(server.Close)
				source := testExternalOAuth(t, server, stage == "discovery")
				_, err := source.Token(t.Context())
				if targetRequests.Load() != 0 {
					t.Fatal("redirect target received an HTTP request")
				}
				requireRedactedAuthorityError(t, err, server.URL, "private-location-marker", testAuthoritySecret)
			})
		}
	}
}

func TestExternalOAuthValidatesDiscoveredEndpoint(t *testing.T) {
	for _, kind := range []string{"http", "relative", "missing", "userinfo", "different host"} {
		t.Run(kind, func(t *testing.T) {
			var targetRequests atomic.Int32
			target := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				targetRequests.Add(1)
				if r.Method != http.MethodPost || r.ParseForm() != nil || r.PostForm.Get("client_secret") != testAuthoritySecret {
					t.Error("unexpected exchange at the discovered endpoint")
				}
				respondWithAuthorityToken(w)
			})
			server := httptest.NewTLSServer(target)
			t.Cleanup(server.Close)
			address := strings.TrimPrefix(server.URL, "https://")
			_, port, err := net.SplitHostPort(address)
			if err != nil {
				t.Fatal("invalid test server address")
			}
			var endpoint string
			switch kind {
			case "http":
				plain := httptest.NewServer(target)
				t.Cleanup(plain.Close)
				endpoint = plain.URL + "/token"
			case "relative":
				endpoint = "/token"
			case "userinfo":
				endpoint = "https://private-userinfo-marker@" + address + "/token"
			case "different host":
				endpoint = "https://example.com:" + port + "/token"
			}
			discovery := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if kind == "missing" {
					_, _ = io.WriteString(w, `{}`)
					return
				}
				_, _ = fmt.Fprintf(w, `{"token_endpoint":%q}`, endpoint)
			}))
			t.Cleanup(discovery.Close)
			source := testExternalOAuth(t, discovery, true)
			if kind == "different host" {
				// Route the certificate's example.com SAN to the local test server.
				transport := source.client.Transport.(*http.Transport)
				transport.Proxy = nil
				transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
					if addr == "example.com:"+port {
						addr = address
					}
					return (&net.Dialer{}).DialContext(ctx, network, addr)
				}
				requireAuthorityToken(t, source, t.Context())
				if targetRequests.Load() != 1 {
					t.Fatal("the discovered HTTPS host was not used")
				}
				return
			}
			_, err = source.Token(t.Context())
			if targetRequests.Load() != 0 {
				t.Fatal("an invalid discovered endpoint received a request")
			}
			requireRedactedAuthorityError(t, err, discovery.URL, server.URL, "private-userinfo-marker", testAuthoritySecret)
		})
	}
}

func TestExternalOAuthThrottlesDiscoveryFailures(t *testing.T) {
	for _, kind := range []string{"oversized", "malformed", "non-200"} {
		t.Run(kind, func(t *testing.T) {
			var discoveries, exchanges atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					exchanges.Add(1)
					respondWithAuthorityToken(w)
					return
				}
				discoveries.Add(1)
				switch kind {
				case "non-200":
					w.WriteHeader(http.StatusUnauthorized)
				case "malformed":
					_, _ = io.WriteString(w, testAuthorityBody)
					return
				}
				_, _ = fmt.Fprintf(w, `{"token_endpoint":%q}`, "https://"+r.Host+"/token")
				if kind == "oversized" {
					_, _ = io.WriteString(w, strings.Repeat(" ", 1<<20))
				}
			}))
			t.Cleanup(server.Close)
			source := testExternalOAuth(t, server, true)
			for range 2 {
				_, err := source.Token(t.Context())
				requireRedactedAuthorityError(t, err, server.URL, testAuthorityBody)
				var rejected *AuthenticationError
				if errors.As(err, &rejected) {
					t.Error("discovery failure must be retryable")
				}
			}
			if discoveries.Load() != 1 || exchanges.Load() != 0 {
				t.Fatalf("discoveries=%d exchanges=%d", discoveries.Load(), exchanges.Load())
			}
		})
	}
}

func TestExternalOAuthSharesDiscoveryWithCancellableWaiters(t *testing.T) {
	var discoveries, exchanges atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	releaseDiscovery := sync.OnceFunc(func() { close(release) })
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			if discoveries.Add(1) == 1 {
				close(started)
			}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			_, _ = fmt.Fprintf(w, `{"token_endpoint":%q}`, "https://"+r.Host+"/token")
			return
		}
		exchanges.Add(1)
		respondWithAuthorityToken(w)
	}))
	t.Cleanup(server.Close)
	source := testExternalOAuth(t, server, true)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var callers sync.WaitGroup
	defer callers.Wait()
	defer releaseDiscovery()
	for range 8 {
		callers.Go(func() { requireAuthorityToken(t, source, ctx) })
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("discovery did not begin")
	}
	waiter, stopWaiting := context.WithCancel(ctx)
	waiting, result := make(chan struct{}), make(chan error, 1)
	callers.Go(func() {
		close(waiting)
		_, err := source.Token(waiter)
		result <- err
	})
	<-waiting
	stopWaiting()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("waiting caller did not return its cancellation")
		}
	case <-ctx.Done():
		t.Fatal("waiting caller did not return while discovery was blocked")
	}
	releaseDiscovery()
	callers.Wait()
	if discoveries.Load() != 1 || exchanges.Load() != 1 {
		t.Fatalf("discoveries=%d exchanges=%d", discoveries.Load(), exchanges.Load())
	}
}

func TestExternalOAuthCancellationDoesNotThrottleNextCaller(t *testing.T) {
	for _, stage := range []string{http.MethodGet, http.MethodPost} {
		t.Run(stage, func(t *testing.T) {
			var blocked atomic.Bool
			var discoveries atomic.Int32
			started, release := make(chan struct{}), make(chan struct{})
			defer close(release)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					discoveries.Add(1)
				}
				if r.Method == stage && !blocked.Swap(true) {
					// Read the form so the HTTP/1 server can observe a closed connection.
					_, _ = io.Copy(io.Discard, r.Body)
					close(started)
					select {
					case <-r.Context().Done():
					case <-release:
					}
					return
				}
				if r.Method == http.MethodGet {
					_, _ = fmt.Fprintf(w, `{"token_endpoint":%q}`, "https://"+r.Host+"/token")
					return
				}
				respondWithAuthorityToken(w)
			}))
			t.Cleanup(server.Close)
			source := testExternalOAuth(t, server, true)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			first, cancelFirst := context.WithCancel(ctx)
			defer cancelFirst()
			result := make(chan error, 1)
			go func() {
				_, err := source.Token(first)
				result <- err
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Error("the request to cancel did not arrive")
			}
			cancelFirst()
			if err := <-result; !errors.Is(err, context.Canceled) {
				t.Fatal("canceled request did not report caller cancellation")
			}
			requireAuthorityToken(t, source, ctx)
			want := int32(1)
			if stage == http.MethodGet {
				want = 2
			}
			if discoveries.Load() != want {
				t.Fatalf("discoveries=%d, want %d", discoveries.Load(), want)
			}
		})
	}
}

func TestExternalOAuthInvalidationKeepsDiscovery(t *testing.T) {
	var discoveries, exchanges atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			discoveries.Add(1)
			_, _ = fmt.Fprintf(w, `{"token_endpoint":%q}`, "https://"+r.Host+"/token")
			return
		}
		_, _ = fmt.Fprintf(w, `{"access_token":"fixture-%d"}`, exchanges.Add(1))
	}))
	t.Cleanup(server.Close)
	source := testExternalOAuth(t, server, true)
	first, err := source.Token(t.Context())
	if err != nil || first.AccessToken == "" {
		t.Fatal("first exchange failed")
	}
	source.Invalidate()
	second, err := source.Token(t.Context())
	if err != nil || second.AccessToken == first.AccessToken || discoveries.Load() != 1 || exchanges.Load() != 2 {
		t.Fatal("invalidation did not re-exchange at the discovered endpoint")
	}
}

func TestExternalOAuthResponseErrorsAreRedacted(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int
		body string
	}{
		{"bad request", http.StatusBadRequest, testAuthorityBody},
		{"unauthorized", http.StatusUnauthorized, testAuthorityBody},
		{"forbidden", http.StatusForbidden, testAuthorityBody},
		{"unavailable", http.StatusServiceUnavailable, testAuthorityBody},
		{"malformed", http.StatusOK, `{"access_token":"` + testAuthorityBearer + `",` + testAuthorityBody},
		{"oversized", http.StatusOK, `{"access_token":"` + testAuthorityBearer + `"}` + strings.Repeat(" ", 1<<20)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.code)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(server.Close)
			source := testExternalOAuth(t, server, false)
			_, err := source.Token(t.Context())
			requireRedactedAuthorityError(t, err, server.URL, testAuthoritySecret, testAuthorityBearer, testAuthorityBody)
			if tc.code < 500 && tc.code != http.StatusOK {
				var rejected *AuthenticationError
				if !errors.As(err, &rejected) || rejected.StatusCode != tc.code {
					t.Fatal("credential rejection lost its HTTP status")
				}
			}
			if tc.name == "malformed" {
				if _, ok := err.(*AuthenticationError); !ok {
					t.Fatal("an unusable token must be reported as an authentication error")
				}
			}
		})
	}
}

func TestExternalOAuthReleasesStalledHandshakes(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan net.Conn, 1)
	released := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(accepted)
		peer, err := listener.Accept()
		if err != nil {
			return
		}
		defer func() { _ = peer.Close() }()
		accepted <- peer
		// Never answer the handshake; reading ends only when the client lets go.
		_, _ = io.Copy(io.Discard, peer)
		close(released)
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		if peer, ok := <-accepted; ok {
			_ = peer.Close()
		}
		<-done
	})
	source := NewExternalOAuth("https://"+listener.Addr().String(), "", "", "fixture-id", testAuthoritySecret, nil)
	t.Cleanup(source.Close)
	transport := source.client.Transport.(*http.Transport)
	if transport.TLSHandshakeTimeout <= 0 || transport.DialContext == nil {
		t.Fatal("the transport does not limit dialing and TLS handshakes")
	}
	transport.TLSHandshakeTimeout = 50 * time.Millisecond

	_, err = source.Token(t.Context())

	requireRedactedAuthorityError(t, err, listener.Addr().String())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Error("redaction lost the timeout category")
	}
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("the stalled connection was not released before the client closed")
	}
}

func TestExternalOAuthTransportCausesAreInspectableAndRedacted(t *testing.T) {
	const privateURL = "https://private-authority-marker.invalid/token"
	for _, stage := range []string{"discovery", "exchange"} {
		t.Run(stage, func(t *testing.T) {
			endpoint, discovery := privateURL, ""
			if stage == "discovery" {
				endpoint, discovery = "", privateURL
			}
			source := NewExternalOAuth(endpoint, discovery, "", "fixture-id", testAuthoritySecret, nil)
			t.Cleanup(source.Close)
			source.client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
				cause := &net.OpError{Op: privateURL, Err: x509.HostnameError{
					Host: privateURL, Certificate: &x509.Certificate{DNSNames: []string{testAuthorityBearer, testAuthorityBody}},
				}}
				return nil, &url.Error{URL: privateURL, Err: cause, Op: testAuthoritySecret}
			})
			_, err := source.Token(t.Context())
			requireRedactedAuthorityError(t, err, privateURL, "private-authority-marker", testAuthoritySecret, testAuthorityBearer, testAuthorityBody)
			var network *net.OpError
			var hostname x509.HostnameError
			if !errors.As(err, &network) || !errors.As(err, &hostname) {
				t.Fatal("redaction lost the network or certificate error category")
			}
		})
	}
}
