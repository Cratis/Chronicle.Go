// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cratis/chronicle.go/contracts/clients"
	"google.golang.org/grpc"
)

func TestConnectionStringEncoding(t *testing.T) {
	for _, test := range []struct{ name, input, canonical string }{
		{"implicit credentials", "CHRONICLE://one,[::1]:35001/?SkipKeepAlive=TRUE&LoadBalancer=round-robin&disableTls=true", "chronicle://one:35000,[::1]:35001?disableTls=true&skipKeepAlive=true&loadBalancer=round-robin"},
		{"explicit credentials", "chronicle://u%40id:p%3Ass+word@host?SkipTlsValidation=true", "chronicle://u%40id:p%3Ass%2Bword@host:35000?skipTlsValidation=true"},
		{"API key and TLS preference", "chronicle+srv://cluster?srvNameServer=[::1]&skipTlsValidation=false&skipCompatibilityCheck=true&apiKey=sample%26+value", "chronicle+srv://cluster:35000?apiKey=sample%26%2Bvalue&skipTlsValidation=false&skipCompatibilityCheck=true&srvNameServer=%5B%3A%3A1%5D%3A53"},
		{"certificate options without authentication", "chronicle://host?auth=NONE&caCertificatePath=ca cert%26.pem&certificatePassword=demo pass%26word&certificatePath=client cert%26.pem&skipKeepAlive=false", "chronicle://host:35000?certificatePath=client%20cert%26.pem&certificatePassword=demo%20pass%26word&caCertificatePath=ca%20cert%26.pem&auth=none"},
	} {
		t.Run(test.name, func(t *testing.T) {
			parsed := mustParseConnectionForEncoding(t, test.input)
			encoded := parsed.StringWithCredentials()
			if encoded != test.canonical {
				t.Error("encoded connection string is not canonical")
			}
			if !reflect.DeepEqual(mustParseConnectionForEncoding(t, encoded), parsed) {
				t.Error("round trip changed the parsed connection")
			}
		})
	}
}

func TestConnectionStringCredentialCopies(t *testing.T) {
	for _, test := range []struct {
		name, want string
		attach     func(ConnectionString, string) (ConnectionString, error)
	}{
		{"client credentials", "chronicle://sample-id:new%20%252F%2B%26@host:35000?skipTlsValidation=false", func(s ConnectionString, value string) (ConnectionString, error) {
			return s.WithCredentials("sample-id", value)
		}},
		{"API key", "chronicle://host:35000?apiKey=new%20%252F%2B%26&skipTlsValidation=false", ConnectionString.WithAPIKey},
	} {
		t.Run(test.name, func(t *testing.T) {
			base := mustParseConnectionForEncoding(t, "chronicle://host?skipTlsValidation=false")
			initial, err := test.attach(base, "old fixture value")
			if err != nil {
				t.Fatal("attaching credentials failed")
			}
			beforeRotation := initial.StringWithCredentials()
			rotated, err := test.attach(initial, "new %2F+&")
			if err != nil || rotated.StringWithCredentials() != test.want {
				t.Error("rotation did not preserve the endpoint options and use the new raw value")
			}
			if base.StringWithCredentials() != "chronicle://host:35000?skipTlsValidation=false" || initial.StringWithCredentials() != beforeRotation {
				t.Error("credential attachment changed its receiver")
			}
		})
	}
}

func TestConnectionStringConflictingOrEmptyCredentials(t *testing.T) {
	const id, secret, key = "fixture-identity", "fixture-password", "fixture-key"
	withCredentials := func(s ConnectionString) (ConnectionString, error) { return s.WithCredentials(id, secret) }
	withKey := func(s ConnectionString) (ConnectionString, error) { return s.WithAPIKey(key) }
	for _, test := range []struct {
		name, input string
		attach      func(ConnectionString) (ConnectionString, error)
	}{
		{"empty client ID", DefaultConnectionString, func(s ConnectionString) (ConnectionString, error) { return s.WithCredentials("", secret) }},
		{"empty secret", DefaultConnectionString, func(s ConnectionString) (ConnectionString, error) { return s.WithCredentials(id, "") }},
		{"empty key", "chronicle://host?apiKey=" + key, func(s ConnectionString) (ConnectionString, error) { return s.WithAPIKey("") }},
		{"client credentials with API key", "chronicle://host?apiKey=" + key, withCredentials},
		{"API key with development credentials", DevelopmentConnectionString, withKey},
		{"client credentials with no authentication", "chronicle://host?auth=none", withCredentials},
		{"API key with no authentication", "chronicle://host?auth=none", withKey},
	} {
		t.Run(test.name, func(t *testing.T) {
			base := mustParseConnectionForEncoding(t, test.input)
			got, err := test.attach(base)
			if !errors.Is(err, ErrInvalidConfiguration) || !reflect.DeepEqual(got, ConnectionString{}) {
				t.Fatal("expected an invalid configuration and a zero result")
			}
			for _, value := range []string{id, secret, key, developmentClient, developmentSecret} {
				if strings.Contains(err.Error(), value) {
					t.Error("the error disclosed a credential")
				}
			}
			if !reflect.DeepEqual(mustParseConnectionForEncoding(t, base.StringWithCredentials()), mustParseConnectionForEncoding(t, test.input)) {
				t.Error("failed credential attachment changed its receiver")
			}
		})
	}
}

func TestConnectionStringOAuthCredentialDelivery(t *testing.T) {
	const id, secret = "fixture-id:@/?#%&=+, test", "fixture-secret:@/?#%&=+, test"
	var verified atomic.Bool
	rpc := grpc.NewServer()
	clients.RegisterConnectionServiceServer(rpc, &boundsKernel{})
	t.Cleanup(rpc.Stop)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			rpc.ServeHTTP(w, r)
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/connect/token" || r.ParseForm() != nil ||
			r.Form.Get("client_id") != id || r.Form.Get("client_secret") != secret {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		verified.Store(true)
		_, _ = w.Write([]byte(`{"access_token":"fixture-token","expires_in":3600}`))
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())

	base := mustParseConnectionForEncoding(t, "chronicle://"+server.Listener.Addr().String()+"?skipKeepAlive=true&skipCompatibilityCheck=true")
	connection, err := base.WithCredentials(id, secret)
	if err != nil {
		t.Fatal("attaching OAuth credentials failed")
	}
	client, err := NewClient(WithConnectionString(connection.StringWithCredentials()), WithTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}))
	if err != nil {
		t.Fatal("constructing the OAuth client failed")
	}
	t.Cleanup(func() { _ = client.Close() })
	if err := client.Connect(t.Context()); err != nil || !verified.Load() {
		t.Fatal("the token endpoint did not receive the exact raw OAuth credentials and complete startup")
	}
}

func TestConnectionStringCleartextCredentialDelivery(t *testing.T) {
	for _, test := range []struct{ name, key string }{
		{"implicit credentials remain unsent", ""},
		{"API key remains exact", "fixture-key&=+%#/?@ test"},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := startTransportFixture(t, false)
			connection := mustParseConnectionForEncoding(t, "chronicle://"+fixture.address+"?disableTls=true&skipKeepAlive=true&skipCompatibilityCheck=true")
			var wantKeys []string
			if test.key != "" {
				var err error
				connection, err = connection.WithAPIKey(test.key)
				if err != nil {
					t.Fatal("attaching the API key failed")
				}
				wantKeys = []string{test.key}
			}
			if _, err := dialFixture(t, connection.StringWithCredentials()); err != nil {
				t.Fatal("encoded connection failed to reach the kernel fixture")
			}
			if !slices.Equal(fixture.seen("api-key"), wantKeys) || len(fixture.seen("authorization")) != 0 {
				t.Error("kernel received unexpected authentication metadata")
			}
		})
	}
}

func TestConnectionStringPresets(t *testing.T) {
	for _, test := range []struct {
		name, input string
		explicit    bool
	}{
		{"default", DefaultConnectionString, false},
		{"development", DevelopmentConnectionString, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			parsed := mustParseConnectionForEncoding(t, test.input)
			if !slices.Equal(parsed.Addresses(), []ServerAddress{{Host: "localhost", Port: 35000}}) ||
				parsed.explicitCredentials != test.explicit || parsed.clientID != developmentClient || parsed.secret != developmentSecret {
				t.Error("preset resolved to an unexpected endpoint or authentication mode")
			}
		})
	}
	fixture := startTransportFixture(t, true)
	// Retarget only the endpoint to exercise the development preset against a local, untrusted certificate.
	input := strings.TrimSuffix(DevelopmentConnectionString, "localhost:35000") + fixture.address
	_, err := dialFixture(t, input+"?skipKeepAlive=true&skipCompatibilityCheck=true")
	var unknownAuthority x509.UnknownAuthorityError
	if !errors.As(err, &unknownAuthority) {
		t.Fatal("development credentials did not preserve certificate validation")
	}
}

func mustParseConnectionForEncoding(t *testing.T, input string) ConnectionString {
	t.Helper()
	parsed, err := ParseConnectionString(input)
	if err != nil {
		t.Fatal("could not parse connection string")
	}
	return parsed
}
