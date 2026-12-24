// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package kernelfixture

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"
)

func TestCloseRunsEveryStepInReverseOrderAndJoinsErrors(t *testing.T) {
	first, second, terminated := errors.New("first"), errors.New("second"), errors.New("terminated")
	var order []string
	step := func(name string, err error) func(context.Context) error {
		return func(ctx context.Context) error {
			order = append(order, name)
			return errors.Join(err, ctx.Err())
		}
	}
	kernel := &Kernel{terminate: step("container", terminated)}
	for _, dependent := range []func(context.Context) error{step("first", first), step("second", second)} {
		if err := kernel.OnClose(dependent); err != nil {
			t.Fatal(err)
		}
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	// This only starts the shutdown; its result depends on which finishes first.
	_ = kernel.Close(canceled)
	err := kernel.Close(t.Context())
	for _, want := range []error{first, second, terminated} {
		if !errors.Is(err, want) {
			t.Errorf("Close error %v does not include %v", err, want)
		}
	}
	if errors.Is(err, context.Canceled) {
		t.Errorf("cleanup ran with the caller's canceled context: %v", err)
	}
	if want := []string{"second", "first", "container"}; !slices.Equal(order, want) {
		t.Errorf("close order = %v, want %v", order, want)
	}
	if err := kernel.OnClose(step("late", nil)); !errors.Is(err, ErrClosed) {
		t.Errorf("OnClose after Close = %v, want ErrClosed", err)
	}
}

func TestProbeTrustsOnlyTheCertificateItSaw(t *testing.T) {
	status := http.StatusServiceUnavailable
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) })
	kernel, impostor := startTLSServer(t, handler), startTLSServer(t, handler)

	if _, err := probe(t.Context(), kernel); err == nil {
		t.Fatal("an unhealthy kernel was reported ready")
	}
	status = http.StatusOK
	policy, err := probe(t.Context(), kernel)
	if err != nil {
		t.Fatal(err)
	}
	connection, err := tls.Dial("tcp", impostor, policy)
	if err == nil {
		_ = connection.Close()
	}
	var unknown x509.UnknownAuthorityError
	if !errors.As(err, &unknown) {
		t.Fatalf("dialing a server with another localhost certificate = %v, want an unknown authority", err)
	}
}

// startTLSServer serves a fresh self-signed localhost certificate, like a kernel.
func startTLSServer(t *testing.T, handler http.Handler) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	certificate, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{certificate}, PrivateKey: key}}}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server.Listener.Addr().String()
}
