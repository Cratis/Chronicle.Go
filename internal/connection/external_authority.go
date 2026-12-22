// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package connection

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"
	"time"
)

const (
	oauthBodyLimit       = 1 << 20
	externalOAuthTimeout = 5 * time.Second
)

// ValidExternalOAuthURL checks both configured URLs and discovery results before use.
func ValidExternalOAuthURL(raw string, authority bool) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil &&
		!strings.Contains(raw, "#") && (!authority || (u.RawQuery == "" && !u.ForceQuery))
}

// NewExternalOAuth owns a transport isolated from kernel TLS policy. Exactly one
// of endpoint and discovery is supplied, and the caller validates the configured URL.
func NewExternalOAuth(endpoint, discovery, scope, id, secret string, testTLS *tls.Config) *OAuth {
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if testTLS != nil && testTLS.RootCAs != nil {
		config.RootCAs = testTLS.RootCAs.Clone()
	}
	// net/http keeps dialing after a request times out or is canceled, so the dial
	// and handshake need limits of their own to release a stalled connection.
	transport := &http.Transport{
		TLSClientConfig:     config,
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: externalOAuthTimeout}).DialContext,
		TLSHandshakeTimeout: externalOAuthTimeout,
	}
	return &OAuth{
		client: &http.Client{
			Transport: transport,
			Timeout:   externalOAuthTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		endpoint: endpoint, discovery: discovery, scope: scope, id: id, secret: secret,
		gate: make(chan struct{}, 1), external: true,
	}
}

func (s *OAuth) resolveExternalEndpoint(ctx context.Context) error {
	if s.endpoint != "" || s.discovery == "" {
		return nil
	}
	endpoint, err := s.discover(ctx)
	if err == nil {
		// Keep authenticated discovery even if the following exchange fails.
		s.endpoint = endpoint
	}
	return err
}

func (s *OAuth) discover(ctx context.Context) (string, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, s.discovery, nil)
	if err != nil {
		return "", discoveryError(err)
	}
	response, err := s.client.Do(request)
	if err != nil {
		return "", discoveryError(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return "", discoveryError(nil)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, oauthBodyLimit+1))
	if err != nil || len(body) > oauthBodyLimit {
		return "", discoveryError(err)
	}
	var document struct {
		TokenEndpoint string `json:"token_endpoint"`
	}
	if json.Unmarshal(body, &document) != nil || !ValidExternalOAuthURL(document.TokenEndpoint, false) {
		return "", discoveryError(nil)
	}
	return document.TokenEndpoint, nil
}

func discoveryError(cause error) error {
	return &externalOAuthError{discovery: true, cause: safeAuthorityCause(cause)}
}

type externalOAuthError struct {
	discovery bool
	cause     error
}

func (e *externalOAuthError) Error() string {
	if e.discovery {
		return "chronicle: external OAuth discovery failed"
	}
	return "chronicle: external OAuth token exchange failed"
}

func (e *externalOAuthError) Unwrap() error { return e.cause }

var errAuthorityTransport = errors.New("external OAuth transport failed")

// Preserve useful error categories, not the original transport objects: even
// nested network and certificate errors can retain attacker-controlled data.
func safeAuthorityCause(err error) error {
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	switch cause := err.(type) {
	case nil:
		return nil
	case *url.Error:
		return safeAuthorityCause(cause.Err)
	case *net.OpError:
		return &net.OpError{Op: "network", Err: safeAuthorityCause(cause.Err)}
	case *net.DNSError:
		return &net.DNSError{Err: "lookup failed", IsTimeout: cause.IsTimeout, IsTemporary: cause.IsTemporary, IsNotFound: cause.IsNotFound}
	case *os.SyscallError:
		return &os.SyscallError{Syscall: "network", Err: safeAuthorityCause(cause.Err)}
	case syscall.Errno:
		return cause
	}
	if err == io.EOF || err == io.ErrUnexpectedEOF || err == net.ErrClosed {
		return err
	}
	return safeAuthorityTLSCause(err)
}

func safeAuthorityTLSCause(err error) error {
	switch cause := err.(type) {
	case tls.AlertError:
		return cause
	case tls.RecordHeaderError:
		return tls.RecordHeaderError{Msg: "invalid TLS record"}
	case *tls.CertificateVerificationError:
		return &tls.CertificateVerificationError{Err: safeAuthorityCause(cause.Err)}
	case x509.UnknownAuthorityError:
		return x509.UnknownAuthorityError{}
	case x509.CertificateInvalidError:
		return x509.CertificateInvalidError{Reason: cause.Reason}
	case x509.HostnameError:
		return x509.HostnameError{Certificate: &x509.Certificate{}}
	case x509.SystemRootsError:
		return x509.SystemRootsError{Err: safeAuthorityCause(cause.Err)}
	default:
		if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
			return context.DeadlineExceeded
		}
		return errAuthorityTransport
	}
}
