// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package connection

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

// Token contains a bearer credential. It deliberately formats without its value.
type Token struct {
	// AccessToken is the sensitive bearer credential. Never log this field.
	AccessToken string
	// Expiry is the expiration time; zero means the external source owns expiry policy.
	Expiry time.Time
}

func (Token) String() string   { return "[redacted token]" }
func (Token) GoString() string { return "[redacted token]" }

// TokenSource supplies credentials and must honor cancellation; it may be called concurrently.
type TokenSource interface {
	Token(context.Context) (Token, error)
}

// AuthenticationError identifies rejected credentials or an unusable token response.
// It deliberately excludes response bodies and credential values.
type AuthenticationError struct {
	// StatusCode is the rejected HTTP status, or zero for an unusable token response.
	StatusCode int
}

func (e *AuthenticationError) Error() string {
	return fmt.Sprintf("chronicle: authentication failed (HTTP %d)", e.StatusCode)
}

// OAuth owns one HTTP transport and serializes refreshes without background work.
type OAuth struct {
	client               *http.Client
	endpoint, id, secret string
	discovery, scope     string
	external             bool
	gate                 chan struct{}
	cached               Token
	failedAt             time.Time
	lastError            error
	invalidated          atomic.Bool
}

var (
	errTokenRedirect       = errors.New("chronicle: token endpoint redirect refused")
	errTokenResponseHeader = errors.New("malformed response header")
)

// refuseRedirects fails a redirect response in the transport. http.Client would
// otherwise include the redirect target in its error, even with CheckRedirect set.
type refuseRedirects struct{ *http.Transport }

func (t refuseRedirects) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := t.Transport.RoundTrip(request)
	// The parser quotes the header line it rejects.
	if _, ok := errors.AsType[textproto.ProtocolError](err); ok {
		return nil, errTokenResponseHeader
	}
	if err != nil {
		return nil, err
	}
	if response.StatusCode >= 300 && response.StatusCode < 400 {
		_ = response.Body.Close()
		return nil, errTokenRedirect
	}
	return response, nil
}

func NewOAuth(address, id, secret string, config *tls.Config) *OAuth {
	transport := &http.Transport{TLSClientConfig: config.Clone(), Proxy: http.ProxyFromEnvironment}
	return &OAuth{client: &http.Client{Transport: refuseRedirects{transport}, Timeout: 5 * time.Second},
		endpoint: "https://" + address + "/connect/token", id: id, secret: secret, gate: make(chan struct{}, 1)}
}

func (s *OAuth) Close() { s.client.CloseIdleConnections() }

// Plaintext exchanges tokens over HTTP, for a kernel reached through something that
// terminates TLS (connection string disableTls=true). It returns the source for chaining.
func (s *OAuth) Plaintext() *OAuth {
	s.endpoint = "http://" + strings.TrimPrefix(s.endpoint, "https://")
	return s
}

// Invalidate discards a rejected token on the next acquisition without waiting
// for an in-flight HTTP refresh. Failed-refresh fallback must not reuse it.
func (s *OAuth) Invalidate() { s.invalidated.Store(true) }

func (s *OAuth) Token(ctx context.Context) (Token, error) {
	select {
	case s.gate <- struct{}{}:
	case <-ctx.Done():
		return Token{}, ctx.Err()
	}
	defer func() { <-s.gate }()
	if err := ctx.Err(); err != nil {
		return Token{}, err
	}
	if s.invalidated.Swap(false) {
		s.cached, s.failedAt, s.lastError = Token{}, time.Time{}, nil
	}
	now := time.Now()
	if s.cached.AccessToken != "" && now.Before(s.cached.Expiry.Add(-time.Minute)) {
		return s.cached, nil
	}
	if now.Sub(s.failedAt) < 5*time.Second {
		if now.Before(s.cached.Expiry) {
			return s.cached, nil
		}
		return Token{}, s.lastError
	}
	token, err := s.fetch(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return Token{}, ctx.Err()
		}
		now = time.Now()
		s.failedAt, s.lastError = now, err
		if now.Before(s.cached.Expiry) {
			return s.cached, nil
		}
		return Token{}, err
	}
	s.cached, s.failedAt, s.lastError = token, time.Time{}, nil
	return token, nil
}

func (s *OAuth) fetch(ctx context.Context) (Token, error) {
	if err := s.resolveExternalEndpoint(ctx); err != nil {
		return Token{}, err
	}
	form := url.Values{"grant_type": {"client_credentials"}, "client_id": {s.id}, "client_secret": {s.secret}}
	if s.scope != "" {
		form.Set("scope", s.scope)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return Token{}, s.exchangeError("chronicle: invalid token endpoint", nil)
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response, err := s.client.Do(request)
	if errors.Is(err, errTokenRedirect) {
		return Token{}, errTokenRedirect
	}
	if err != nil {
		return Token{}, s.exchangeError("chronicle: token exchange", err)
	}
	// The body is fully read below; a read-only HTTP body's Close error cannot
	// change the token result or conceal an incomplete read.
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		if response.StatusCode == http.StatusBadRequest || response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden {
			return Token{}, &AuthenticationError{StatusCode: response.StatusCode}
		}
		return Token{}, s.exchangeError(fmt.Sprintf("chronicle: token endpoint returned HTTP %d", response.StatusCode), nil)
	}
	return s.readToken(ctx, response.Body)
}

func (s *OAuth) readToken(ctx context.Context, reader io.Reader) (Token, error) {
	body, err := io.ReadAll(io.LimitReader(reader, oauthBodyLimit+1))
	if err != nil {
		return Token{}, s.exchangeError("chronicle: read token response", err)
	}
	if len(body) > oauthBodyLimit {
		return Token{}, s.exchangeError("chronicle: token response too large", nil)
	}
	token, err := decodeToken(body)
	if !s.external {
		return token, err
	}
	if ctx.Err() != nil {
		return Token{}, ctx.Err()
	}
	if err != nil {
		// Keep terminal invalid-token classification without exposing payloads.
		return Token{}, &externalOAuthError{cause: err}
	}
	return token, nil
}

func decodeToken(body []byte) (Token, error) {
	var data struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   *int64 `json:"expires_in"`
		TokenType   string `json:"token_type"`
	}
	if json.Unmarshal(body, &data) != nil || data.AccessToken == "" || (data.TokenType != "" && !strings.EqualFold(data.TokenType, "bearer")) {
		return Token{}, &AuthenticationError{}
	}
	seconds := int64(3600)
	if data.ExpiresIn != nil {
		seconds = *data.ExpiresIn
	}
	if seconds <= 0 || seconds > 31536000 {
		return Token{}, &AuthenticationError{}
	}
	return Token{AccessToken: data.AccessToken, Expiry: time.Now().Add(time.Duration(seconds) * time.Second)}, nil
}

func (s *OAuth) exchangeError(message string, cause error) error {
	if s.external {
		return &externalOAuthError{cause: safeAuthorityCause(cause)}
	}
	if cause == nil {
		return errors.New(message)
	}
	return fmt.Errorf("%s: %w", message, cause)
}
