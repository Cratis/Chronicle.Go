// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"crypto/tls"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestParseConnectionString(t *testing.T) {
	for _, test := range []struct {
		name, input, address string
		count                int
		invalid              bool
	}{
		{"defaults", "chronicle://localhost", "localhost:35000", 1, false},
		{"IPv6", "chronicle://[::1]:35001", "[::1]:35001", 1, false},
		{"IPv6 default", "chronicle://[::1]", "[::1]:35000", 1, false},
		{"multiple", "chronicle://host:35000,[::1]:35002/", "host:35000", 2, false},
		{"encoded auth", "chronicle://my%40client:p%3Ass%40word@host", "host:35000", 1, false},
		{"SRV", "chronicle+srv://cluster", "cluster:35000", 1, false},
		{"anonymous", "chronicle://host/?auth=none", "host:35000", 1, false},
		{"case insensitive", "CHRONICLE://host/?AUTH=NONE&SkipTlsValidation=TRUE&SkipCompatibilityCheck=False", "host:35000", 1, false},
		{"case duplicate", "chronicle://host?auth=none&AUTH=NONE", "", 0, true},
		{"invalid query escape", "chronicle://host?auth=%ZZ", "", 0, true},
		{"API key", "chronicle://host?apiKey=sensitive", "host:35000", 1, false},
		{"scheme", "https://host", "", 0, true},
		{"empty host", "chronicle://", "", 0, true},
		{"partial credentials", "chronicle://client@host", "", 0, true},
		{"empty secret", "chronicle://client:@host", "", 0, true},
		{"auth conflict", "chronicle://client:secret@host?auth=none", "", 0, true},
		{"API conflict", "chronicle://client:secret@host?apiKey=key", "", 0, true},
		{"unknown", "chronicle://host?ignored=true", "", 0, true},
		{"duplicate", "chronicle://host?auth=none&auth=none", "", 0, true},
		{"invalid escape", "chronicle://client:%ZZ@host", "", 0, true},
		{"overflow port", "chronicle://host:65536", "", 0, true},
		{"zero port", "chronicle://host:0", "", 0, true},
		{"trailing colon", "chronicle://host:", "", 0, true},
		{"unbracketed IPv6", "chronicle://::1", "", 0, true},
		{"bracketed hostname", "chronicle://[host]:35000", "", 0, true},
		{"path", "chronicle://host/store", "", 0, true},
		{"fragment", "chronicle://host#secret", "", 0, true},
		{"bad boolean", "chronicle://host?skipTlsValidation=yes", "", 0, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			value, err := ParseConnectionString(test.input)
			if test.invalid {
				if !errors.Is(err, ErrInvalidConfiguration) {
					t.Fatalf("error = %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(value.Addresses()) != test.count || value.Addresses()[0].String() != test.address {
				t.Fatalf("addresses = %v", value.Addresses())
			}
			copy := value.Addresses()
			copy[0].Host = "mutated"
			if value.Addresses()[0].Host == "mutated" {
				t.Fatal("mutable addresses leaked")
			}
		})
	}
	value, err := ParseConnectionString("chronicle://my%40client:p%3Ass%40word@host")
	if err != nil || value.clientID != "my@client" || value.secret != "p:ss@word" {
		t.Fatal("credentials were not decoded")
	}
	defaults, err := ParseConnectionString("chronicle://localhost")
	if err != nil || defaults.clientID != developmentClient || defaults.secret != developmentSecret || defaults.skipTLS {
		t.Fatal("wrong defaults")
	}
}

func TestConnectionStringOptionValues(t *testing.T) {
	parsed, err := ParseConnectionString("chronicle://host?SkipTlsValidation=TRUE&SkipCompatibilityCheck=%20True%20&AUTH=NONE")
	if err != nil || !parsed.skipTLS || !parsed.tlsSpecified || !parsed.skipCompatibility || !parsed.noAuth {
		t.Fatalf("case insensitive values not applied: %v", err)
	}
	parsed, err = ParseConnectionString("chronicle://host?APIKEY=a+b%2Bc")
	if err != nil || parsed.apiKey != "a+b+c" {
		t.Fatal("plus decoding differs from C#", err)
	}
}

func TestSRVNameServerDefaultsToDNSPort(t *testing.T) {
	for _, test := range []struct{ value, want string }{
		{"dns.example", "dns.example:53"},
		{"127.0.0.1", "127.0.0.1:53"},
		{"[::1]", "[::1]:53"},
		{"[::1]:5353", "[::1]:5353"},
	} {
		parsed, err := ParseConnectionString("chronicle+srv://cluster?srvNameServer=" + test.value)
		if err != nil || parsed.nameServer != test.want {
			t.Fatalf("%s: got %s, want %s: %v", test.value, parsed.nameServer, test.want, err)
		}
	}
}

func TestConnectionStringRedaction(t *testing.T) {
	const id, sensitive = "fixture-client", "fixture-sensitive"
	base, err := ParseConnectionString(DefaultConnectionString)
	if err != nil {
		t.Fatal("could not parse the default connection string")
	}
	for _, test := range []struct {
		name  string
		build func() (ConnectionString, error)
	}{
		{"parsed credentials", func() (ConnectionString, error) {
			return ParseConnectionString("chronicle://" + id + ":" + sensitive + "@host")
		}},
		{"parsed API key", func() (ConnectionString, error) {
			return ParseConnectionString("chronicle://host?apiKey=" + sensitive)
		}},
		{"parsed certificate password", func() (ConnectionString, error) {
			return ParseConnectionString("chronicle://host?certificatePassword=" + sensitive)
		}},
		{"attached credentials", func() (ConnectionString, error) { return base.WithCredentials(id, sensitive) }},
		{"attached API key", func() (ConnectionString, error) { return base.WithAPIKey(sensitive) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			value, err := test.build()
			if err != nil {
				t.Fatal("could not configure fixture credentials")
			}
			for _, v := range []any{value, &value} {
				for _, format := range []string{"%s", "%v", "%+v", "%#v", "%q"} {
					text := fmt.Sprintf(format, v)
					if strings.Contains(text, id) || strings.Contains(text, sensitive) {
						t.Errorf("format %s disclosed a credential", format)
					}
				}
			}
		})
	}
}

func TestClientOptionValidation(t *testing.T) {
	for _, options := range [][]ClientOption{
		{WithEventTagEnrichers(nil)},
		{nil}, {WithConnectTimeout(0)}, {WithTLS(nil)}, {WithTokenSource(nil)}, {WithGRPCConnection(nil)}, {WithTLS(&tls.Config{MinVersion: tls.VersionTLS11})},
		{WithConnectionString("chronicle://user:secret@host"), WithNoAuthentication()},
	} {
		client, err := NewClient(options...)
		if err == nil {
			_ = client.Close()
			t.Fatal("invalid options accepted")
		}
		if !errors.Is(err, ErrInvalidConfiguration) {
			t.Fatalf("error = %v", err)
		}
	}
	for _, input := range []string{"chronicle://host?certificatePath=a.pem&certificatePassword=secret"} {
		_, err := NewClient(WithConnectionString(input))
		if !errors.Is(err, ErrUnsupported) {
			t.Fatalf("%s: %v", input, err)
		}
	}
}

func TestTLSValidationPrecedence(t *testing.T) {
	for _, options := range [][]ClientOption{
		{WithTLS(&tls.Config{MinVersion: tls.VersionTLS12}), WithDevelopmentDefaults()},
		{WithDevelopmentDefaults(), WithTLS(&tls.Config{MinVersion: tls.VersionTLS12})},
		{WithConnectionString("chronicle://localhost?skipTlsValidation=false"), WithDevelopmentDefaults()},
	} {
		config := clientConfig{uri: "chronicle://localhost", connectTimeout: 1, keepAliveTimeout: 1, registrationRetry: RegistrationRetry{MaxAttempts: 1, InitialDelay: 1, MaximumDelay: 1, AttemptTimeout: 1}}
		for _, option := range options {
			option(&config)
		}
		_, policy, err := validateConfig(config)
		if err != nil || policy.InsecureSkipVerify {
			t.Fatalf("explicit validation overridden: %v", err)
		}
	}
}

func FuzzParseConnectionString(f *testing.F) {
	for _, seed := range []string{
		"", "chronicle://localhost", "chronicle://u:p%40ss@[::1]:35000?auth=none",
		"chronicle://host?certificatePath=%C3%A9", "chronicle://host?certificatePath=%FF",
		"chronicle+srv://host", "chronicle://one,two", "chronicle://[bad]", "chronicle://host?x=%zz",
		"chronicle://host?apiKey=sample%20%26+value", "chronicle://host?certificatePassword=sample%20value",
		"chronicle+srv://host?srvNameServer=[::1]:53", "chronicle://id%40example:p%3Ass%2Bword@[::1]",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		parsed, err := ParseConnectionString(input)
		if err != nil {
			return
		}
		if len(parsed.Addresses()) == 0 {
			t.Fatal("accepted empty endpoint")
		}
		if _, err := ParseConnectionString(parsed.String()); err != nil {
			t.Fatal("redacted endpoint cannot parse")
		}
		reparsed, err := ParseConnectionString(parsed.StringWithCredentials())
		if err != nil || !reflect.DeepEqual(reparsed, parsed) {
			t.Fatal("encoded connection did not round-trip")
		}
	})
}
