// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

const developmentClient = "chronicle-dev-client"
const developmentSecret = "chronicle-dev-secret"

// DefaultConnectionString is the endpoint NewClient uses without WithConnectionString.
const DefaultConnectionString = "chronicle://localhost:35000"

// DevelopmentConnectionString adds the public development client credentials.
// Use it only with local kernels. It does not relax TLS validation.
const DevelopmentConnectionString = "chronicle://" + developmentClient + ":" + developmentSecret + "@localhost:35000"

// ServerAddress is a Chronicle endpoint. Port defaults to 35000 during parsing.
type ServerAddress struct {
	// Host is a DNS name or unbracketed IP address.
	Host string
	// Port is the TCP port.
	Port uint16
}

// String returns host:port, with IPv6 brackets when required.
func (a ServerAddress) String() string { return net.JoinHostPort(a.Host, strconv.Itoa(int(a.Port))) }

// ConnectionString is an immutable parsed URI. Its zero value is not a usable endpoint.
// StringWithCredentials returns credentials; String and GoString never do. Format the
// value with %s, %v or %#v: a mismatched verb such as %d bypasses String.
// Parsing does not resolve DNS or connect.
type ConnectionString struct {
	addresses                                []ServerAddress
	clientID, secret, apiKey                 string
	srv, noAuth, explicitCredentials         bool
	skipTLS, tlsSpecified, skipCompatibility bool
	disableTLS, skipKeepAlive                bool
	certificatePath, certificatePassword     string
	caCertificatePath                        string
	loadBalancer, nameServer                 string
}

// Addresses returns a defensive copy of the configured endpoints.
func (s ConnectionString) Addresses() []ServerAddress {
	return append([]ServerAddress(nil), s.addresses...)
}

// IsSRV reports whether DNS SRV discovery was requested.
func (s ConnectionString) IsSRV() bool { return s.srv }

// String renders only scheme and addresses; credentials and query values are omitted.
func (s ConnectionString) String() string {
	scheme := "chronicle"
	if s.srv {
		scheme += "+srv"
	}
	addresses := make([]string, len(s.addresses))
	for i, address := range s.addresses {
		addresses[i] = address.String()
	}
	return scheme + "://" + strings.Join(addresses, ",")
}

// GoString is the credential-safe representation used by fmt with %#v.
func (s ConnectionString) GoString() string { return s.String() }

// WithCredentials returns a copy with the raw OAuth client ID and secret attached
// or replaced. It rejects empty values and conflicts with API key or no authentication.
func (s ConnectionString) WithCredentials(clientID, secret string) (ConnectionString, error) {
	if clientID == "" || secret == "" {
		return ConnectionString{}, invalidURI("credentials")
	}
	s.clientID, s.secret, s.explicitCredentials = clientID, secret, true
	if err := s.validateAuthentication(); err != nil {
		return ConnectionString{}, err
	}
	return s, nil
}

// WithAPIKey returns a copy with the raw API key attached or replaced.
// It rejects an empty key and conflicts with explicit credentials or no authentication.
// Trim a trailing newline from a key read from a file: such a key fails when connecting.
func (s ConnectionString) WithAPIKey(key string) (ConnectionString, error) {
	if key == "" {
		return ConnectionString{}, invalidURI("empty API key")
	}
	s.apiKey = key
	if err := s.validateAuthentication(); err != nil {
		return ConnectionString{}, err
	}
	return s, nil
}

// StringWithCredentials returns a canonical connection string containing any explicit
// client credentials, API key and certificate password in recoverable form. Pass it to
// WithConnectionString or store it in a protected environment variable. Never log it;
// use String for diagnostics. The zero value has no endpoint and its result cannot be parsed.
func (s ConnectionString) StringWithCredentials() string {
	endpoint := s.String()
	if s.explicitCredentials {
		scheme, addresses, _ := strings.Cut(endpoint, "://")
		endpoint = scheme + "://" + escapeConnectionValue(s.clientID) + ":" + escapeConnectionValue(s.secret) + "@" + addresses
	}

	var options []string
	if s.apiKey != "" {
		options = append(options, "apiKey="+escapeConnectionValue(s.apiKey))
	}
	if s.tlsSpecified {
		options = append(options, "skipTlsValidation="+strconv.FormatBool(s.skipTLS))
	}
	if s.disableTLS {
		options = append(options, "disableTls=true")
	}
	if s.skipCompatibility {
		options = append(options, "skipCompatibilityCheck=true")
	}
	if s.skipKeepAlive {
		options = append(options, "skipKeepAlive=true")
	}
	for _, option := range []struct{ name, value string }{
		{"loadBalancer", s.loadBalancer},
		{"srvNameServer", s.nameServer},
		{"certificatePath", s.certificatePath},
		{"certificatePassword", s.certificatePassword},
		{"caCertificatePath", s.caCertificatePath},
	} {
		if option.value != "" {
			options = append(options, option.name+"="+escapeConnectionValue(option.value))
		}
	}
	if s.noAuth {
		options = append(options, "auth=none")
	}
	if len(options) > 0 {
		endpoint += "?" + strings.Join(options, "&")
	}
	return endpoint
}

func escapeConnectionValue(value string) string {
	// The parser treats a literal '+' as data, not as an encoded space.
	return strings.ReplaceAll(url.QueryEscape(value), "+", "%20")
}

// ParseConnectionString parses Chronicle's multi-host grammar, including encoded
// credentials and IPv6. Unknown options, partial credentials and conflicting auth
// modes fail without echoing the input. Unsupported known modes parse for diagnostics
// but are rejected by NewClient. Unlike C#, certificate validation defaults to enabled.
func ParseConnectionString(value string) (ConnectionString, error) {
	s := ConnectionString{clientID: developmentClient, secret: developmentSecret}
	scheme, rest, ok := strings.Cut(value, "://")
	scheme = strings.ToLower(scheme)
	if !ok || (scheme != "chronicle" && scheme != "chronicle+srv") {
		return s, invalidURI("scheme")
	}
	s.srv = scheme == "chronicle+srv"
	if strings.Contains(rest, "#") {
		return s, invalidURI("fragment")
	}
	authority, query, _ := strings.Cut(rest, "?")
	authority = strings.TrimSuffix(authority, "/")
	if strings.Contains(authority, "/") {
		return s, invalidURI("path")
	}
	if at := strings.LastIndex(authority, "@"); at >= 0 {
		credentials := authority[:at]
		authority = authority[at+1:]
		id, secret, hasSecret := strings.Cut(credentials, ":")
		var err error
		s.clientID, err = url.PathUnescape(id)
		if err != nil {
			return s, invalidURI("credentials")
		}
		s.secret, err = url.PathUnescape(secret)
		if err != nil || !hasSecret || s.clientID == "" || s.secret == "" || strings.Contains(credentials, "@") {
			return s, invalidURI("credentials")
		}
		s.explicitCredentials = true
	}
	for _, host := range strings.Split(authority, ",") {
		address, err := parseAddress(host)
		if err != nil {
			return s, err
		}
		s.addresses = append(s.addresses, address)
	}
	if len(s.addresses) > 64 || (s.srv && len(s.addresses) != 1) {
		return s, invalidURI("endpoint count")
	}
	seen := make(map[string]bool)
	for _, entry := range strings.Split(query, "&") {
		if entry == "" {
			continue
		}
		name, value, _ := strings.Cut(entry, "=")
		name, err := url.PathUnescape(name)
		if err != nil {
			return s, invalidURI("query")
		}
		value, err = url.PathUnescape(value)
		if err != nil {
			return s, invalidURI("query")
		}
		name = strings.ToLower(name)
		if seen[name] {
			return s, invalidURI("duplicate option")
		}
		seen[name] = true
		switch name {
		case "auth":
			if !strings.EqualFold(value, "none") {
				return s, invalidURI("authentication mode")
			}
			s.noAuth = true
		case "apikey":
			if value == "" {
				return s, invalidURI("empty API key")
			}
			s.apiKey = value
		case "skiptlsvalidation", "skipcompatibilitycheck", "skipkeepalive", "disabletls":
			flag := strings.ToLower(strings.TrimSpace(value))
			if flag != "true" && flag != "false" {
				return s, invalidURI("boolean option")
			}
			s.setFlag(name, flag == "true")
		case "certificatepath", "certificatepassword", "cacertificatepath":
			if value == "" {
				return s, invalidURI("empty " + name)
			}
			s.setPath(name, value)
		case "loadbalancer":
			if value != "least-connections" && value != "round-robin" && value != "random" {
				return s, invalidURI("load balancer")
			}
			s.loadBalancer = value
		case "srvnameserver":
			if !strings.Contains(value, ":") {
				value = net.JoinHostPort(value, "53")
			} else if strings.HasPrefix(value, "[") && strings.HasSuffix(value, "]") {
				value += ":53"
			}
			address, err := parseAddress(value)
			if err != nil {
				return s, invalidURI("SRV name server")
			}
			s.nameServer = address.String()
		default:
			return s, invalidURI("unknown option")
		}
	}
	return s, s.validateAuthentication()
}

func (s ConnectionString) validateAuthentication() error {
	if (s.noAuth && (s.explicitCredentials || s.apiKey != "")) || (s.explicitCredentials && s.apiKey != "") {
		return invalidURI("conflicting authentication")
	}
	return nil
}

// setFlag records a boolean option already validated by the parser.
func (s *ConnectionString) setFlag(name string, value bool) {
	switch name {
	case "skiptlsvalidation":
		s.skipTLS, s.tlsSpecified = value, true
	case "skipcompatibilitycheck":
		s.skipCompatibility = value
	case "skipkeepalive":
		s.skipKeepAlive = value
	case "disabletls":
		s.disableTLS = value
	}
}

// setPath records a certificate option already validated by the parser.
func (s *ConnectionString) setPath(name, value string) {
	switch name {
	case "certificatepath":
		s.certificatePath = value
	case "certificatepassword":
		s.certificatePassword = value
	case "cacertificatepath":
		s.caCertificatePath = value
	}
}

func invalidURI(part string) error {
	return fmt.Errorf("%w: connection string %s", ErrInvalidConfiguration, part)
}

func parseAddress(value string) (ServerAddress, error) {
	host, port := value, "35000"
	if strings.HasPrefix(value, "[") && strings.HasSuffix(value, "]") {
		host = strings.TrimSuffix(strings.TrimPrefix(value, "["), "]")
		if net.ParseIP(host) == nil {
			return ServerAddress{}, invalidURI("IPv6 host")
		}
	} else if strings.Contains(value, ":") {
		var err error
		host, port, err = net.SplitHostPort(value)
		if err != nil {
			return ServerAddress{}, invalidURI("host or port")
		}
		if strings.HasPrefix(value, "[") && net.ParseIP(host) == nil {
			return ServerAddress{}, invalidURI("IPv6 host")
		}
	}
	if host == "" || strings.ContainsAny(host, " @/?#%\\\t\r\n[]") {
		return ServerAddress{}, invalidURI("host")
	}
	p, err := strconv.ParseUint(port, 10, 16)
	if err != nil || p == 0 {
		return ServerAddress{}, invalidURI("port")
	}
	return ServerAddress{Host: host, Port: uint16(p)}, nil
}
