// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"fmt"
	"math"
	"strings"

	"github.com/cratis/chronicle.go/internal/connection"
)

type optionRule func(config clientConfig) error

type uriRule func(config clientConfig, uri ConnectionString) error

var optionRules = []optionRule{
	checkConnectionHooks,
	checkLogger,
	func(config clientConfig) error { return config.naming.Validate() },
	checkScopeFactory,
	checkNilDependencies,
	checkStatsHandlerPresent,
	checkStatsHandlerBorrowed,
	checkBorrowedAuthentication,
	func(config clientConfig) error { return config.registrationMode.validate() },
}

var uriRules = []uriRule{
	validateLoadBalancer,
	checkUnsupportedURIOptions,
	checkTransportSecurityConflicts,
	checkBorrowedEndpoints,
	checkMessageSizes,
	checkKeepAlive,
	checkLifecycle,
	checkExternalOAuth,
	checkAuthenticationConflicts,
}

// rejectIf returns an invalid configuration error carrying the message when the condition holds.
func rejectIf(condition bool, message string) error {
	if condition {
		return fmt.Errorf("%w: %s", ErrInvalidConfiguration, message)
	}
	return nil
}

// setButNil reports whether an option was set to a nil value.
func setButNil(set bool, value any) bool {
	return set && nilValue(value)
}

// validateConfigOptions checks the options that do not depend on the parsed connection string.
func validateConfigOptions(config clientConfig) error {
	for _, rule := range optionRules {
		if err := rule(config); err != nil {
			return err
		}
	}
	return nil
}

// validateConfigForURI checks the options that interact with the parsed connection string.
func validateConfigForURI(config clientConfig, uri ConnectionString) error {
	for _, rule := range uriRules {
		if err := rule(config, uri); err != nil {
			return err
		}
	}
	return nil
}

func checkConnectionHooks(config clientConfig) error {
	for _, hooks := range [][]ConnectionHook{config.connectedHooks, config.disconnectedHooks} {
		for _, hook := range hooks {
			if err := rejectIf(hook == nil, "nil connection hook"); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkLogger(config clientConfig) error {
	return rejectIf(config.loggerSet && config.logger == nil, "nil logger")
}

func checkScopeFactory(config clientConfig) error {
	return rejectIf(setButNil(config.reactorServicesSet, config.reactorServices), "nil scope factory")
}

func checkNilDependencies(config clientConfig) error {
	nilTLS := config.tlsSet && config.tls == nil
	nilTransportOrResolver := setButNil(config.borrowedSet, config.borrowed) || setButNil(config.resolverSet, config.resolver)
	nilToken := setButNil(config.tokenSet, config.tokenSource)
	return rejectIf(nilTLS || nilTransportOrResolver || nilToken, "nil TLS, transport, resolver or token source")
}

func checkStatsHandlerPresent(config clientConfig) error {
	return rejectIf(setButNil(config.grpcStatsHandlerSet, config.grpcStatsHandler), "nil gRPC stats handler")
}

func checkStatsHandlerBorrowed(config clientConfig) error {
	return rejectIf(config.grpcStatsHandlerSet && config.borrowedSet, "gRPC stats handler conflicts with borrowed connection")
}

func checkBorrowedAuthentication(config clientConfig) error {
	unauthenticated := !config.uriSet && !config.tokenSet && !config.noAuth
	return rejectIf(config.borrowed != nil && unauthenticated, "borrowed connection requires explicit authentication")
}

func checkUnsupportedURIOptions(_ clientConfig, uri ConnectionString) error {
	if uri.certificatePassword != "" {
		return fmt.Errorf("%w: password-protected certificate files; use an unencrypted PEM file or WithTLS", ErrUnsupported)
	}
	return nil
}

// checkTransportSecurityConflicts keeps URI transport options from being silently
// ignored: an explicit WithTLS policy or a borrowed channel owns transport
// security, and a client certificate needs TLS.
func checkTransportSecurityConflicts(config clientConfig, uri ConnectionString) error {
	hasTLSMaterial := uri.certificatePath != "" || uri.caCertificatePath != ""
	explicitTLS := config.tls != nil && (hasTLSMaterial || uri.disableTLS)
	borrowed := config.borrowed != nil && (hasTLSMaterial || uri.disableTLS || uri.apiKey != "")
	noTLSIdentity := uri.disableTLS && uri.certificatePath != ""
	return rejectIf(explicitTLS || borrowed || noTLSIdentity, "URI TLS, certificate and API key options conflict with WithTLS, a borrowed connection or disableTls")
}

func checkBorrowedEndpoints(config clientConfig, uri ConnectionString) error {
	selectsEndpoints := uri.srv || len(uri.addresses) > 1 || uri.loadBalancer != ""
	return rejectIf(config.borrowed != nil && selectsEndpoints, "borrowed channels own endpoint selection")
}

func checkMessageSizes(config clientConfig, _ ConnectionString) error {
	return rejectIf(messageSizesInvalid(config), "message sizes must be between 1 and 2147483647 bytes")
}

func checkKeepAlive(config clientConfig, uri ConnectionString) error {
	return rejectIf((config.skipKeepAlive || uri.skipKeepAlive) && config.keepAliveTimeoutSet, "SkipKeepAlive conflicts with an explicit keepalive timeout")
}

func checkLifecycle(config clientConfig, _ ConnectionString) error {
	return rejectIf(lifecycleInvalid(config), "invalid lifecycle timeout or retry policy")
}

func checkAuthenticationConflicts(config clientConfig, uri ConnectionString) error {
	noAuthConflict := config.noAuth && (uri.explicitCredentials || uri.apiKey != "" || config.tokenSource != nil)
	tokenConflict := config.tokenSource != nil && (uri.noAuth || uri.explicitCredentials || uri.apiKey != "")
	return rejectIf(noAuthConflict || tokenConflict, "conflicting authentication options")
}

func checkExternalOAuth(config clientConfig, uri ConnectionString) error {
	if config.authority.set && config.tokenEndpoint.set {
		return rejectIf(true, "WithAuthority conflicts with WithTokenEndpoint")
	}
	option, name := config.tokenEndpoint, "WithTokenEndpoint"
	if config.authority.set {
		option, name = config.authority, "WithAuthority"
	}
	if !option.set {
		return nil
	}
	if !connection.ValidExternalOAuthURL(option.url, config.authority.set) {
		return rejectIf(true, name+" requires a valid HTTPS URL")
	}
	if hasBlankScope(option.scopes) {
		return rejectIf(true, name+" does not accept blank scopes")
	}
	return checkExternalOAuthCredentials(config, uri, name)
}

func hasBlankScope(scopes []string) bool {
	for _, scope := range scopes {
		if strings.TrimSpace(scope) == "" {
			return true
		}
	}
	return false
}

func checkExternalOAuthCredentials(config clientConfig, uri ConnectionString, option string) error {
	if config.tokenSet || config.noAuth || uri.noAuth || uri.apiKey != "" {
		return rejectIf(true, option+" conflicts with another authentication mode")
	}
	developmentPair := uri.clientID == developmentClient && uri.secret == developmentSecret
	if !uri.explicitCredentials || developmentPair {
		return rejectIf(true, option+" requires explicit non-development client credentials")
	}
	return rejectIf(uri.disableTLS, option+" requires a secure kernel connection")
}

func sizeOutOfRange(set bool, size int64) bool {
	return set && (size < 1 || size > math.MaxInt32)
}

func messageSizesInvalid(config clientConfig) bool {
	return sizeOutOfRange(config.maxSendMessageSizeSet, int64(config.maxSendMessageSize)) ||
		sizeOutOfRange(config.maxReceiveMessageSizeSet, int64(config.maxReceiveMessageSize))
}

func lifecycleInvalid(config clientConfig) bool {
	policy := config.registrationRetry
	return config.connectTimeout <= 0 || config.keepAliveTimeout <= 0 || retryPolicyInvalid(policy)
}

func retryPolicyInvalid(policy RegistrationRetry) bool {
	return policy.MaxAttempts < 1 || policy.MaxAttempts > 100 || policy.InitialDelay <= 0 || policy.MaximumDelay < policy.InitialDelay || policy.AttemptTimeout <= 0
}
