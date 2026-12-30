// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package captures

import "strings"

// Source is an immutable, redacted source declaration. Zero is invalid. Copies
// are safe for concurrent use. JSON import/export fails with ErrUnsupported.
type Source struct {
	kind, name, route, poll string
	authorization           SourceAuthorization
	invalidAuthorization    bool
	// response, paging and pages are API settings: where the list is, how the next page is found and how many to follow.
	response, paging string
	pages            int
	invalidAPI       bool
}

// API refers to an external HTTP service by name. Poll uses kernel units s/m/h/d;
// an empty interval or route is preserved for server validation, like C#.
func API(service, route, poll string) Source {
	return Source{kind: "api", name: service, route: route, poll: poll}
}

// SelectFromResponse names the dot-separated path to the list (or a single instance) in each HTTP response of an API
// source that wraps it in an envelope, such as "data.items". Without it the response itself is the list. It is
// rendered as `response <path>`. A blank or malformed path, or use on a source that is not an API source, fails Build.
func (s Source) SelectFromResponse(path string) Source {
	if !noSpace(path) {
		s.invalidAPI = true
		return s
	}
	s.response = path
	return s
}

// PagedByNextURL follows the next page's URL found at a dot-separated path in each response, absolute on the
// service's origin or relative to it: `paging url <path>`. The last paging choice wins.
func (s Source) PagedByNextURL(path string) Source {
	if !noSpace(path) {
		s.invalidAPI = true
		return s
	}
	s.paging = "url " + path
	return s
}

// PagedByNextToken follows a next-page token found at a dot-separated path, sent as the named query parameter:
// `paging token <path> as <parameter>`. The last paging choice wins.
func (s Source) PagedByNextToken(path, parameter string) Source {
	if !noSpace(path) || !noSpace(parameter) {
		s.invalidAPI = true
		return s
	}
	s.paging = "token " + path + " as " + parameter
	return s
}

// PagedByLinkHeader follows the rel="next" target of the Link response header: `paging link`. The last paging
// choice wins.
func (s Source) PagedByLinkHeader() Source {
	s.paging = "link"
	return s
}

// MaxPages follows at most pages pages: `pages <n>`. The kernel's Captures:MaximumPages is the upper bound, and
// reaching the limit with pages remaining fails the poll instead of reading a truncated list. It needs a paging
// choice, and pages must be positive; otherwise Build fails.
func (s Source) MaxPages(pages int) Source {
	if pages < 1 {
		s.invalidAPI = true
		return s
	}
	s.pages = pages
	return s
}

func noSpace(value string) bool {
	return line(value) && !strings.ContainsAny(value, " \t")
}

// Webhook declares an inbound path and optional authorization. Nil options,
// blank credential values and multiple authorization options fail at Build.
// Authorization is never embedded in CDL; Validate/Save refuse authorized
// definitions with ErrUnsupported. The pinned kernel cannot run webhook sources.
func Webhook(path string, options ...WebhookOption) Source {
	var configuration webhookConfiguration
	for _, option := range options {
		if option == nil {
			configuration.invalid = true
			continue
		}
		option(&configuration)
	}
	return Source{kind: "webhook", name: path, authorization: configuration.authorization, invalidAuthorization: configuration.invalid}
}

// MessageTopic declares a topic. The pinned kernel cannot run message sources.
func MessageTopic(topic string) Source { return Source{kind: "message", name: topic} }

// Authorization returns an immutable value and whether authorization was
// supplied, not whether the source is valid. Blank values or multiple options
// are rejected by Build. No options (including the zero source) means absent,
// not an explicitly supplied None.
func (s Source) Authorization() (SourceAuthorization, bool) {
	return s.authorization, s.authorization.kind != ""
}

// Authorization returns an immutable value and whether authorization was
// supplied on the source. The zero definition has no authorization.
func (d Definition) Authorization() (SourceAuthorization, bool) {
	return d.authorization, d.authorization.kind != ""
}

func (s Source) hasAPISettings() bool {
	return s.invalidAPI || s.response != "" || s.paging != "" || s.pages != 0
}
