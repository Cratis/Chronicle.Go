// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package httpcausation records the HTTP request that caused an append. It is a
// separate package so that clients without an HTTP server do not import it.
package httpcausation

import (
	"net/http"
	"strings"
	"time"

	"github.com/cratis/chronicle.go/metadata"
)

// Middleware returns a handler that adds one causation to the request context,
// after any causation already there, and then calls next. Appends that use the
// request's context, or one derived from it, store that causation unless a
// causation provider replaces the context chain.
//
// The causation has type "ASP.NET Request", the name Chronicle clients share for
// HTTP requests. It holds the request method and, when the request has already
// been matched to a pattern containing a path, that path template as
// "routeTemplate". It never stores the actual request path, route values, query,
// host, headers, client address or user as request properties.
//
// An http.ServeMux sets the pattern before it calls a registered handler, so wrap
// the registered handler once, not the mux, to record the template. Requests to
// /.cratis or below it pass through unchanged, ignoring case.
//
// The ResponseWriter is passed to next unchanged. The next handler must not be nil.
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isCratisPath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		cause := metadata.Causation{
			Occurred:   time.Now().UTC(),
			Type:       "ASP.NET Request",
			Properties: map[string]string{"method": r.Method},
		}
		if template := routeTemplate(r.Pattern); template != "" {
			cause.Properties["routeTemplate"] = template
		}
		ctx := metadata.WithCausation(r.Context(), cause)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func routeTemplate(pattern string) string {
	if pathStart := strings.IndexByte(pattern, '/'); pathStart >= 0 {
		return pattern[pathStart:]
	}
	return ""
}

func isCratisPath(path string) bool {
	rest, ok := strings.CutPrefix(path, "/")
	if !ok {
		return false
	}
	firstSegment, _, _ := strings.Cut(rest, "/")
	return strings.EqualFold(firstSegment, ".cratis")
}
