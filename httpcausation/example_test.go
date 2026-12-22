// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package httpcausation_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"

	"github.com/cratis/chronicle.go/httpcausation"
	"github.com/cratis/chronicle.go/metadata"
)

func ExampleMiddleware() {
	mux := http.NewServeMux()
	handler := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		cause := metadata.CausationChain(r.Context())[0]
		fmt.Println(cause.Type)
		fmt.Println(cause.Properties)
	})
	mux.Handle("POST /customers/{email}", httpcausation.Middleware(handler))

	request := httptest.NewRequest(http.MethodPost, "/customers/sample@example.com", nil)
	mux.ServeHTTP(httptest.NewRecorder(), request)

	// Output:
	// ASP.NET Request
	// map[method:POST routeTemplate:/customers/{email}]
}
