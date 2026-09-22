// Package middleware composes the gateway's request pipeline: request
// correlation, panic recovery, secure headers, asynchronous access
// logging, tenant authentication and distributed rate limiting.
//
// Middleware is plain func(http.Handler) http.Handler, with no framework
// types, so it chains with chi's router and with stdlib handlers alike.
package middleware

import "net/http"

// Middleware wraps a handler with pre/post processing.
type Middleware func(http.Handler) http.Handler

// Chain applies middlewares in order: the first middleware in the
// variadic list is the outermost (runs first on the request, last on the
// response).
func Chain(h http.Handler, mws ...Middleware) http.Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}
