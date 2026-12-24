package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"syscall"
)

// What a client sent and nobody read yet counts for the memory of the pod, and hundreds of
// refused requests with large bodies pass its limit that way. So the API reads every body to its
// end and lets a connection hold little of it.
const (
	receiveBuffer = 64 << 10 // Linux doubles it; the default grows to megabytes
	maxDrain      = 2 << 20  // the largest body the API takes
)

// smallBuffers is a listener whose connections have the small receive buffer.
func smallBuffers(ctx context.Context, addr string) (net.Listener, error) {
	config := net.ListenConfig{Control: func(_, _ string, c syscall.RawConn) (err error) {
		return errors.Join(c.Control(func(fd uintptr) {
			err = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, receiveBuffer)
		}), err)
	}}
	return config.Listen(ctx, "tcp", addr)
}

// drained reads what next left of a body before the answer goes out, so that no refusal closes
// a connection with a body on the way. The read timeout of the server ends a slow one.
func drained(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength == 0 {
			next.ServeHTTP(w, r)
			return
		}
		body := r.Body
		answer := &afterBody{ResponseWriter: w, drain: sync.OnceFunc(func() {
			_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrain))
		})}
		next.ServeHTTP(answer, r)
		answer.drain()
	})
}

// afterBody drains before the first byte of the answer: later a client that waits for 100
// Continue can no longer be read.
type afterBody struct {
	http.ResponseWriter
	drain func()
}

func (a *afterBody) WriteHeader(code int) {
	a.drain()
	a.ResponseWriter.WriteHeader(code)
}

func (a *afterBody) Write(p []byte) (int, error) {
	a.drain()
	return a.ResponseWriter.Write(p)
}

// Unwrap is for http.ResponseController.
func (a *afterBody) Unwrap() http.ResponseWriter { return a.ResponseWriter }
