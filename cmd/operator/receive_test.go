package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type counted struct {
	io.ReadCloser
	n int
}

func (c *counted) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.n += n
	return n, err
}

// A refused request is read to its end: a connection closed with a body on the way keeps that
// body in memory for a while, and refusals come faster than it goes.
func TestARefusedBodyIsRead(t *testing.T) {
	refusing := drained(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	read := make(chan int, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := &counted{ReadCloser: r.Body}
		r.Body = body
		refusing.ServeHTTP(w, r)
		read <- body.n
	}))
	defer srv.Close()
	body := strings.Repeat("a", 1<<20)
	// Sent at once, and by a client that waits for 100 Continue.
	for _, waits := range []bool{false, true} {
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", srv.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		if err := conn.SetDeadline(time.Now().Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		head, rest := fmt.Sprintf("POST / HTTP/1.1\r\nHost: api\r\nContent-Length: %d\r\n", len(body)), body
		if waits {
			head += "Expect: 100-continue\r\n\r\n"
		} else {
			head, rest = head+"\r\n"+body, ""
		}
		go func() { _, _ = io.WriteString(conn, head) }()
		answers := bufio.NewReader(conn)
		res, err := http.ReadResponse(answers, nil)
		if err == nil && waits && res.StatusCode == http.StatusContinue {
			go func() { _, _ = io.WriteString(conn, rest) }()
			res, err = http.ReadResponse(answers, nil)
		}
		if err != nil || res.StatusCode != http.StatusUnauthorized {
			t.Fatalf("waits %v: %v %v", waits, res, err)
		}
		if got := <-read; got != len(body) {
			t.Errorf("waits %v: %d bytes read of %d", waits, got, len(body))
		}
	}
}
