// Command fakeanthropic stands in for both ends of a login in the test of the proxy.
//
// "serve <cert> <key>" answers every request on 443 with TLS and on 4000 without with its path
// and headers. "send [path]" does with its environment what Claude Code does: it posts to the
// Messages API with the login variable, through the proxy, and prints status and body.
package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
)

func main() {
	switch {
	case len(os.Args) == 4 && os.Args[1] == "serve":
		serve(os.Args[2], os.Args[3])
	case os.Args[1] == "send":
		path := "/v1/messages?beta=true"
		if len(os.Args) > 2 {
			path = os.Args[2]
		}
		send(path)
	default:
		log.Fatal("serve <cert> <key> | send [path]")
	}
}

func serve(cert, key string) {
	echo := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"path": r.URL.Path, "headers": r.Header})
	})
	secure, err := net.Listen("tcp", ":443")
	if err != nil {
		log.Fatal(err)
	}
	plain, err := net.Listen("tcp", ":4000")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("listening")
	go func() { log.Fatal(http.Serve(plain, echo)) }()
	log.Fatal(http.ServeTLS(secure, echo, cert, key))
}

// send leaves the proxy and the CA to Go, which reads HTTPS_PROXY, HTTP_PROXY and
// SSL_CERT_FILE itself.
func send(path string) {
	base := cmp.Or(os.Getenv("ANTHROPIC_BASE_URL"), "https://api.anthropic.com")
	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(base, "/")+path, strings.NewReader("{}"))
	if err != nil {
		log.Fatal(err)
	}
	for _, v := range []struct{ variable, header, prefix string }{
		{"CLAUDE_CODE_OAUTH_TOKEN", "Authorization", "Bearer "},
		{"ANTHROPIC_AUTH_TOKEN", "Authorization", "Bearer "},
		{"ANTHROPIC_API_KEY", "x-api-key", ""},
	} {
		if value := os.Getenv(v.variable); value != "" {
			req.Header.Add(v.header, v.prefix+value)
		}
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	fmt.Println(res.StatusCode)
	if _, err := io.Copy(os.Stdout, res.Body); err != nil {
		log.Fatal(err)
	}
}
