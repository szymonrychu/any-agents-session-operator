package mcpgateway

import (
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

// The events are the same however the bytes of a stream arrive.
func TestEventsByteByByte(t *testing.T) {
	stream := "\ufeff: hi\r\nevent: message\rid:1\ndata: a\rdata:  b\r\ndata\ndata:\r\n\r\nretry: 5\n\nunknown-long-field-name: x\ndatax: y\n: beat\n\ndata: cut off"
	read := func(r io.Reader) []string {
		var out []string
		nothing := func() {}
		h := hooks{begin: nothing, end: nothing, done: nothing, large: func() error { return nil }}
		if err := readEvents(r, h, func(e event) error {
			out = append(out, fmt.Sprintf("%v %q %q %q %q", e.comment, e.name, e.id, e.retry, e.data))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	want := []string{`true "" "" "" ""`, `false "message" "1" "" "a\n b\n\n"`, `false "" "" "5" ""`, `true "" "" "" ""`}
	for name, r := range map[string]io.Reader{"whole": strings.NewReader(stream), "bytes": iotest.OneByteReader(strings.NewReader(stream))} {
		if got := read(r); !slices.Equal(got, want) {
			t.Errorf("%s: %q", name, got)
		}
	}
}
