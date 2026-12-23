package wrapper

import (
	"archive/tar"
	"compress/gzip"
	"io"
	"log/slog"
	"net/http"
	"path"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

// The bounds of the subagent archive, before packing.
const (
	maxSubagentBytes = 256 << 20
	maxSubagentFiles = 2000
)

// getSubagents streams the files of this run's subagents as a gzipped tar of
// <claude session id>/agent-<id>.jsonl and .meta.json. A file that does not fit is left out.
func (r *Runtime) getSubagents(w http.ResponseWriter, _ *http.Request) {
	r.mu.Lock()
	sess := r.sess
	r.mu.Unlock()
	var zip *gzip.Writer
	var out *tar.Writer
	var size int64
	files := 0
	var err error
	if sess != nil {
		deadline := http.NewResponseController(w)
		err = transcript.WalkSubagentFiles(sess.SubagentDirs(), func(f transcript.SubagentFile, data io.Reader) error {
			if files >= maxSubagentFiles || size+f.Size > maxSubagentBytes {
				return nil
			}
			files, size = files+1, size+f.Size
			if out == nil {
				w.Header().Set("Content-Type", "application/gzip")
				zip = gzip.NewWriter(w)
				out = tar.NewWriter(zip)
			}
			_ = deadline.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := out.WriteHeader(&tar.Header{Name: path.Join(f.Session, f.Name), Mode: 0o600, Size: f.Size, ModTime: f.Time}); err != nil {
				return err
			}
			n, err := io.Copy(out, data)
			if err == nil && n < f.Size { // it shrank while it was read
				_, err = io.CopyN(out, zeros{}, f.Size-n)
			}
			return err
		})
	}
	if out == nil {
		fail(w, http.StatusNotFound, "no_subagents")
		return
	}
	if err == nil {
		if err = out.Close(); err == nil {
			err = zip.Close()
		}
	}
	if err != nil {
		slog.Warn("sending the subagent files failed", "err", err)
		panic(http.ErrAbortHandler) // the caller must not take a part for the whole
	}
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}
