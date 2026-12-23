package transcript

// The agent can write every file read here and is treated as hostile: nothing below follows a
// link, waits on a pipe or holds memory that grows with a file's size.

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"

	"golang.org/x/sys/unix"

	"github.com/szymonrychu/any-agents-session-operator/internal/redact"
)

const (
	blockBytes = 4 << 20
	// passBytes bounds what one poll reads, apart from the end of the line it is in.
	passBytes = 32 << 20
	// outputWindow is how much of a tool's output file is read, outputMargin how much of the
	// masked text is dropped when the file is longer: a secret cut by the window stays unmasked.
	outputWindow = 1 << 20
	outputMargin = 64 << 10

	openFlags = unix.O_RDONLY | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_NOCTTY | unix.O_CLOEXEC
)

var outputName = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// openDir opens dir. Its last below+1 components must be real directories, no links.
// (os.Root is not used: opening one blocks when the path is a pipe.)
func openDir(dir string, below int) (*os.File, error) {
	anchor, names := filepath.Clean(dir), make([]string, below)
	for i := below - 1; i >= 0; i-- {
		anchor, names[i] = filepath.Dir(anchor), filepath.Base(anchor)
	}
	fd, err := unix.Open(anchor, openFlags|unix.O_DIRECTORY, 0)
	for _, name := range names {
		if err != nil {
			break
		}
		parent := fd
		fd, err = unix.Openat(parent, name, openFlags|unix.O_DIRECTORY, 0)
		_ = unix.Close(parent)
	}
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: dir, Err: err}
	}
	return os.NewFile(uintptr(fd), dir), nil
}

// openIn opens the regular file name of an open directory.
func openIn(dir *os.File, name string) (*os.File, fs.FileInfo, error) {
	path := filepath.Join(dir.Name(), name)
	fd, err := unix.Openat(int(dir.Fd()), name, openFlags, 0)
	if err != nil {
		return nil, nil, &fs.PathError{Op: "open", Path: path, Err: err}
	}
	f := os.NewFile(uintptr(fd), path)
	st, err := f.Stat()
	if err == nil && !st.Mode().IsRegular() {
		err = &fs.PathError{Op: "open", Path: path, Err: errors.New("not a regular file")}
	}
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	return f, st, nil
}

// ReadOutput returns the redacted output a tool_result names, at most redact.MaxText of it, and
// the file's size. The agent can write the record, so path is only a hint: it must name a file
// directly in <sessionDir>/tool-results.
func ReadOutput(sessionDir, path string, r *redact.Redactor) (text string, size int64, err error) {
	results := filepath.Join(sessionDir, "tool-results")
	name := filepath.Base(path)
	if filepath.Dir(path) != results || !outputName.MatchString(name) || name == "." || name == ".." {
		return "", 0, errors.New("transcript: not a tool result file")
	}
	dir, err := openDir(results, 3)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = dir.Close() }()
	f, st, err := openIn(dir, name)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, outputWindow+1))
	if err != nil {
		return "", 0, err
	}
	longer := len(data) > outputWindow
	text = r.Redact(string(data[:min(len(data), outputWindow)]))
	if longer {
		text = text[:max(0, len(text)-outputMargin)]
	}
	text, _ = redact.Cut(text)
	return text, st.Size(), nil
}

// cursor is how far a growing file has been read. No partial line is kept in memory: offset
// stays at its start and it is read again.
type cursor struct {
	file       fs.FileInfo
	offset     int64
	seen       int64 // size up to which there is nothing more to read
	discarding bool  // inside a line above the limit
}

// read calls line for every complete line appended since the last call, until budget is used up.
// A replaced or truncated file is read from its start.
func (c *cursor) read(f *os.File, st fs.FileInfo, maxLine int, budget *int64, line func([]byte)) {
	size := st.Size()
	if c.file != nil && (!os.SameFile(c.file, st) || size < c.offset) {
		slog.Info("transcript rotated or truncated, rereading", "path", f.Name())
		*c = cursor{}
	}
	c.file = st
	if size == c.seen || size <= c.offset {
		return
	}
	buf := make([]byte, min(blockBytes, size-c.offset))
	var partial []byte
	pos := c.offset
	for pos < size && (*budget > 0 || len(partial) > 0) {
		n, _ := f.ReadAt(buf[:min(int64(len(buf)), size-pos)], pos)
		if n == 0 {
			break
		}
		chunk := buf[:n]
		pos += int64(n)
		*budget -= int64(n)
		for {
			i := bytes.IndexByte(chunk, '\n')
			if i < 0 {
				break
			}
			piece := chunk[:i]
			chunk = chunk[i+1:]
			switch {
			case c.discarding:
				c.discarding = false // the oversized line ends here
			case len(partial)+len(piece) > maxLine:
				slog.Warn("discarding oversized transcript line", "path", f.Name())
			default:
				if len(partial) > 0 {
					piece = append(partial, piece...)
				}
				if len(bytes.TrimSpace(piece)) > 0 {
					line(piece)
				}
			}
			partial = partial[:0]
			c.offset = pos - int64(len(chunk))
		}
		switch {
		case c.discarding:
		case len(partial)+len(chunk) > maxLine:
			slog.Warn("discarding oversized transcript line", "path", f.Name())
			c.discarding, partial = true, nil
		default:
			partial = append(partial, chunk...)
		}
		if c.discarding {
			c.offset = pos
		}
	}
	if pos >= size {
		c.seen = size
	}
}
