package wrapper

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
)

// Why an uploaded transcript was trimmed.
const (
	reasonCutLine        = "cut_line"
	reasonNoConversation = "no_conversation"
)

// wholeLines is the length of f up to its last newline. It looks no further back than a
// transcript may be long: the agent can make the file as large as it likes.
func wholeLines(f *os.File) (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	buf := make([]byte, 64<<10)
	first := max(0, st.Size()-maxTranscript)
	for end := st.Size(); end > first; {
		n := min(end-first, int64(len(buf)))
		if _, err := f.ReadAt(buf[:n], end-n); err != nil {
			return 0, err
		}
		if i := bytes.LastIndexByte(buf[:n], '\n'); i >= 0 {
			return end - n + int64(i) + 1, nil
		}
		end -= n
	}
	if first > 0 {
		return 0, errors.New("no end of a line in the transcript")
	}
	return 0, nil
}

// trimTranscript cuts an unfinished last line off the upload at path. Claude 2.1.357 resumes
// every prefix of whole lines that holds a user or assistant record, and none without one, so
// such a file is cut altogether (reasonNoConversation). cut is the number of bytes left out.
func trimTranscript(path string) (reason string, cut int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = f.Close() }()
	var size, whole int64
	conversation := false
	for lines := bufio.NewReader(f); ; {
		line, err := lines.ReadBytes('\n')
		size += int64(len(line))
		if err == nil {
			whole = size
			var record struct {
				Type      string `json:"type"`
				Sidechain bool   `json:"isSidechain"`
			}
			if json.Unmarshal(line, &record) == nil && !record.Sidechain {
				conversation = conversation || record.Type == "user" || record.Type == "assistant"
			}
			continue
		}
		if !errors.Is(err, io.EOF) {
			return "", 0, err
		}
		break
	}
	switch {
	case !conversation:
		return reasonNoConversation, size, nil
	case whole < size:
		return reasonCutLine, size - whole, os.Truncate(path, whole)
	}
	return "", 0, nil
}
