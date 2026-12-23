package transcript

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

// maxMarkerLine is the longest line ReadMarkers reads: the agent writes the transcript, and a
// line costs its reader a few times its size. It fits several joined messages of the largest
// size, escaped.
const maxMarkerLine = 8 << 20

// ReadMarkers calls found with the id of every marker in the prompts of the main conversation
// of a transcript. Longer lines than maxMarkerLine are skipped.
func ReadMarkers(in io.Reader, found func(id string)) error {
	lines := bufio.NewReader(in)
	var line []byte
	long := false
	for {
		part, err := lines.ReadSlice('\n')
		if long = long || len(line)+len(part) > maxMarkerLine; !long {
			// Once: growing step by step would leave as much behind again.
			if len(line)+len(part) > cap(line) && cap(line) >= maxMarkerLine/8 {
				line = append(make([]byte, 0, maxMarkerLine), line...)
			}
			line = append(line, part...)
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if !long && bytes.Contains(line, []byte("aaso")) {
			lineMarkers(line, found)
		}
		line, long = line[:0], false
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// inPlace is a JSON value left where it is in the line, not copied.
type inPlace []byte

// UnmarshalJSON keeps a part of the line, which outlives the value.
func (v *inPlace) UnmarshalJSON(b []byte) error {
	*v = b
	return nil
}

// lineMarkers decodes only what ParseLine takes prompts from: maps of a hostile line would
// take many times its size.
func lineMarkers(line []byte, found func(id string)) {
	var rec struct {
		Type             string `json:"type"`
		IsSidechain      any    `json:"isSidechain"`
		IsMeta           any    `json:"isMeta"`
		IsCompactSummary any    `json:"isCompactSummary"`
		Attachment       struct {
			Type   string  `json:"type"`
			Prompt inPlace `json:"prompt"`
		} `json:"attachment"`
		Message struct {
			Content inPlace `json:"content"`
		} `json:"message"`
	}
	var mismatch *json.UnmarshalTypeError
	if err := json.Unmarshal(line, &rec); err != nil && !errors.As(err, &mismatch) {
		return
	}
	switch {
	case rec.IsSidechain == true:
	case rec.Type == "attachment" && rec.Attachment.Type == "queued_command":
		textMarkers(rec.Attachment.Prompt, found)
	case rec.Type != "user" || rec.IsMeta == true || rec.IsCompactSummary == true:
	case len(rec.Message.Content) > 0 && rec.Message.Content[0] == '[':
		// An array, not a slice: elements past it are skipped, and none is copied.
		var blocks [1024]struct {
			Type any     `json:"type"`
			Text inPlace `json:"text"`
		}
		if err := json.Unmarshal(rec.Message.Content, &blocks); err != nil && !errors.As(err, &mismatch) {
			return
		}
		for _, b := range blocks {
			if b.Type == "text" {
				textMarkers(b.Text, found)
			}
		}
	default:
		textMarkers(rec.Message.Content, found)
	}
}

// textMarkers reads the markers of one prompt, a JSON string.
func textMarkers(raw inPlace, found func(id string)) {
	var text string
	if json.Unmarshal(raw, &text) != nil || strings.HasPrefix(text, InterruptPrefix) {
		return
	}
	for m := marker.FindStringSubmatchIndex(text); m != nil; m = marker.FindStringSubmatchIndex(text) {
		found(strings.Clone(text[m[4]:m[5]]))
		text = text[m[1]:]
	}
}
