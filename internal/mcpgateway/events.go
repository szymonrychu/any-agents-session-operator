package mcpgateway

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strconv"
)

// maxField bounds the event, id and retry values of an event.
const maxField = 8 << 10

// event is one server-sent event. data is valid only until the handler returns.
type event struct {
	comment         bool
	name, id, retry string
	data            []byte
	hasData, hasID  bool
}

// hooks follow the events of a stream as they arrive.
type hooks struct {
	begin func()       // an event has begun
	large func() error // it passed smallEvent
	end   func()       // it is complete
	done  func()       // it is handled
}

// readEvents calls fn for each event of an event stream. Lines end with CR, LF or both, as the
// client may read them, so no field written from an event can hold a line of its own. The data of
// an event is gathered in one buffer; an unfinished event at the end is dropped, as the client
// does.
func readEvents(r io.Reader, h hooks, fn func(event) error) error {
	in := bufio.NewReaderSize(r, 32<<10)
	var (
		e            event
		data         []byte
		field        []byte // the name of the field of the line, then nothing
		value        []byte // of a field that is not data
		size         int    // of the event
		named, large bool   // the name of the line's field is complete
		afterCR      bool
		started      bool
	)
	begin := func() {
		if !started {
			started = true
			h.begin()
		}
	}
	grow := func(part []byte, raw int) error {
		if size += raw; size > maxEvent {
			return errAnswer
		}
		if !large && size > smallEvent {
			large = true
			h.end()
			if err := h.large(); err != nil {
				return err
			}
			h.begin()
			data = append(make([]byte, 0, maxEvent), data...)
		}
		return nil
	}
	// put adds part of the value of the current line.
	put := func(part []byte) error {
		switch string(field) {
		case "data":
			data = append(data, part...)
		case "event", "id", "retry":
			if len(value)+len(part) > maxField {
				return errAnswer
			}
			value = append(value, part...)
		}
		return nil
	}
	// name ends the field name of the current line.
	name := func() {
		named = true
	}
	space := false // a space right after the colon is not part of the value
	// A byte order mark may start the stream.
	bom := []byte("\ufeff")
	if start, err := in.Peek(1); err == nil && start[0] == bom[0] {
		if start, err = in.Peek(len(bom)); err == nil && bytes.Equal(start, bom) {
			if _, err := in.Discard(len(bom)); err != nil {
				return err
			}
		}
	}
	for {
		if _, err := in.Peek(1); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		chunk, err := in.Peek(in.Buffered())
		if err != nil {
			return err
		}
		if afterCR {
			afterCR = false
			if chunk[0] == '\n' {
				if _, err := in.Discard(1); err != nil {
					return err
				}
				continue
			}
		}
		end := bytes.IndexAny(chunk, "\r\n")
		part := chunk
		if end >= 0 {
			part = chunk[:end]
		}
		taken := len(part)
		comment := !named && len(field) == 0 && len(part) > 0 && part[0] == ':' || named && len(field) == 0
		if !named {
			colon := bytes.IndexByte(part, ':')
			head := part
			if colon >= 0 {
				head = part[:colon]
			}
			// Names that are longer than any known field stay unknown.
			if room := 16 - len(field); room > 0 {
				field = append(field, head[:min(room, len(head))]...)
			}
			// The event begins with the name, before any of it counts.
			if len(field) > 0 {
				begin()
			}
			if colon >= 0 {
				name()
				part, space = part[colon+1:], true
			} else {
				part = nil
			}
		}
		if len(part) > 0 && space {
			space = false
			part = bytes.TrimPrefix(part, []byte(" "))
		}
		if !comment {
			if err := grow(part, taken); err != nil {
				return err
			}
			if err := put(part); err != nil {
				return err
			}
		}
		if end >= 0 {
			afterCR = chunk[end] == '\r'
			taken++
		}
		if _, err := in.Discard(taken); err != nil {
			return err
		}
		if end < 0 {
			continue
		}
		if !named {
			name()
		}
		switch {
		case len(field) == 0 && comment:
			if err := fn(event{comment: true}); err != nil {
				return err
			}
		case len(field) == 0: // a blank line ends the event
			if started {
				h.end()
				e.data = bytes.TrimSuffix(data, []byte("\n"))
				if e.hasData || e.hasID || e.retry != "" {
					if err := fn(e); err != nil {
						return err
					}
				}
				h.done()
			}
			e, data, size, large, started = event{}, data[:0], 0, false, false
			if cap(data) > smallEvent {
				data = nil
			}
		default:
			switch string(field) {
			case "data":
				if err := grow(nil, 1); err != nil {
					return err
				}
				data, e.hasData = append(data, '\n'), true
			case "event":
				e.name = string(value)
			case "id":
				e.id, e.hasID = string(value), true
			case "retry":
				if _, err := strconv.ParseUint(string(value), 10, 32); err == nil {
					e.retry = string(value)
				}
			}
		}
		field, value, named, space = field[:0], value[:0], false, false
	}
}

// writeTo writes the event as the gateway sends it.
func (e event) writeTo(w io.Writer) error {
	if e.comment {
		_, err := io.WriteString(w, ":\n\n")
		return err
	}
	head := ""
	if e.name != "" {
		head += "event: " + e.name + "\n"
	}
	if e.hasID {
		head += "id: " + e.id + "\n"
	}
	if e.retry != "" {
		head += "retry: " + e.retry + "\n"
	}
	if e.hasData {
		head += "data: "
	}
	if _, err := io.WriteString(w, head); err != nil {
		return err
	}
	end := "\n"
	if e.hasData {
		if _, err := w.Write(e.data); err != nil {
			return err
		}
		end = "\n\n"
	}
	_, err := io.WriteString(w, end)
	return err
}
