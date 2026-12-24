package webhook

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
)

var errNotJSON = errors.New("the body is not JSON")

// ParseBody reads one JSON value. Whole numbers become int64, else uint64, else float64, so
// that a filter can compare them and a prompt prints them whole.
func ParseBody(raw []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, errNotJSON
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, errNotJSON
	}
	return numbers(v)
}

func numbers(v any) (any, error) {
	var err error
	switch t := v.(type) {
	case json.Number:
		if i, err := strconv.ParseInt(string(t), 10, 64); err == nil {
			return i, nil
		}
		if u, err := strconv.ParseUint(string(t), 10, 64); err == nil {
			return u, nil
		}
		f, err := t.Float64()
		if err != nil {
			return nil, errNotJSON
		}
		return f, nil
	case map[string]any:
		for k, e := range t {
			if t[k], err = numbers(e); err != nil {
				return nil, err
			}
		}
	case []any:
		for i, e := range t {
			if t[i], err = numbers(e); err != nil {
				return nil, err
			}
		}
	}
	return v, nil
}
