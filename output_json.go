package trdsql

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"unicode/utf8"

	"github.com/iancoleman/orderedmap"
)

// JSONWriter writes result rows as a JSON array of objects.
type JSONWriter struct {
	writer   *json.Encoder
	outNULL  string
	results  []*orderedmap.OrderedMap
	needNULL bool
}

// NewJSONWriter returns a JSONWriter configured with output options.
func NewJSONWriter(writeOpts *WriteOpts) *JSONWriter {
	w := &JSONWriter{}
	w.writer = json.NewEncoder(writeOpts.OutStream)
	w.writer.SetIndent("", "  ")
	w.needNULL = writeOpts.OutNeedNULL
	w.outNULL = writeOpts.OutNULL
	return w
}

// PreWrite initializes buffers for output.
func (w *JSONWriter) PreWrite(columns []string, types []string) error {
	w.results = make([]*orderedmap.OrderedMap, 0)
	return nil
}

// WriteRow appends one row to the output buffer.
func (w *JSONWriter) WriteRow(values []any, columns []string) error {
	const enclosingDepth = 2 // result array and row object
	m := orderedmap.New()
	for i, col := range values {
		value := compatibleJSON(col, w.needNULL, w.outNULL, enclosingDepth)
		raw, structured := value.(json.RawMessage)
		_, borrowed := col.([]byte)
		if structured && borrowed {
			// Buffered rows must outlive the caller's byte slice.
			value = json.RawMessage(bytes.Clone(raw))
		}
		m.Set(columns[i], value)
	}
	w.results = append(w.results, m)
	return nil
}

// compatibleJSON converts the value to a JSON-compatible value.
func compatibleJSON(v any, needNULL bool, outNULL string, enclosingDepth int) any {
	switch t := v.(type) {
	case []byte:
		if !utf8.Valid(t) {
			return "\\x" + hex.EncodeToString(t)
		}
		if isJSON(t, enclosingDepth) {
			return json.RawMessage(t)
		}
		return string(t)
	case string:
		if isJSON([]byte(t), enclosingDepth) && utf8.ValidString(t) {
			return json.RawMessage(t)
		}
		return v
	case nil:
		if needNULL {
			return outNULL
		}
		return nil
	default:
		return v
	}
}

// isJSON reports whether s is a JSON array or object that fits within the enclosing depth.
func isJSON(s []byte, enclosingDepth int) bool {
	s = bytes.TrimLeft(s, " \t\r\n")
	if len(s) == 0 || (s[0] != '[' && s[0] != '{') {
		return false
	}
	if !json.Valid(s) {
		return false
	}

	// Each nesting level requires an opening delimiter and a closing one.
	// Counting opening delimiters gives a tighter bound for large values.
	const maxNestingDepth = 10000 // encoding/json scanner limit
	availableDepth := maxNestingDepth - enclosingDepth
	if len(s)/2 <= availableDepth {
		return true
	}
	if bytes.Count(s, []byte{'['})+bytes.Count(s, []byte{'{'}) <= availableDepth {
		return true
	}

	wrapped := make([]byte, len(s)+2*enclosingDepth)
	copy(wrapped[enclosingDepth:], s)
	for i := range enclosingDepth {
		wrapped[i] = '['
		wrapped[len(wrapped)-1-i] = ']'
	}
	return json.Valid(wrapped)
}

// PostWrite writes buffered rows as JSON.
func (w *JSONWriter) PostWrite() error {
	return w.writer.Encode(w.results)
}
