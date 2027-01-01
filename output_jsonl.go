package trdsql

import (
	"encoding/json"

	"github.com/iancoleman/orderedmap"
)

// JSONLWriter writes result rows as newline-delimited JSON objects.
type JSONLWriter struct {
	writer   *json.Encoder
	outNULL  string
	needNULL bool
}

// NewJSONLWriter returns a JSONLWriter configured with output options.
func NewJSONLWriter(writeOpts *WriteOpts) *JSONLWriter {
	w := &JSONLWriter{}
	w.writer = json.NewEncoder(writeOpts.OutStream)
	w.needNULL = writeOpts.OutNeedNULL
	w.outNULL = writeOpts.OutNULL
	return w
}

// PreWrite does nothing.
func (w *JSONLWriter) PreWrite(columns []string, types []string) error {
	return nil
}

// WriteRow writes one JSONL object.
func (w *JSONLWriter) WriteRow(values []any, columns []string) error {
	const enclosingDepth = 1 // row object
	m := orderedmap.New()
	for i, col := range values {
		m.Set(columns[i], compatibleJSON(col, w.needNULL, w.outNULL, enclosingDepth))
	}
	return w.writer.Encode(m)
}

// PostWrite does nothing.
func (w *JSONLWriter) PostWrite() error {
	return nil
}
