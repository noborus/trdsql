package trdsql

import (
	"bytes"
	"testing"
)

func TestYAMLWriter_keepsTextValues(t *testing.T) {
	columns := []string{"zip", "note", "empty", "id", "obj"}
	values := []any{"01234", "a: b", "", "1", `{"x":1}`}
	var output bytes.Buffer
	writer := NewYAMLWriter(&WriteOpts{OutStream: &output})
	if err := writer.PreWrite(columns, nil); err != nil {
		t.Fatal(err)
	}
	if err := writer.WriteRow(values, columns); err != nil {
		t.Fatal(err)
	}
	if err := writer.PostWrite(); err != nil {
		t.Fatal(err)
	}
	want := "- zip: \"01234\"\n  note: \"a: b\"\n  empty: \"\"\n  id: 1\n  obj:\n    x: 1\n"
	if got := output.String(); got != want {
		t.Errorf("output = %q, want %q", got, want)
	}
}
