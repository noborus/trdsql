package trdsql

import (
	"strings"
	"testing"
)

// A UTF-8 byte order mark on the first line of a file must not become part of
// the first column name, otherwise the documented way of naming a column by
// its header (SELECT "Service Type" FROM data.csv) cannot find it.
func TestCSVReaderIgnoresUTF8BOM(t *testing.T) {
	const bom = "\xef\xbb\xbf"

	t.Run("header", func(t *testing.T) {
		r, err := NewCSVReader(strings.NewReader(bom+"Service Type,Code\nConstruction,1\n"),
			NewReadOpts(InHeader(true)))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		names, _ := r.Names()
		if len(names) != 2 || names[0] != "Service Type" || names[1] != "Code" {
			t.Errorf("names = %q, want [Service Type Code]", names)
		}
	})

	t.Run("no header", func(t *testing.T) {
		r, err := NewCSVReader(strings.NewReader(bom+"Construction,1\n"), NewReadOpts())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		rows := r.PreReadRow()
		if len(rows) != 1 {
			t.Fatalf("pre-read %d rows, want 1", len(rows))
		}
		if rows[0][0] != "Construction" {
			t.Errorf("first value = %q, want %q", rows[0][0], "Construction")
		}
	})

	t.Run("bom only at start", func(t *testing.T) {
		r, err := NewCSVReader(strings.NewReader("Name,Code\n"+bom+"Weird,2\n"),
			NewReadOpts(InHeader(true)))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		names, _ := r.Names()
		if names[0] != "Name" {
			t.Errorf("names = %q, want first name %q", names, "Name")
		}
		row, err := r.ReadRow(make([]any, 2))
		if err != nil {
			t.Fatalf("unexpected ReadRow error: %v", err)
		}
		// A BOM that is part of the data, not the file start, must be kept.
		if row[0] != bom+"Weird" {
			t.Errorf("first value = %q, want %q", row[0], bom+"Weird")
		}
	})
}
