package trdsql

import (
	"strings"
	"testing"
)

// A UTF-8 byte order mark at the start of a file must not become part of the
// first column name or the first value, otherwise the documented way of
// naming a column by its header (SELECT "Service Type" FROM data.csv) cannot
// find it. The marker is handled in NewReader, so it is ignored whatever the
// format is.
func TestNewReaderIgnoresUTF8BOM(t *testing.T) {
	const bom = "\xef\xbb\xbf"

	tests := []struct {
		name       string
		format     Format
		input      string
		wantNames  []string
		wantValue  string
		wantErr    bool
		extraCheck func(*testing.T, Reader)
	}{
		{
			name:      "csv with header",
			format:    CSV,
			input:     bom + "Service Type,Code\nConstruction,1\n",
			wantNames: []string{"Service Type", "Code"},
		},
		{
			name:      "csv without header",
			format:    CSV,
			input:     bom + "Construction,1\n",
			wantValue: "Construction",
		},
		{
			name:      "tsv with header",
			format:    TSV,
			input:     bom + "Service Type\tCode\nConstruction\t1\n",
			wantNames: []string{"Service Type", "Code"},
		},
		{
			name:      "ltsv",
			format:    LTSV,
			input:     bom + "Service Type:Construction\tCode:1\n",
			wantNames: []string{"Service Type", "Code"},
		},
		{
			name:      "json",
			format:    JSON,
			input:     bom + `[{"Service Type":"Construction","Code":"1"}]`,
			wantNames: []string{"Service Type", "Code"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := NewReadOpts(InFormat(tt.format))
			opts.realFormat = tt.format
			opts.InHeader = tt.wantNames != nil

			r, err := NewReader(strings.NewReader(tt.input), opts)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected an error, got none")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if tt.wantNames != nil {
				names, _ := r.Names()
				if tt.format == JSON {
					if !arraySortEqual(t, names, tt.wantNames) {
						t.Errorf("names = %q, want %q (in any order)", names, tt.wantNames)
					}
					return
				}
				if len(names) != len(tt.wantNames) {
					t.Fatalf("names = %q, want %q", names, tt.wantNames)
				}
				for i := range tt.wantNames {
					if names[i] != tt.wantNames[i] {
						t.Errorf("names = %q, want %q", names, tt.wantNames)
						break
					}
				}
				return
			}

			rows := r.PreReadRow()
			if len(rows) != 1 {
				t.Fatalf("pre-read %d rows, want 1", len(rows))
			}
			if rows[0][0] != tt.wantValue {
				t.Errorf("first value = %q, want %q", rows[0][0], tt.wantValue)
			}
		})
	}
}

// A byte order mark that is part of the data rather than at the file start
// must be kept, so the marker is only ever dropped from offset 0.
func TestNewReaderKeepsBOMElsewhere(t *testing.T) {
	const bom = "\xef\xbb\xbf"

	opts := NewReadOpts(InFormat(CSV))
	opts.realFormat = CSV
	opts.InHeader = true

	r, err := NewReader(strings.NewReader("Name,Code\n"+bom+"Weird,2\n"), opts)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	names, _ := r.Names()
	if len(names) != 2 || names[0] != "Name" {
		t.Fatalf("names = %q, want first name %q", names, "Name")
	}
	row, err := r.ReadRow(make([]any, 2))
	if err != nil {
		t.Fatalf("unexpected ReadRow error: %v", err)
	}
	if row[0] != bom+"Weird" {
		t.Errorf("first value = %q, want %q", row[0], bom+"Weird")
	}
}
