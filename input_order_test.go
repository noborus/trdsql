package trdsql

import (
	"io"
	"slices"
	"strings"
	"testing"
)

func TestJSONReaderColumnOrder(t *testing.T) {
	const object = `{"name":"x","id":1,"zip":"2","b":3,"a":4,"e":5,"d":6,"c":7}`
	want := []string{"a", "b", "c", "d", "e", "id", "name", "zip"}
	tests := []struct {
		name  string
		input string
		opts  []ReadOpt
		want  []string
	}{
		{name: "object", input: object, want: want},
		{name: "array", input: "[" + object + "]", want: want},
		{name: "jq", input: object, opts: []ReadOpt{InJQ(".")}, want: want},
		{name: "later rows add columns", input: `[{"d":1,"c":2},{"b":3,"d":4,"a":5}]`, want: []string{"c", "d", "a", "b"}},
		{name: "later lines add columns", input: "{\"d\":1,\"c\":2}\n{\"b\":3,\"a\":5}\n", opts: []ReadOpt{InPreRead(2)}, want: []string{"c", "d", "a", "b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := NewJSONReader(strings.NewReader(tt.input), NewReadOpts(tt.opts...))
			if err != nil && err != io.EOF {
				t.Fatal(err)
			}
			if !slices.Equal(r.names, tt.want) {
				t.Errorf("names = %v, want %v", r.names, tt.want)
			}
		})
	}
}

func TestYAMLReaderColumnOrder(t *testing.T) {
	const object = "{name: x, id: 1, zip: 2, b: 3, a: 4, e: 5, d: 6, c: 7}"
	want := []string{"a", "b", "c", "d", "e", "id", "name", "zip"}
	tests := []struct {
		name  string
		input string
		opts  []ReadOpt
		want  []string
	}{
		{name: "object", input: object, want: want},
		{name: "array", input: "- " + object, want: want},
		{name: "jq", input: object, opts: []ReadOpt{InJQ(".")}, want: want},
		{name: "later rows add columns", input: "- {d: 1, c: 2}\n- {b: 3, d: 4, a: 5}\n", want: []string{"c", "d", "a", "b"}},
		{name: "later documents add columns", input: "d: 1\nc: 2\n---\nb: 3\na: 5\n", opts: []ReadOpt{InPreRead(2)}, want: []string{"c", "d", "a", "b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := NewYAMLReader(strings.NewReader(tt.input), NewReadOpts(tt.opts...))
			if err != nil && err != io.EOF {
				t.Fatal(err)
			}
			if !slices.Equal(r.names, tt.want) {
				t.Errorf("names = %v, want %v", r.names, tt.want)
			}
		})
	}
}
