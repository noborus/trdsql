package trdsql

import (
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestNewYAMLReader(t *testing.T) {
	type args struct {
		reader io.Reader
		opts   *ReadOpts
	}
	tests := []struct {
		name    string
		args    args
		want    *YAMLReader
		wantErr bool
	}{
		{
			name: "testBlank",
			args: args{
				reader: strings.NewReader(""),
				opts:   NewReadOpts(),
			},
			want: &YAMLReader{
				names:   nil,
				preRead: nil,
			},
			wantErr: false,
		},
		{
			name: "testString",
			args: args{
				reader: strings.NewReader("a: 1\nb: test"),
				opts:   NewReadOpts(),
			},
			want: &YAMLReader{
				names:   []string{"a", "b"},
				preRead: []map[string]any{{"a": "1", "b": "test"}},
			},
			wantErr: false,
		},
		{
			name: "test1",
			args: args{
				reader: strings.NewReader(`
- c1: "1"
  c2: Orange
- c1: "2"
  c2: Melon
- c1: "3"
  c2: Apple
`),
				opts: NewReadOpts(),
			},
			want: &YAMLReader{
				names:   []string{"c1", "c2"},
				preRead: []map[string]any{{"c1": "1", "c2": "Orange"}, {"c1": "2", "c2": "Melon"}, {"c1": "3", "c2": "Apple"}},
			},
			wantErr: false,
		},
		{
			name: "testArray",
			args: args{
				reader: strings.NewReader(`
- "a"
- "b"
- "c"
`),
				opts: NewReadOpts(),
			},
			want: &YAMLReader{
				names:   []string{"c1"},
				preRead: []map[string]any{{"c1": "a"}, {"c1": "b"}, {"c1": "c"}},
			},
			wantErr: false,
		},
		{
			name: "testJQ",
			args: args{
				reader: strings.NewReader(`
- c1: "1"
  c2: Orange
- c1: "2"
  c2: Melon
- c1: "3"
  c2: Apple
`),
				opts: NewReadOpts(InJQ(".[0]")),
			},
			want: &YAMLReader{
				names:   []string{"c1", "c2"},
				preRead: []map[string]any{{"c1": "1", "c2": "Orange"}},
			},
			wantErr: false,
		},
		{
			name: "testMultiLineString",
			args: args{
				reader: strings.NewReader(`
- run: |
    # build and test
    go build ./...
    go test ./...
- run: >
    folded
    text
- run: "first\nsecond"
`),
				opts: NewReadOpts(),
			},
			want: &YAMLReader{
				names: []string{"run"},
				preRead: []map[string]any{
					{"run": "# build and test\ngo build ./...\ngo test ./..."},
					{"run": "folded text"},
					{"run": "first\nsecond"},
				},
			},
			wantErr: false,
		},
		{
			name: "testMultiLineStringLikeYAML",
			args: args{
				reader: strings.NewReader(`
- |
  level: debug
  color: 010
- |
  - a
  - b
- |
  {"x": 1,
   "y": 2}
- !!binary YTogMQpiOiAyCg==
`),
				opts: NewReadOpts(),
			},
			want: &YAMLReader{
				names: []string{"c1"},
				preRead: []map[string]any{
					{"c1": "level: debug\ncolor: 010"},
					{"c1": "- a\n- b"},
					{"c1": "{\"x\": 1,\n \"y\": 2}"},
					{"c1": "a: 1\nb: 2"},
				},
			},
			wantErr: false,
		},
		{
			name: "testNestedMultiLineString",
			args: args{
				reader: strings.NewReader(`
data:
  conf: |
    level: debug
    color: 010
`),
				opts: NewReadOpts(),
			},
			want: &YAMLReader{
				names:   []string{"data"},
				preRead: []map[string]any{{"data": `{"conf": "level: debug\ncolor: 010\n"}`}},
			},
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewYAMLReader(tt.args.reader, tt.args.opts)
			if (err != nil) != tt.wantErr {
				t.Errorf("NewYAMLReader() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !arraySortEqual(t, got.names, tt.want.names) {
				t.Errorf("NewYAMLReader() = %v, want %v", got.names, tt.want.names)
			}
			if !reflect.DeepEqual(got.preRead, tt.want.preRead) {
				t.Errorf("NewJSONReader() = %v, want %v", got.preRead, tt.want.preRead)
			}
		})
	}
}

func TestYAMLReader_ReadRowJQ(t *testing.T) {
	const ids = `id: 1
---
id: 2
---
id: 3
---
id: 4
`
	const arrays = `a: [{x: 1}, {x: 2}]
---
a: [{x: 3}, {x: 4}]
---
a: []
---
b: 1
---
a: [{x: 5}]
`
	tests := []struct {
		name  string
		input string
		query string
		want  [][]any
	}{
		{name: "one result per document", input: ids, query: "{n: .id}", want: [][]any{{"1"}, {"2"}, {"3"}, {"4"}}},
		{name: "document without result", input: ids, query: "select(.id != 3)", want: [][]any{{"1"}, {"2"}, {"4"}}},
		{name: "first documents without result", input: ids, query: "select(.id > 2)", want: [][]any{{"3"}, {"4"}}},
		{name: "several results per document", input: arrays, query: ".a[]?", want: [][]any{{"1"}, {"2"}, {"3"}, {"4"}, {"5"}}},
		{name: "error in a document", input: arrays, query: ".a[]", want: [][]any{{"1"}, {"2"}, {"3"}, {"4"}, {"5"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := NewYAMLReader(strings.NewReader(tt.input), NewReadOpts(InJQ(tt.query)))
			if err != nil {
				t.Fatal(err)
			}
			got := r.PreReadRow()
			for {
				row, err := r.ReadRow(make([]any, len(r.names)))
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, row)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("rows = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestYAMLReader_MultiDocument(t *testing.T) {
	const (
		keys   = "a: 1\n---\nb: 2\n---\na: 3\nb: 4\n"
		null   = "id: 1\n---\nnull\n...\n---\nid: 2\n"
		broken = "id: 1\n---\nid: 2\n---\nid: [\n"
	)
	tests := []struct {
		name      string
		input     string
		opts      []ReadOpt
		wantNames []string
		want      [][]any
		wantErr   bool
	}{
		{name: "columns of the first document", input: keys, wantNames: []string{"a"}, want: [][]any{{"1"}, {nil}, {"3"}}},
		{name: "columns of the first document with jq", input: keys, opts: []ReadOpt{InJQ(".")}, wantNames: []string{"a"}, want: [][]any{{"1"}, {nil}, {"3"}}},
		{name: "columns of the first result", input: keys, opts: []ReadOpt{InJQ("select(.b) | {b}")}, wantNames: []string{"b"}, want: [][]any{{"2"}, {"4"}}},
		{name: "columns of the preread documents", input: keys, opts: []ReadOpt{InPreRead(2)}, wantNames: []string{"a", "b"}, want: [][]any{{"1", nil}, {nil, "2"}, {"3", "4"}}},
		{name: "null document", input: null, wantNames: []string{"id"}, want: [][]any{{"1"}, {nil}, {"2"}}},
		{name: "null document with jq", input: null, opts: []ReadOpt{InJQ("select(.) | {id}")}, wantNames: []string{"id"}, want: [][]any{{"1"}, {"2"}}},
		{name: "no result in any document", input: keys, opts: []ReadOpt{InJQ("select(.c)")}},
		{name: "broken document", input: broken, wantErr: true},
		{name: "broken document with jq", input: broken, opts: []ReadOpt{InJQ(".id")}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := NewYAMLReader(strings.NewReader(tt.input), NewReadOpts(tt.opts...))
			if (err != nil) != tt.wantErr {
				t.Fatalf("NewYAMLReader() error = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.wantErr {
				return
			}
			if !reflect.DeepEqual(r.names, tt.wantNames) {
				t.Errorf("names = %v, want %v", r.names, tt.wantNames)
			}
			var got [][]any
			got = append(got, r.PreReadRow()...)
			for {
				var row []any
				row, err = r.ReadRow(make([]any, len(r.names)))
				if err != nil {
					break
				}
				got = append(got, row)
			}
			if !errors.Is(err, io.EOF) {
				t.Errorf("ReadRow() error = %v, want EOF", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("rows = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestYAMLReader_JQNumber(t *testing.T) {
	const input = `- {id: 1, n: -3, f: 1.5, nest: {a: [10]}}
- {id: 3, n: -4, f: 2.5, nest: {a: [20]}}
- {id: 18446744073709551615, n: -9223372036854775808, f: 3.5, nest: {a: [30]}}
`
	tests := []struct {
		name  string
		query string
		want  [][]any
	}{
		{name: "compare", query: ".[] | select(.id > 2 and .n > -5) | {id}", want: [][]any{{"3"}}},
		{name: "equal", query: ".[] | select(.id == 1) | {n}", want: [][]any{{"-3"}}},
		{name: "add", query: ".[] | {x: (.id + 1)}", want: [][]any{{"2"}, {"4"}, {"18446744073709551616"}}},
		{name: "subtract", query: ".[] | {x: (.n - 1)}", want: [][]any{{"-4"}, {"-5"}, {"-9223372036854775809"}}},
		{name: "nested", query: ".[] | {x: (.nest.a[0] * 2)}", want: [][]any{{"20"}, {"40"}, {"60"}}},
		{name: "type", query: ".[0] | {x: (.id | type)}", want: [][]any{{"number"}}},
		{name: "unchanged", query: ".[] | {f}", want: [][]any{{"1.5"}, {"2.5"}, {"3.5"}}},
		{name: "large", query: ".[2] | {x: {id}}", want: [][]any{{`{"id": 18446744073709551615}`}}},
		{name: "object", query: ".[] | {nest}", want: [][]any{{`{"a": [10]}`}, {`{"a": [20]}`}, {`{"a": [30]}`}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := NewYAMLReader(strings.NewReader(input), NewReadOpts(InJQ(tt.query)))
			if err != nil {
				t.Fatal(err)
			}
			if got := r.PreReadRow(); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("rows = %v, want %v", got, tt.want)
			}
		})
	}
}
