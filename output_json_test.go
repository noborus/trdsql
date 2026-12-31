package trdsql

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
)

func Test_compatibleJSON(t *testing.T) {
	type args struct {
		v        any
		needNULL bool
		outNULL  string
	}
	tests := []struct {
		name string
		args args
		want any
	}{
		{
			name: "testText",
			args: args{"text", false, ""},
			want: "text",
		},
		{
			name: "testByte",
			args: args{[]byte{0xe3, 0x81, 0x82}, false, ""},
			want: "あ",
		},
		{
			name: "testInvalidByte",
			args: args{[]byte{0xef, 0xef, 0xef}, false, ""},
			want: `\xefefef`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := compatibleJSON(tt.args.v, tt.args.needNULL, tt.args.outNULL); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("valInterface() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestJSONWritersPreserveStructuredColumns(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  string
	}{
		{"object with whitespace", " \t{\"nested\":[true]}\r\n", "{\"nested\":[true]}"},
		{"array with whitespace", []byte("\n\r\t [null,{}] "), "[null,{}]"},
		{"large number", "[1e309]", "[1e309]"},
		{"ordinary object", []byte("{}"), "{}"},
		{"ordinary array", "[]", "[]"},
		{"empty text", "", "\"\""},
		{"whitespace only", " \t", "\" \\t\""},
		{"non-JSON whitespace", "\v[]", "\"\\u000b[]\""},
		{"scalar text", " 42", "\" 42\""},
		{"literal null text", "null", "\"null\""},
		{"malformed array", []byte("[1e]"), "\"[1e]\""},
		{"extra value", "{} []", "\"{} []\""},
		{"null", nil, "null"},
		{"number", 17, "17"},
		{"binary", []byte{0xff}, "\"\\\\xff\""},
	}
	for _, format := range []struct {
		name   string
		format Format
	}{{"JSON", JSON}, {"JSONL", JSONL}} {
		t.Run(format.name, func(t *testing.T) {
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					var output bytes.Buffer
					columns := []string{"value"}
					writer := NewWriter(OutStream(&output), OutFormat(format.format))
					if err := writer.PreWrite(columns, []string{"TEXT"}); err != nil {
						t.Fatal(err)
					}
					if err := writer.WriteRow([]any{tt.value}, columns); err != nil {
						t.Fatal(err)
					}
					if err := writer.PostWrite(); err != nil {
						t.Fatal(err)
					}
					want := "{\"value\":" + tt.want + "}"
					if format.format == JSON {
						want = "[" + want + "]"
					}
					var compact bytes.Buffer
					if err := json.Compact(&compact, output.Bytes()); err != nil {
						t.Fatalf("invalid output %q: %v", output.String(), err)
					}
					if got := compact.String(); got != want {
						t.Errorf("got %s, want %s", got, want)
					}
				})
			}
		})
	}
}
