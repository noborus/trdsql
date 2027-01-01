package trdsql

import (
	"bytes"
	"encoding/json"
	"io"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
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
			if got := compatibleJSON(tt.args.v, tt.args.needNULL, tt.args.outNULL, 2); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("valInterface() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestJSONWritersPreserveStructuredColumns(t *testing.T) {
	quote := func(value string) string {
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	longValue := "[\"" + strings.Repeat("a", 20000) + "\"]"
	largeMultipleValues := longValue + ",[]"
	bracketsInString := "[\"" + strings.Repeat("[{", 10000) + "\"]"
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
		{"padded array with invalid UTF-8 bytes", []byte(" \t[\"\xff\"]"), "\"\\\\x20095b22ff225d\""},
		{"padded array with invalid UTF-8 text", " \t[\"\xff\"]", quote(" \t[\"\ufffd\"]")},
		{"overflow with invalid UTF-8 key", "{\"a\xff\":1e309}", quote("{\"a\ufffd\":1e309}")},
		{"valid UTF-8", []byte(" [\"日本語\U0001f642\"]"), "[\"日本語\U0001f642\"]"},
		{"long shallow array", longValue, longValue},
		{"brackets in a long string", bracketsInString, bracketsInString},
		{"long comma-separated values", largeMultipleValues, quote(largeMultipleValues)},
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
					if !utf8.Valid(output.Bytes()) {
						t.Fatalf("invalid UTF-8 in output: %q", output.Bytes())
					}
					decode := func(data []byte) any {
						t.Helper()
						decoder := json.NewDecoder(bytes.NewReader(data))
						decoder.UseNumber()
						var value any
						if err := decoder.Decode(&value); err != nil {
							t.Fatal(err)
						}
						if err := decoder.Decode(new(any)); err != io.EOF {
							t.Fatalf("expected end of output, got %v", err)
						}
						return value
					}
					if !reflect.DeepEqual(decode(output.Bytes()), decode([]byte(want))) {
						t.Errorf("got %q, want %q", output.Bytes(), want)
					}
				})
			}
		})
	}
}

func TestJSONWritersQuoteOverNestedColumns(t *testing.T) {
	for _, format := range []struct {
		name    string
		format  Format
		tooDeep int
	}{{"JSON", JSON, 9999}, {"JSONL", JSONL, 10000}} {
		t.Run(format.name, func(t *testing.T) {
			padded := " \t" + strings.Repeat("[", format.tooDeep) + "0" + strings.Repeat("]", format.tooDeep)
			largeNumber := strings.Repeat("{\"v\":", format.tooDeep) + "1e309" + strings.Repeat("}", format.tooDeep)
			values := []any{"first", padded, []byte(largeNumber), "last"}
			want := []map[string]string{
				{"value": "first"}, {"value": padded}, {"value": largeNumber}, {"value": "last"},
			}

			var output bytes.Buffer
			columns := []string{"value"}
			writer := NewWriter(OutStream(&output), OutFormat(format.format))
			if err := writer.PreWrite(columns, nil); err != nil {
				t.Fatal(err)
			}
			for i, value := range values {
				if err := writer.WriteRow([]any{value}, columns); err != nil {
					t.Fatalf("row %d: %v", i, err)
				}
			}
			if err := writer.PostWrite(); err != nil {
				t.Fatal(err)
			}

			decoder := json.NewDecoder(&output)
			var got []map[string]string
			if format.format == JSON {
				if err := decoder.Decode(&got); err != nil {
					t.Fatal(err)
				}
			} else {
				for i := range want {
					var row map[string]string
					if err := decoder.Decode(&row); err != nil {
						t.Fatalf("row %d: %v", i, err)
					}
					got = append(got, row)
				}
			}
			if err := decoder.Decode(new(any)); err != io.EOF {
				t.Fatalf("expected end of output, got %v", err)
			}
			if len(got) != len(want) {
				t.Fatalf("got %d rows, want %d", len(got), len(want))
			}
			for i := range want {
				if !reflect.DeepEqual(got[i], want[i]) {
					t.Errorf("row %d did not round-trip as text", i)
				}
			}
		})
	}
}

func TestIsJSONAtNestingLimit(t *testing.T) {
	for _, enclosingDepth := range []int{1, 2} {
		// A large exponent exercises syntax validation at the depth limit.
		depth := 10000 - enclosingDepth
		value := strings.Repeat("[", depth) + "1e309" + strings.Repeat("]", depth)
		if !isJSON([]byte(value), enclosingDepth) {
			t.Errorf("rejected depth %d inside %d containers", depth, enclosingDepth)
		}
		if isJSON([]byte("["+value+"]"), enclosingDepth) {
			t.Errorf("accepted depth %d inside %d containers", depth+1, enclosingDepth)
		}
	}
}

func TestJSONWriterCopiesStructuredColumnBytes(t *testing.T) {
	var output bytes.Buffer
	columns := []string{"value"}
	writer := NewWriter(OutStream(&output), OutFormat(JSON))
	if err := writer.PreWrite(columns, nil); err != nil {
		t.Fatal(err)
	}

	value := []byte(" [\"a\"]")
	if err := writer.WriteRow([]any{value}, columns); err != nil {
		t.Fatal(err)
	}
	value[3] = 'b'
	if err := writer.WriteRow([]any{value}, columns); err != nil {
		t.Fatal(err)
	}
	value[3] = 0xff
	if err := writer.PostWrite(); err != nil {
		t.Fatal(err)
	}
	if !utf8.Valid(output.Bytes()) {
		t.Fatalf("invalid UTF-8 in output: %q", output.Bytes())
	}

	var got []map[string][]string
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	want := []map[string][]string{{"value": {"a"}}, {"value": {"b"}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}
