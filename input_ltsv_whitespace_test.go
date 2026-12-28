package trdsql

import (
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestLTSVReaderPreservesTrailingValueSpaces(t *testing.T) {
	input := "id:1\tmessage: first  \r\n\n \t \nid:2\tmessage:  \nid:3\tmessage:last "
	r, err := NewLTSVReader(strings.NewReader(input), NewReadOpts(InNeedNULL(true), InNULL("")))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := r.PreReadRow(), [][]any{{"1", " first  "}}; !reflect.DeepEqual(got, want) {
		t.Errorf("preread rows = %#v, want %#v", got, want)
	}
	for _, want := range [][]any{{"2", "  "}, {"3", "last "}} {
		got, err := r.ReadRow(make([]any, 2))
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("row = %#v, want %#v", got, want)
		}
	}
	if _, err := r.ReadRow(make([]any, 2)); !errors.Is(err, io.EOF) {
		t.Errorf("expected EOF, got %v", err)
	}
}
