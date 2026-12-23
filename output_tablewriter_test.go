package trdsql

import (
	"bytes"
	"testing"
)

func writeMarkdown(t *testing.T, columns []string, row []any) string {
	t.Helper()
	out := &bytes.Buffer{}
	w := NewWriter(OutStream(out), OutFormat(MD), OutHeader(true))
	if err := w.PreWrite(columns, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteRow(row, columns); err != nil {
		t.Fatal(err)
	}
	if err := w.PostWrite(); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

func TestTWWriterMarkdownLineBreaks(t *testing.T) {
	got := writeMarkdown(t, []string{"a", "b"}, []any{"x\ny\r\nz\rw", "p|q"})
	want := `|        a         |  b   |
|------------------|------|
| x<br>y<br>z<br>w | p\|q |
`
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}
