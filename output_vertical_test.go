package trdsql

import (
	"bytes"
	"testing"
)

func TestVFWriter_TermWidth(t *testing.T) {
	tests := []struct {
		name      string
		termWidth int
		want      string
	}{
		{name: "normal", termWidth: 20, want: "---[ 1]----\n  a | 1\n"},
		{name: "narrow", termWidth: 10, want: "---[ 1]\n  a | 1\n"},
		{name: "zero", termWidth: 0, want: "---[ 1]\n  a | 1\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := new(bytes.Buffer)
			w := NewVFWriter(&WriteOpts{OutStream: out})
			w.termWidth = tt.termWidth
			if err := w.PreWrite([]string{"a"}, []string{"int"}); err != nil {
				t.Fatal(err)
			}
			if err := w.WriteRow([]any{1}, []string{"a"}); err != nil {
				t.Fatal(err)
			}
			if err := w.PostWrite(); err != nil {
				t.Fatal(err)
			}
			if got := out.String(); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}
