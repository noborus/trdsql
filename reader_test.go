package trdsql

import (
	"errors"
	"io"
	"strings"
	"testing"
)

func TestReader_LongLastLine(t *testing.T) {
	// 4096 is the buffer size of bufio.Reader.
	sizes := []int{4095, 4096, 4097, 8192}
	tests := []struct {
		name   string
		format Format
		prefix string
	}{
		{name: "LTSV", format: LTSV, prefix: "c1:"},
		{name: "LOGFMT", format: LOGFMT, prefix: "c1="},
		{name: "TEXT", format: TEXT, prefix: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, size := range sizes {
				last := strings.Repeat("a", size-len(tt.prefix))
				opts := NewReadOpts()
				opts.realFormat = tt.format
				r, err := NewReader(strings.NewReader(tt.prefix+"first\n"+tt.prefix+last), opts)
				if err != nil {
					t.Fatal(err)
				}
				rows := r.PreReadRow()
				for {
					row, err := r.ReadRow(make([]any, 1))
					if err != nil {
						if !errors.Is(err, io.EOF) {
							t.Fatal(err)
						}
						break
					}
					rows = append(rows, row)
				}
				if len(rows) != 2 {
					t.Fatalf("size %d: got %d rows, want 2", size, len(rows))
				}
				if rows[1][0] != last {
					t.Errorf("size %d: the last line is not the same", size)
				}
			}
		})
	}
}

func TestRegisterReaderFunc_NormalizesExtension(t *testing.T) {
	called := false
	RegisterReaderFunc(".myext1815", func(reader io.Reader, opts *ReadOpts) (Reader, error) {
		called = true
		return NewTextReader(reader, opts)
	})
	if got := guessFormat("data.myext1815"); got == CSV {
		t.Fatalf("guessFormat() = CSV, want the registered format")
	}
	opts := NewReadOpts()
	opts.realFormat = guessFormat("data.MYEXT1815")
	if _, err := NewReader(strings.NewReader("hello\n"), opts); err != nil {
		t.Fatal(err)
	}
	if !called {
		t.Error("registered reader func was not called")
	}
}
