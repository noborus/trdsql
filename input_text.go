package trdsql

import (
	"bufio"
	"errors"
	"io"
	"strings"
)

// TextReader provides a reader for text format.
// TextReader reads each line as a single text column without splitting.
type TextReader struct {
	reader *bufio.Reader
	num    int
	maxNum int
}

// NewTextReader returns a new TextReader.
func NewTextReader(reader io.Reader, opts *ReadOpts) (*TextReader, error) {
	r := &TextReader{
		reader: bufio.NewReader(reader),
	}

	if opts.InSkip > 0 {
		skipRead(r, opts.InSkip)
		// The skipped lines do not count toward the limit.
		r.num = 0
	}

	if opts.InLimitRead {
		r.maxNum = opts.InPreRead
	}
	return r, nil
}

// Names returns column names.
func (r *TextReader) Names() ([]string, error) {
	return []string{"text"}, nil
}

// Types returns column types.
func (r *TextReader) Types() ([]string, error) {
	return []string{"text"}, nil
}

// PreReadRow returns pre-read rows.
func (r *TextReader) PreReadRow() [][]any {
	return nil
}

// ReadRow reads a row.
func (r *TextReader) ReadRow([]any) ([]any, error) {
	var builder strings.Builder
	for {
		if r.maxNum > 0 && r.num >= r.maxNum {
			return []any{""}, io.EOF
		}
		line, isPrefix, err := r.reader.ReadLine()
		if err != nil {
			// The last line can end exactly at the end of the buffer.
			if !errors.Is(err, io.EOF) || builder.Len() == 0 {
				return []any{""}, err
			}
		}
		builder.Write(line)
		if isPrefix {
			continue
		}
		r.num++
		return []any{builder.String()}, nil
	}
}
