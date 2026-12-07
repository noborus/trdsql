package trdsql

import (
	"bufio"
	"bytes"
	"io"
)

// utf8BOM is the UTF-8 byte order mark (EF BB BF).
// Go's encoding/csv, like the rest of the standard library, keeps it as data,
// so a file written by a BOM-emitting editor gets it glued to the first field
// or to the start of the document.
var utf8BOM = []byte{0xEF, 0xBB, 0xBF}

// skipBOM returns a reader that drops a UTF-8 byte order mark at the very start
// of the input. A byte order mark anywhere else is left alone, since there it is
// part of the data and not a marker.
func skipBOM(r io.Reader) io.Reader {
	br := bufio.NewReader(r)
	if head, err := br.Peek(len(utf8BOM)); err == nil && bytes.Equal(head, utf8BOM) {
		_, _ = br.Discard(len(utf8BOM))
	}
	return br
}
