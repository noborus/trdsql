package trdsql

import (
	"strings"

	"github.com/olekukonko/tablewriter"
)

// markdownEscaper keeps a value inside one Markdown table cell.
var markdownEscaper = strings.NewReplacer(`|`, `\|`, "\r\n", "<br>", "\n", "<br>", "\r", "<br>")

// TWWriter renders rows as an ASCII/Markdown table.
type TWWriter struct {
	writeOpts *WriteOpts
	writer    *tablewriter.Table
	outNULL   string
	results   []string
	needNULL  bool
	markdown  bool
}

// NewTWWriter returns a TWWriter configured with output options.
func NewTWWriter(writeOpts *WriteOpts, markdown bool) *TWWriter {
	w := &TWWriter{}
	w.writeOpts = writeOpts
	w.needNULL = writeOpts.OutNeedNULL
	w.outNULL = writeOpts.OutNULL
	w.markdown = markdown
	return w
}

// PreWrite initializes the table writer.
func (w *TWWriter) PreWrite(columns []string, types []string) error {
	w.writer = tablewriter.NewWriter(w.writeOpts.OutStream)
	w.writer.SetAutoFormatHeaders(false)
	w.writer.SetAutoWrapText(!w.writeOpts.OutNoWrap)
	if w.markdown {
		w.writer.SetBorders(tablewriter.Border{Left: true, Top: false, Right: true, Bottom: false})
		w.writer.SetCenterSeparator("|")
	}
	header := columns
	if w.markdown {
		header = make([]string, len(columns))
		for i, name := range columns {
			header[i] = markdownEscaper.Replace(name)
			if strings.ContainsAny(name, "\r\n") {
				w.writer.SetAutoWrapText(false)
			}
		}
	}
	w.writer.SetHeader(header)
	w.results = make([]string, len(columns))

	return nil
}

// WriteRow appends one row to the table.
func (w *TWWriter) WriteRow(values []any, columns []string) error {
	wrap := !w.writeOpts.OutNoWrap
	for i, col := range values {
		str := ValString(col)
		if w.markdown {
			// Wrapping a multi-line value would add rows to the table.
			wrap = wrap && !strings.ContainsAny(str, "\r\n")
			str = markdownEscaper.Replace(str)
		}
		if col == nil && w.needNULL {
			str = w.outNULL
		}
		w.results[i] = str
	}
	w.writer.SetAutoWrapText(wrap)
	w.writer.Append(w.results)
	return nil
}

// PostWrite renders the table.
func (w *TWWriter) PostWrite() error {
	w.writer.Render()
	return nil
}
