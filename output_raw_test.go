package trdsql

import (
	"bytes"
	"reflect"
	"testing"
)

func TestNewRAWWriter(t *testing.T) {
	outStream := new(bytes.Buffer)
	type args struct {
		writeOpts *WriteOpts
	}
	tests := []struct {
		name string
		args args
		want string
	}{
		{
			name: "testDefault",
			args: args{
				writeOpts: &WriteOpts{
					OutDelimiter: ",",
					OutStream:    outStream,
				},
			},
			want: ",",
		},
		{
			name: "testMultiDelimiter",
			args: args{
				writeOpts: &WriteOpts{
					OutDelimiter: "|||",
					OutStream:    outStream,
				},
			},
			want: "|||",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := NewRAWWriter(tt.args.writeOpts)
			if !reflect.DeepEqual(got.delimiter, tt.want) {
				t.Errorf("NewCSVWriter() = %v, want %v", got.delimiter, tt.want)
			}
		})
	}
}

func TestRAWWriter_PreWrite(t *testing.T) {
	type args struct {
		columns []string
		types   []string
	}
	tests := []struct {
		name      string
		writeOpts WriteOpts
		args      args
		want      []string
		wantErr   bool
	}{
		{
			name: "empty",
			writeOpts: WriteOpts{
				OutDelimiter: ",",
			},
			args: args{
				columns: []string{},
				types:   []string{},
			},
			want:    []string{},
			wantErr: false,
		},
		{
			name: "emptyHeader",
			writeOpts: WriteOpts{
				OutDelimiter: ",",
				OutHeader:    true,
			},
			args: args{
				columns: []string{"h1", "h2"},
				types:   []string{"text", "text"},
			},
			want:    make([]string, 2),
			wantErr: false,
		},
		{
			name: "noHeader",
			writeOpts: WriteOpts{
				OutDelimiter: ",",
				OutHeader:    false,
			},
			args: args{
				columns: []string{"v1", "v2"},
				types:   []string{"text", "text"},
			},
			want:    make([]string, 2),
			wantErr: false,
		},
		{
			name: "multiDelimiter",
			writeOpts: WriteOpts{
				OutDelimiter: "||",
				OutHeader:    false,
			},
			args: args{
				columns: []string{"v1", "v2"},
				types:   []string{"text", "text"},
			},
			want:    make([]string, 2),
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := NewRAWWriter(&tt.writeOpts)
			if err := w.PreWrite(tt.args.columns, tt.args.types); (err != nil) != tt.wantErr {
				t.Errorf("RAWWriter.PreWrite() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestRAWWriter_CRLF(t *testing.T) {
	out := new(bytes.Buffer)
	w := NewRAWWriter(&WriteOpts{OutStream: out, OutDelimiter: ",", OutHeader: true, OutUseCRLF: true})
	columns := []string{"h1", "h2"}
	if err := w.PreWrite(columns, []string{"text", "text"}); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteRow([]any{"v1", "v2"}, columns); err != nil {
		t.Fatal(err)
	}
	if err := w.PostWrite(); err != nil {
		t.Fatal(err)
	}
	want := "h1,h2\r\nv1,v2\r\n"
	if got := out.String(); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
