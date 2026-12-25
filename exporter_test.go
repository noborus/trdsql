package trdsql

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestNewExporter(t *testing.T) {
	type args struct {
		outFormat Format
	}
	tests := []struct {
		name string
		args args
		want Format
	}{
		{
			name: "test1",
			args: args{outFormat: CSV},
			want: CSV,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := NewExporter(NewWriter(OutFormat(tt.args.outFormat))); got == nil {
				t.Errorf("NewExporter() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestWriteFormat_Export(t *testing.T) {
	type fields struct {
		driver string
		dsn    string
	}
	type args struct {
		query string
	}
	tests := []struct {
		name    string
		fields  fields
		args    args
		wantErr bool
	}{
		{
			name:    "testErr",
			fields:  fields{driver: DefaultDriver, dsn: ""},
			args:    args{query: "SELECT 1 "},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, err := Connect(tt.fields.driver, tt.fields.dsn)
			if err != nil {
				t.Fatal("Connect error")
			}
			e := NewExporter(nil)
			if err := e.Export(db, tt.args.query); (err != nil) != tt.wantErr {
				t.Errorf("WriteFormat.Export() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestExportStatementsWithRows(t *testing.T) {
	const create = "CREATE TABLE t (a); INSERT INTO t VALUES (1), (2);"
	tests := []struct {
		name  string
		query string
		want  string
	}{
		{name: "select", query: "SELECT a FROM t", want: "1\n2\n"},
		{name: "with", query: "WITH x AS (SELECT a FROM t) SELECT a FROM x", want: "1\n2\n"},
		{name: "with lower case and line break", query: "with\nx as (select a from t) select a from x", want: "1\n2\n"},
		{name: "values", query: "VALUES(3)", want: "3\n"},
		{name: "line comments", query: "-- first\n-- second\nSELECT a FROM t", want: "1\n2\n"},
		{name: "block comment", query: "/* all\nrows */ SELECT a FROM t", want: "1\n2\n"},
		{name: "insert", query: "INSERT INTO t VALUES (3)", want: ""},
		{name: "with insert", query: "WITH x AS (SELECT 3) INSERT INTO t SELECT * FROM x", want: ""},
		{name: "only a comment", query: "-- nothing", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			db, err := Connect(DefaultDriver, "")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Disconnect()
			if db.Tx, err = db.Begin(); err != nil {
				t.Fatal(err)
			}
			if err := db.OtherExecContext(ctx, create); err != nil {
				t.Fatal(err)
			}

			out := new(bytes.Buffer)
			if err := NewExporter(NewWriter(OutStream(out))).ExportContext(ctx, db, tt.query); err != nil {
				t.Fatal(err)
			}
			if got := out.String(); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}

			// Statements that change the table must run exactly once.
			count := 0
			if err := db.Tx.QueryRow("SELECT count(*) FROM t").Scan(&count); err != nil {
				t.Fatal(err)
			}
			if want := 2 + strings.Count(tt.query, "INSERT"); count != want {
				t.Errorf("got %d rows in the table, want %d", count, want)
			}
		})
	}
}
