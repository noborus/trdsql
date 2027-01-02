package trdsql

import (
	"math"
	"reflect"
	"testing"
	"time"
)

func TestValString(t *testing.T) {
	type args struct {
		v any
	}
	tests := []struct {
		name string
		args args
		want string
	}{
		{
			name: "test1",
			args: args{v: "test"},
			want: "test",
		},
		{
			name: "testTime",
			args: args{v: time.Date(2020, 1, 3, 17, 28, 18, 0, time.UTC)},
			want: "2020-01-03T17:28:18Z",
		},
		{
			name: "testByte",
			args: args{v: []byte("test")},
			want: "test",
		},
		{
			name: "testByteHex",
			args: args{v: []byte("\xf3\xf2\xff")},
			want: "\\xf3f2ff",
		},
		{
			name: "testFloat",
			args: args{v: 12345678.9},
			want: "12345678.9",
		},
		{
			name: "testFloatNegative",
			args: args{v: -2500000.0},
			want: "-2500000",
		},
		{
			name: "testFloatSmall",
			args: args{v: 0.00001},
			want: "0.00001",
		},
		{
			name: "testFloatZero",
			args: args{v: 0.0},
			want: "0",
		},
		{
			name: "testFloatLarge",
			args: args{v: 1e21},
			want: "1e+21",
		},
		{
			name: "testFloatInf",
			args: args{v: math.Inf(1)},
			want: "+Inf",
		},
		{
			name: "testFloat32",
			args: args{v: float32(1234567.9)},
			want: "1234567.9",
		},
		{
			name: "testNil",
			args: args{v: nil},
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ValString(tt.args.v); got != tt.want {
				t.Errorf("ValString() = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_replaceNULL(t *testing.T) {
	type args struct {
		NULLString string
		v          any
	}
	tests := []struct {
		name string
		args args
		want any
	}{
		{
			name: "test1",
			args: args{NULLString: "NULL", v: any("N")},
			want: "N",
		},
		{
			name: "testMatch",
			args: args{NULLString: "NULL", v: any("NULL")},
			want: nil,
		},
		{
			name: "testMatchByte",
			args: args{NULLString: "NULL", v: []byte("NULL")},
			want: nil,
		},
		{
			name: "testMatchNum",
			args: args{NULLString: "", v: 1},
			want: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := replaceNULL(tt.args.NULLString, tt.args.v); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("replaceNULL() = %v, want %v", got, tt.want)
			}
		})
	}
}
