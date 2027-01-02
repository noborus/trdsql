package trdsql

import (
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"time"
	"unicode/utf8"
)

// ValString converts database value to string.
func ValString(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return t
	case []byte:
		if ok := utf8.Valid(t); ok {
			return string(t)
		}
		return `\x` + hex.EncodeToString(t)
	case int:
		return strconv.Itoa(t)
	case int32:
		return strconv.FormatInt(int64(t), 10)
	case int64:
		return strconv.FormatInt(t, 10)
	case float32:
		return floatString(float64(t), 32)
	case float64:
		return floatString(t, 64)
	case time.Time:
		return t.Format(time.RFC3339)
	default:
		return fmt.Sprint(v)
	}
}

// floatString returns the shortest decimal string for f.
// As in JSON output, only very large or very small values use an exponent.
func floatString(f float64, bitSize int) string {
	format := byte('f')
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	return strconv.FormatFloat(f, format, -1, bitSize)
}

func replaceNULL(nullString string, v any) any {
	switch t := v.(type) {
	case nil:
		return nil
	case string:
		if t == nullString {
			return nil
		}
	case []byte:
		if string(t) == nullString {
			return nil
		}
	}
	return v
}
