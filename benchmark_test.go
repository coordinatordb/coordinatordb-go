package coordinatordb

import (
	"strings"
	"testing"
)

func BenchmarkTSVParseDataLine(b *testing.B) {
	colTypes := []ColumnType{
		ParseColumnType("id", "UInt64"),
		ParseColumnType("kind", "String"),
		ParseColumnType("amount", "Decimal(12, 2)"),
		ParseColumnType("score", "Float64"),
	}
	line := []byte("123456789\tpurchase\\tevent\t199.95\t0.987654")
	cells := make([]tsvCell, len(colTypes))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cells = parseTSVDataLine(line, colTypes, cells)
	}
	_ = cells
}

func BenchmarkScanStructCached(b *testing.B) {
	type BenchEvent struct {
		ID     uint64  `cdb:"id"`
		Kind   string  `cdb:"kind"`
		Amount Decimal `cdb:"amount"`
		Score  float64 `cdb:"score"`
	}

	var sb strings.Builder
	sb.WriteString("id\tkind\tamount\tscore\nUInt64\tString\tDecimal(12, 2)\tFloat64\n")
	for i := 0; i < 1000; i++ {
		sb.WriteString("123456789\tpurchase\t199.95\t0.987654\n")
	}
	payload := sb.String()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := newRows(nopCloser{strings.NewReader(payload)}, "text/tab-separated-values; charset=UTF-8; header=present")
		if err != nil {
			b.Fatal(err)
		}
		var ev BenchEvent
		for rows.Next() {
			if err := rows.ScanStruct(&ev); err != nil {
				b.Fatal(err)
			}
		}
		_ = rows.Close()
	}
}
