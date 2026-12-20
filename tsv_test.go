package coordinatordb

import (
	"bytes"
	"strings"
	"testing"
)

func TestTSVParserExactEscapes(t *testing.T) {
	colTypes := []ColumnType{
		ParseColumnType("id", "UInt64"),
		ParseColumnType("text", "Nullable(String)"),
		ParseColumnType("null_col", "Nullable(String)"),
		ParseColumnType("arr", "Array(String)"),
	}

	// Literal \N is escaped as \\N; NULL is \N; single quote is \' in String,
	// while inside Array(String) the backslash before ' must stay intact for array parsing.
	line := []byte(`42` + "\t" + `a\tb\nc\'d\\N\0e` + "\t" + `\N` + "\t" + `['it\'s','ok']`)
	cells := parseTSVDataLine(line, colTypes, nil)

	if cells[0].isNull || string(cells[0].data) != "42" {
		t.Fatalf("col 0 mismatch: %+v", cells[0])
	}
	wantText := []byte("a\tb\nc'd\\N\x00e")
	if cells[1].isNull || !bytes.Equal(cells[1].data, wantText) {
		t.Fatalf("col 1 mismatch: got %q, want %q", cells[1].data, wantText)
	}
	if !cells[2].isNull {
		t.Fatalf("col 2 expected NULL, got %+v", cells[2])
	}
	if cells[3].isNull || string(cells[3].data) != `['it\'s','ok']` {
		t.Fatalf("col 3 mismatch: %q", cells[3].data)
	}

	var parsedArr []string
	if err := scanCell(&parsedArr, cells[3], colTypes[3]); err != nil {
		t.Fatalf("scanCell array failed: %v", err)
	}
	if len(parsedArr) != 2 || parsedArr[0] != "it's" || parsedArr[1] != "ok" {
		t.Fatalf("unexpected parsed array: %#v", parsedArr)
	}
}

func TestTSVStreamReaderLongLine(t *testing.T) {
	big := strings.Repeat("x", 200*1024)
	input := "col\nString\n" + big + "\n"
	rows, err := newRows(nopCloser{strings.NewReader(input)}, "text/tab-separated-values; charset=UTF-8; header=present")
	if err != nil {
		t.Fatalf("newRows failed: %v", err)
	}
	defer rows.Close()

	if !rows.Next() {
		t.Fatalf("expected 1 row, err=%v", rows.Err())
	}
	var got string
	if err := rows.Scan(&got); err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(got) != len(big) {
		t.Fatalf("expected len %d, got %d", len(big), len(got))
	}
}

func TestTSVShortHeaderBufferReuse(t *testing.T) {
	input := "id\tscore\nUInt64\tFloat64\n1\t2.5\n"
	rows, err := newRows(nopCloser{strings.NewReader(input)}, "text/tab-separated-values; charset=UTF-8; header=present")
	if err != nil {
		t.Fatalf("newRows failed: %v", err)
	}
	defer rows.Close()

	cols := rows.Columns()
	if len(cols) != 2 || cols[0] != "id" || cols[1] != "score" {
		t.Fatalf("header names corrupted by buffer reuse: %#v", cols)
	}
	if !rows.Next() {
		t.Fatalf("expected 1 row")
	}
	type Hit struct {
		ID    uint64  `cdb:"id"`
		Score float64 `cdb:"score"`
	}
	var h Hit
	if err := rows.ScanStruct(&h); err != nil {
		t.Fatalf("ScanStruct failed: %v", err)
	}
	if h.ID != 1 || h.Score != 2.5 {
		t.Fatalf("unexpected Hit: %+v", h)
	}
}

func TestTSVHeaderlessRejection(t *testing.T) {
	input := "1\t2.5\n"
	_, err := newRows(nopCloser{strings.NewReader(input)}, "text/tab-separated-values; charset=UTF-8")
	if err == nil {
		t.Fatalf("expected error for headerless TSV response")
	}
}

type nopCloser struct{ *strings.Reader }

func (nopCloser) Close() error { return nil }
