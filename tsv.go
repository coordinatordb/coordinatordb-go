package coordinatordb

import (
	"bufio"
	"bytes"
	"io"
)

// tsvCell represents a single decoded TSV cell; isNull distinguishes SQL NULL
// (\N) from an empty string ("").
//
// data may alias tsvStreamReader's internal line buffer and is valid until the
// next readLine call; callers that expose []byte outside Rows must copy it.
type tsvCell struct {
	data   []byte
	isNull bool
}

// tsvStreamReader streams lines from CoordinatorDB's tsv_with_column_names_and_types
// output in O(1) memory, preserving arbitrary binary bytes in String/FixedString columns.
type tsvStreamReader struct {
	br  *bufio.Reader
	buf []byte
}

func newTSVStreamReader(r io.Reader) *tsvStreamReader {
	return &tsvStreamReader{
		br: bufio.NewReaderSize(r, 64*1024),
	}
}

// readLine reads the next '\n'-terminated line without the trailing '\n' (and
// strips a trailing '\r' if present). Returns (nil, io.EOF) cleanly at EOF.
func (t *tsvStreamReader) readLine() ([]byte, error) {
	t.buf = t.buf[:0]
	for {
		frag, err := t.br.ReadSlice('\n')
		t.buf = append(t.buf, frag...)
		if err == bufio.ErrBufferFull {
			continue
		}
		if err == io.EOF {
			if len(t.buf) == 0 {
				return nil, io.EOF
			}
			return stripLineEnding(t.buf), nil
		}
		if err != nil {
			return nil, err
		}
		return stripLineEnding(t.buf), nil
	}
}

func stripLineEnding(line []byte) []byte {
	if n := len(line); n > 0 && line[n-1] == '\n' {
		line = line[:n-1]
	}
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return line
}

// parseTSVHeaderLine splits and unescapes a header line (column names or SQL types).
func parseTSVHeaderLine(line []byte) []string {
	parts := bytes.Split(line, []byte{'\t'})
	out := make([]string, len(parts))
	for i, part := range parts {
		out[i] = string(unescapeTSVBytes(part, true))
	}
	return out
}

// parseTSVDataLine splits a TSV data row into cells in dst (reusing its backing array).
// Cells without escape sequences alias line directly (zero heap allocations per cell);
// Scan/Values/Map copy or parse cell.data before the next Next() overwrites line.
func parseTSVDataLine(line []byte, colTypes []ColumnType, dst []tsvCell) []tsvCell {
	expected := len(colTypes)
	if cap(dst) < expected {
		dst = make([]tsvCell, expected)
	} else {
		dst = dst[:expected]
	}

	colIdx := 0
	start := 0
	for i := 0; i <= len(line) && colIdx < expected; i++ {
		if i == len(line) || line[i] == '\t' {
			raw := line[start:i]
			if len(raw) == 2 && raw[0] == '\\' && raw[1] == 'N' {
				dst[colIdx] = tsvCell{data: nil, isNull: true}
			} else {
				dst[colIdx] = tsvCell{
					data:   unescapeTSVBytes(raw, colTypes[colIdx].stringTSVValue),
					isNull: false,
				}
			}
			colIdx++
			start = i + 1
		}
	}
	for ; colIdx < expected; colIdx++ {
		dst[colIdx] = tsvCell{isNull: true}
	}
	return dst
}

// unescapeTSVBytes mirrors coordinator-output/src/tsv.rs::push_tsv_escaped.
func unescapeTSVBytes(raw []byte, unescapeSingleQuote bool) []byte {
	if bytes.IndexByte(raw, '\\') < 0 {
		return raw
	}
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] == '\\' && i+1 < len(raw) {
			switch raw[i+1] {
			case '0':
				out = append(out, 0)
				i++
				continue
			case 'b':
				out = append(out, '\b')
				i++
				continue
			case 't':
				out = append(out, '\t')
				i++
				continue
			case 'n':
				out = append(out, '\n')
				i++
				continue
			case 'f':
				out = append(out, '\f')
				i++
				continue
			case 'r':
				out = append(out, '\r')
				i++
				continue
			case '\\':
				out = append(out, '\\')
				i++
				continue
			case '\'':
				if unescapeSingleQuote {
					out = append(out, '\'')
					i++
					continue
				}
			}
		}
		out = append(out, raw[i])
	}
	return out
}

// appendTSVEscaped encodes raw bytes for CoordinatorDB TSV input format.
func appendTSVEscaped(dst []byte, raw []byte) []byte {
	for _, b := range raw {
		switch b {
		case 0:
			dst = append(dst, '\\', '0')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\t':
			dst = append(dst, '\\', 't')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\\':
			dst = append(dst, '\\', '\\')
		default:
			dst = append(dst, b)
		}
	}
	return dst
}
