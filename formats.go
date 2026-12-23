package coordinatordb

// Format identifies one of CoordinatorDB's 23 built-in input/output data formats.
//
// Use these typed constants with [Executor.Export], [Executor.Insert],
// [WithInsertFormat], and [WithBatchFormat] for
// full IDE autocomplete and compile-time safety.
type Format string

const (
	// FormatTable renders box-drawn ASCII tables with headers and aligned columns (output only).
	FormatTable Format = "table"

	// FormatTSV is tab-separated values without a header row.
	FormatTSV Format = "tsv"

	// FormatTSVWithNames is TSV with a column-name header row.
	FormatTSVWithNames Format = "tsv_with_column_names"

	// FormatTSVWithNamesAndTypes is TSV with column-name and SQL-type header rows.
	FormatTSVWithNamesAndTypes Format = "tsv_with_column_names_and_types"

	// FormatOneFieldPerLine renders vertical "Row N:" blocks with one column per line (output only).
	FormatOneFieldPerLine Format = "one_field_per_line"

	// FormatJSONLines is newline-delimited JSON objects (NDJSON).
	FormatJSONLines Format = "json_lines"

	// FormatCSV is comma-separated values without headers.
	FormatCSV Format = "csv"

	// FormatCSVWithNames is CSV with a column-name header row.
	FormatCSVWithNames Format = "csv_with_column_names"

	// FormatCSVWithNamesAndTypes is CSV with column-name and SQL-type header rows.
	FormatCSVWithNamesAndTypes Format = "csv_with_column_names_and_types"

	// FormatParquet is Apache Parquet columnar file format.
	FormatParquet Format = "parquet"

	// FormatArrowFile is seekable Apache Arrow IPC file format.
	FormatArrowFile Format = "arrow_file"

	// FormatArrowStream is streaming Apache Arrow IPC batch format.
	FormatArrowStream Format = "arrow_stream"

	// FormatBinaryRows is compact binary rows without headers (input only; requires explicit schema).
	FormatBinaryRows Format = "binary_rows"

	// FormatBinaryRowsWithNames is compact binary rows with a column-name header.
	FormatBinaryRowsWithNames Format = "binary_rows_with_column_names"

	// FormatBinaryRowsWithNamesAndTypes is compact binary rows with name and type headers.
	FormatBinaryRowsWithNamesAndTypes Format = "binary_rows_with_column_names_and_types"

	// FormatBinaryColumnBlocks is self-describing uncompressed columnar blocks.
	FormatBinaryColumnBlocks Format = "binary_column_blocks"

	// FormatChart renders an inline SVG chart (output only).
	FormatChart Format = "chart"

	// FormatNumPy is single-column NumPy .npy array format.
	FormatNumPy Format = "numpy"

	// FormatMessagePack is one MessagePack array per row.
	FormatMessagePack Format = "message_pack"

	// FormatProtobuf is length-delimited Protocol Buffers messages.
	FormatProtobuf Format = "protobuf"

	// FormatRegexp parses lines using a regular expression pattern (input only).
	FormatRegexp Format = "regexp"

	// FormatXLSX is Microsoft Excel Open XML (.xlsx) workbook format.
	FormatXLSX Format = "xlsx"

	// FormatSQLValues is parenthesized SQL VALUES tuples used for streaming INSERTs (input only).
	FormatSQLValues Format = "sql_values"
)

// AllFormats returns all 23 built-in CoordinatorDB formats in canonical name order.
func AllFormats() []Format {
	return []Format{
		FormatArrowFile,
		FormatArrowStream,
		FormatBinaryColumnBlocks,
		FormatBinaryRows,
		FormatBinaryRowsWithNames,
		FormatBinaryRowsWithNamesAndTypes,
		FormatChart,
		FormatCSV,
		FormatCSVWithNames,
		FormatCSVWithNamesAndTypes,
		FormatJSONLines,
		FormatMessagePack,
		FormatNumPy,
		FormatOneFieldPerLine,
		FormatParquet,
		FormatProtobuf,
		FormatRegexp,
		FormatSQLValues,
		FormatTable,
		FormatTSV,
		FormatTSVWithNames,
		FormatTSVWithNamesAndTypes,
		FormatXLSX,
	}
}

// String returns the CoordinatorDB SQL format name.
func (f Format) String() string {
	return string(f)
}

// IsInput reports whether CoordinatorDB accepts this format for INSERT / file input.
func (f Format) IsInput() bool {
	switch f {
	case FormatTable, FormatOneFieldPerLine, FormatChart, "":
		return false
	default:
		return true
	}
}

// IsOutput reports whether CoordinatorDB can render query results in this format.
func (f Format) IsOutput() bool {
	switch f {
	case FormatBinaryRows, FormatRegexp, FormatSQLValues, "":
		return false
	default:
		return true
	}
}
