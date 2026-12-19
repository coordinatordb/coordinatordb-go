package coordinatordb

// Format identifies one of CoordinatorDB's built-in input/output data formats.
//
// Use these typed constants with [Client.Export], [Client.InsertReader], and
// [WithFormat] for full IDE autocomplete and compile-time safety.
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

	// FormatBinaryRowsWithNames is compact binary rows with a column-name header.
	FormatBinaryRowsWithNames Format = "binary_rows_with_column_names"

	// FormatBinaryRowsWithNamesAndTypes is compact binary rows with name and type headers.
	FormatBinaryRowsWithNamesAndTypes Format = "binary_rows_with_column_names_and_types"

	// FormatBinaryColumnBlocks is self-describing uncompressed columnar blocks.
	FormatBinaryColumnBlocks Format = "binary_column_blocks"

	// FormatNumPy is single-column NumPy .npy array format.
	FormatNumPy Format = "numpy"

	// FormatMessagePack is one MessagePack array per row.
	FormatMessagePack Format = "message_pack"

	// FormatProtobuf is length-delimited Protocol Buffers messages.
	FormatProtobuf Format = "protobuf"

	// FormatXLSX is Microsoft Excel Open XML (.xlsx) workbook format.
	FormatXLSX Format = "xlsx"

	// FormatSQLValues is parenthesized SQL VALUES tuples used for streaming INSERTs.
	FormatSQLValues Format = "sql_values"
)

// String returns the CoordinatorDB SQL format name.
func (f Format) String() string {
	return string(f)
}
