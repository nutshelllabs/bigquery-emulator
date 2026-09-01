package server

import (
	"encoding/csv"
	"fmt"
	"io"

	"github.com/goccy/bigquery-emulator/types"
	"github.com/goccy/go-json"
	bigqueryv2 "google.golang.org/api/bigquery/v2"
)

func csvDelimiterRune(fieldDelimiter string) rune {
	if fieldDelimiter == "" {
		return ','
	}
	if fieldDelimiter == `\t` {
		return '\t'
	}
	return []rune(fieldDelimiter)[0]
}

func readCSVRecords(reader io.Reader, fieldDelimiter string) ([][]string, error) {
	csvReader := csv.NewReader(reader)
	csvReader.Comma = csvDelimiterRune(fieldDelimiter)
	// Rows may legitimately have fewer/more fields than the first row when
	// AllowJaggedRows or IgnoreUnknownValues is set; field count is validated
	// against the schema instead.
	csvReader.FieldsPerRecord = -1
	return csvReader.ReadAll()
}

func columnsAndTypesFromSchema(schema *bigqueryv2.TableSchema) ([]*types.Column, map[string]*types.Column, map[string]types.Type, error) {
	if schema == nil || len(schema.Fields) == 0 {
		return nil, nil, nil, fmt.Errorf("schema must not be empty")
	}
	columns := make([]*types.Column, 0, len(schema.Fields))
	columnMap := make(map[string]*types.Column, len(schema.Fields))
	schemaTypes := make(map[string]types.Type, len(schema.Fields))
	for _, field := range schema.Fields {
		column := types.NewColumnWithSchema(field)
		columns = append(columns, column)
		columnMap[column.Name] = column
		schemaTypes[column.Name] = types.Type(field.Type)
	}
	return columns, columnMap, schemaTypes, nil
}

// csvParseOptions controls how CSV records are mapped onto a table schema.
type csvParseOptions struct {
	skipLeadingRows     int64
	allowJaggedRows     bool
	ignoreUnknownValues bool

	// headerRowAlwaysConsumed selects the load-job semantics, where the first
	// record is always dropped as a header row (even when it does not match the
	// schema) and SkipLeadingRows counts that header row.
	//
	// When false (external table reads), the header is auto-detected: leading
	// rows are skipped first and the next record is only consumed when every one
	// of its fields names a schema column.
	headerRowAlwaysConsumed bool

	// partitionValues are merged into every row. Columns named here are supplied
	// by the object path rather than the file, so they are excluded from the
	// default (headerless) column list.
	partitionValues map[string]interface{}
}

func dropLeadingRows(rows [][]string, n int) [][]string {
	if n <= 0 {
		return rows
	}
	if n >= len(rows) {
		return nil
	}
	return rows[n:]
}

// headerColumnsFor reports the columns named by record when every field of
// record names a column in the schema, i.e. when record is a header row.
func headerColumnsFor(record []string, columnMap map[string]*types.Column) ([]*types.Column, bool) {
	if len(record) == 0 {
		return nil, false
	}
	columns := make([]*types.Column, 0, len(record))
	for _, name := range record {
		column, exists := columnMap[name]
		if !exists {
			return nil, false
		}
		columns = append(columns, column)
	}
	return columns, true
}

func parseCSVRecordsWithSchema(
	csvRecords [][]string,
	schema *bigqueryv2.TableSchema,
	opts csvParseOptions,
) ([]*types.Column, types.Data, error) {
	schemaCols, columnMap, _, err := columnsAndTypesFromSchema(schema)
	if err != nil {
		return nil, nil, err
	}

	// Partition columns come from the object path, so a file without a header
	// row is expected to contain only the remaining columns, in schema order.
	columns := schemaCols
	if len(opts.partitionValues) > 0 {
		columns = make([]*types.Column, 0, len(schemaCols))
		for _, column := range schemaCols {
			if _, isPartition := opts.partitionValues[column.Name]; isPartition {
				continue
			}
			columns = append(columns, column)
		}
	}

	dataRows := csvRecords
	if opts.headerRowAlwaysConsumed {
		if len(dataRows) == 0 {
			return columns, nil, nil
		}
		if headerColumns, ok := headerColumnsFor(dataRows[0], columnMap); ok {
			columns = headerColumns
		}
		dataRows = dataRows[1:]
		// SkipLeadingRows counts the header row that was just consumed.
		dataRows = dropLeadingRows(dataRows, int(opts.skipLeadingRows)-1)
	} else {
		dataRows = dropLeadingRows(dataRows, int(opts.skipLeadingRows))
		if headerColumns, ok := headerColumnsFor(firstRow(dataRows), columnMap); ok {
			columns = headerColumns
			dataRows = dataRows[1:]
		}
	}

	data := types.Data{}
	for _, record := range dataRows {
		if len(record) > len(columns) {
			if !opts.ignoreUnknownValues {
				return nil, nil, fmt.Errorf("invalid column number: found broken row data: %v", record)
			}
			record = record[:len(columns)]
		}
		if len(record) < len(columns) && !opts.allowJaggedRows {
			return nil, nil, fmt.Errorf("invalid column number: found broken row data: %v", record)
		}

		rowData := map[string]interface{}{}
		for i, column := range columns {
			if i >= len(record) {
				rowData[column.Name] = nil
				continue
			}
			converted, err := convertCSVValue(record[i], column.Type)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to convert value %q for column %s: %w", record[i], column.Name, err)
			}
			rowData[column.Name] = converted
		}
		for key, value := range opts.partitionValues {
			rowData[key] = value
		}
		data = append(data, rowData)
	}
	return columns, data, nil
}

func firstRow(rows [][]string) []string {
	if len(rows) == 0 {
		return nil
	}
	return rows[0]
}

func parseJSONRowsWithSchema(reader io.Reader, schema *bigqueryv2.TableSchema, partitionValues map[string]interface{}) ([]*types.Column, types.Data, error) {
	columns, columnMap, _, err := columnsAndTypesFromSchema(schema)
	if err != nil {
		return nil, nil, err
	}
	decoder := json.NewDecoder(reader)
	decoder.UseNumber()
	normalizer := &uploadContentHandler{}

	data := types.Data{}
	for decoder.More() {
		row := map[string]interface{}{}
		if err := decoder.Decode(&row); err != nil {
			return nil, nil, err
		}
		normalizer.normalizeColumnNameForJSONData(columnMap, row)
		for key, value := range partitionValues {
			row[key] = value
		}
		data = append(data, row)
	}
	return columns, data, nil
}
