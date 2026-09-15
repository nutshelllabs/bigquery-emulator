package types

import (
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/goccy/go-zetasqlite"
	bigqueryv2 "google.golang.org/api/bigquery/v2"
)

// bigQueryJSONTimestampLayout is how BigQuery spells a TIMESTAMP in a JSON
// export: T separator, exactly six fractional digits, numeric offset rather
// than Z.
const bigQueryJSONTimestampLayout = "2006-01-02T15:04:05.000000-07:00"

// JSONExportValue converts the string form of a cell into the value BigQuery
// writes when exporting a row to JSON.
//
// Most types stay strings, including INT64 and NUMERIC, which BigQuery keeps as
// strings so that 64-bit and decimal precision survive consumers that parse
// JSON numbers as doubles. Only BOOL, FLOAT64 and JSON become native values.
func JSONExportValue(field *bigqueryv2.TableFieldSchema, v string) (interface{}, error) {
	switch Type(field.Type).FieldType() {
	case FieldBoolean:
		return strconv.ParseBool(v)
	case FieldFloat:
		return strconv.ParseFloat(v, 64)
	case FieldJSON:
		// Emit the document itself, not a quoted string of it. Numbers inside
		// it stay numbers; the INT64 rule applies to columns, not to values
		// within a JSON document.
		if !json.Valid([]byte(v)) {
			return nil, fmt.Errorf("column %s does not hold valid JSON", field.Name)
		}
		return json.RawMessage(v), nil
	case FieldTimestamp:
		t, err := zetasqlite.TimeFromTimestampValue(v)
		if err != nil {
			return nil, fmt.Errorf("failed to read timestamp for column %s: %w", field.Name, err)
		}
		return t.UTC().Format(bigQueryJSONTimestampLayout), nil
	}
	// INTEGER, NUMERIC, BIGNUMERIC, STRING, BYTES (base64), DATE, DATETIME and
	// TIME are all written as strings.
	return v, nil
}
