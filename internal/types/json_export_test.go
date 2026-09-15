package types

import (
	"encoding/json"
	"testing"

	bigqueryv2 "google.golang.org/api/bigquery/v2"
)

func field(name, typ string, sub ...*bigqueryv2.TableFieldSchema) *bigqueryv2.TableFieldSchema {
	return &bigqueryv2.TableFieldSchema{Name: name, Type: typ, Fields: sub}
}

// Expected output captured from Cloud BigQuery, exporting one row of every type
// with EXPORT DATA ... format='JSON'. Most types stay strings; only BOOL,
// FLOAT64 and JSON are native. NULL columns are left out, and fields keep
// schema order rather than being sorted.
func TestTableRowJSONValueMatchesBigQuery(t *testing.T) {
	row := &TableRow{F: []*TableCell{
		{Name: "int_small", V: "1"},
		{Name: "int_max", V: "9223372036854775807"},
		{Name: "float_col", V: "1.5"},
		{Name: "bool_col", V: "true"},
		{Name: "numeric_col", V: "1.23"},
		{Name: "str_escapes", V: "angle <b> & amp"},
		{Name: "bytes_col", V: "YWJj"},
		{Name: "date_col", V: "2024-01-02"},
		{Name: "ts_col", V: "1704164645.123456"},
		{Name: "json_col", V: `{"a":1,"big":9223372036854775807}`},
		{Name: "struct_col", V: TableRow{F: []*TableCell{
			{Name: "n", V: "7"},
			{Name: "s", V: "x"},
			{Name: "arr", V: []*TableCell{{V: "1"}, {V: "2"}}},
		}}},
		{Name: "int_array", V: []*TableCell{{V: "1"}, {V: "2"}, {V: "3"}}},
		{Name: "struct_array", V: []*TableCell{
			{V: TableRow{F: []*TableCell{{Name: "n", V: "8"}}}},
		}},
		{Name: "null_int", V: nil},
	}}
	schema := []*bigqueryv2.TableFieldSchema{
		field("int_small", "INTEGER"),
		field("int_max", "INTEGER"),
		field("float_col", "FLOAT"),
		field("bool_col", "BOOLEAN"),
		field("numeric_col", "NUMERIC"),
		field("str_escapes", "STRING"),
		field("bytes_col", "BYTES"),
		field("date_col", "DATE"),
		field("ts_col", "TIMESTAMP"),
		field("json_col", "JSON"),
		field("struct_col", "RECORD", field("n", "INTEGER"), field("s", "STRING"), field("arr", "INTEGER")),
		field("int_array", "INTEGER"),
		field("struct_array", "RECORD", field("n", "INTEGER")),
		field("null_int", "INTEGER"),
	}

	value, err := row.JSONValue(schema)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}

	want := `{"int_small":"1","int_max":"9223372036854775807","float_col":1.5,"bool_col":true,` +
		`"numeric_col":"1.23","str_escapes":"angle \u003cb\u003e \u0026 amp","bytes_col":"YWJj",` +
		`"date_col":"2024-01-02","ts_col":"2024-01-02T03:04:05.123456+00:00",` +
		`"json_col":{"a":1,"big":9223372036854775807},` +
		`"struct_col":{"n":"7","s":"x","arr":["1","2"]},"int_array":["1","2","3"],` +
		`"struct_array":[{"n":"8"}]}`
	if got := string(encoded); got != want {
		t.Errorf("\n got: %s\nwant: %s", got, want)
	}
}

func TestTableRowJSONValueErrors(t *testing.T) {
	t.Run("unknown column", func(t *testing.T) {
		row := &TableRow{F: []*TableCell{{Name: "nope", V: "1"}}}
		if _, err := row.JSONValue([]*bigqueryv2.TableFieldSchema{field("id", "INTEGER")}); err == nil {
			t.Fatal("expected error but got nil")
		}
	})
	t.Run("malformed json column", func(t *testing.T) {
		row := &TableRow{F: []*TableCell{{Name: "j", V: "{not json"}}}
		if _, err := row.JSONValue([]*bigqueryv2.TableFieldSchema{field("j", "JSON")}); err == nil {
			t.Fatal("expected error but got nil")
		}
	})
}
