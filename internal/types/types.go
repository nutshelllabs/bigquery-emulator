package types

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/goccy/bigquery-emulator/types"
	"github.com/goccy/go-zetasqlite"
	bigqueryv2 "google.golang.org/api/bigquery/v2"
)

type TableType string

const (
	DefaultTableType          TableType = "TABLE"
	ViewTableType             TableType = "VIEW"
	ExternalTableType         TableType = "EXTERNAL"
	MaterializedViewTableType TableType = "MATERIALIZED_VIEW"
	SnapshotTableType         TableType = "SNAPSHOT"
)

type (
	GetQueryResultsResponse struct {
		JobReference *bigqueryv2.JobReference `json:"jobReference"`
		Schema       *bigqueryv2.TableSchema  `json:"schema"`
		Rows         []*TableRow              `json:"rows,omitempty"`
		TotalRows    uint64                   `json:"totalRows,string"`
		JobComplete  bool                     `json:"jobComplete"`
		TotalBytes   uint64                   `json:"-"`
	}

	QueryResponse struct {
		JobReference   *bigqueryv2.JobReference   `json:"jobReference"`
		Schema         *bigqueryv2.TableSchema    `json:"schema"`
		Rows           []*TableRow                `json:"rows"`
		TotalRows      uint64                     `json:"totalRows,string"`
		JobComplete    bool                       `json:"jobComplete"`
		TotalBytes     int64                      `json:"-"`
		ChangedCatalog *zetasqlite.ChangedCatalog `json:"-"`
	}

	TableDataList struct {
		Rows      []*TableRow `json:"rows"`
		TotalRows uint64      `json:"totalRows,string"`
	}

	TableRow struct {
		F []*TableCell `json:"f,omitempty"`
	}

	// Redefines the TableCell type to return null explicitly
	// because TableCell for bigqueryv2 is omitted if V is nil,
	TableCell struct {
		V     interface{} `json:"v"`
		Bytes int64       `json:"-"`
		Name  string      `json:"-"`
	}
)

func (r *TableRow) Data() (map[string]interface{}, error) {
	rowMap := map[string]interface{}{}
	for _, cell := range r.F {
		v, err := cell.Data()
		if err != nil {
			return nil, err
		}
		rowMap[cell.Name] = v
	}
	return rowMap, nil
}

// JSONObject is a JSON object that keeps its fields in schema order, the way
// BigQuery writes an exported row. A Go map would sort them alphabetically.
type JSONObject struct {
	keys   []string
	values []interface{}
}

func (o *JSONObject) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, key := range o.keys {
		if i > 0 {
			buf.WriteByte(',')
		}
		encodedKey, err := json.Marshal(key)
		if err != nil {
			return nil, err
		}
		buf.Write(encodedKey)
		buf.WriteByte(':')
		encodedValue, err := json.Marshal(o.values[i])
		if err != nil {
			return nil, err
		}
		buf.Write(encodedValue)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// JSONValue converts a row into what BigQuery writes when exporting to JSON.
// Data() cannot do this: it has no schema, so every scalar stays a string and
// a JSON column comes out quoted.
func (r *TableRow) JSONValue(fields []*bigqueryv2.TableFieldSchema) (*JSONObject, error) {
	fieldByName := make(map[string]*bigqueryv2.TableFieldSchema, len(fields))
	for _, field := range fields {
		fieldByName[field.Name] = field
	}

	obj := &JSONObject{}
	for _, cell := range r.F {
		field, ok := fieldByName[cell.Name]
		if !ok {
			return nil, fmt.Errorf("field %q not found in schema", cell.Name)
		}
		v, err := cell.JSONValue(field)
		if err != nil {
			return nil, err
		}
		// BigQuery leaves NULL columns out of the exported object entirely.
		if v == nil {
			continue
		}
		obj.keys = append(obj.keys, cell.Name)
		obj.values = append(obj.values, v)
	}
	return obj, nil
}

func (c *TableCell) JSONValue(field *bigqueryv2.TableFieldSchema) (interface{}, error) {
	switch v := c.V.(type) {
	case TableRow:
		return v.JSONValue(field.Fields)
	case []*TableCell:
		ret := make([]interface{}, 0, len(v))
		for _, elem := range v {
			value, err := elem.JSONValue(field)
			if err != nil {
				return nil, err
			}
			ret = append(ret, value)
		}
		return ret, nil
	default:
		if v == nil {
			return nil, nil
		}
		text, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("failed to cast to string from %v", v)
		}
		return types.JSONExportValue(field, text)
	}
}

func (r *TableRow) AVROValue(fields []*types.AVROFieldSchema) (map[string]interface{}, error) {
	// Create a map of field names to schemas for efficient lookup
	// This is necessary because r.F may have fields in a different order than the schema
	fieldSchemaMap := make(map[string]*types.AVROFieldSchema, len(fields))
	for _, field := range fields {
		fieldSchemaMap[field.Name] = field
	}

	rowMap := map[string]interface{}{}
	for _, cell := range r.F {
		fieldSchema, ok := fieldSchemaMap[cell.Name]
		if !ok {
			return nil, fmt.Errorf("field %q not found in schema", cell.Name)
		}
		v, err := cell.AVROValue(fieldSchema)
		if err != nil {
			return nil, err
		}
		rowMap[cell.Name] = v
	}
	return rowMap, nil
}

func (c *TableCell) Data() (interface{}, error) {
	switch v := c.V.(type) {
	case TableRow:
		return v.Data()
	case []*TableCell:
		ret := make([]interface{}, 0, len(v))
		for _, vv := range v {
			data, err := vv.Data()
			if err != nil {
				return nil, err
			}
			ret = append(ret, data)
		}
		return ret, nil
	default:
		if v == nil {
			return nil, nil
		}
		text, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("failed to cast to string from %s", v)
		}
		return text, nil
	}
}

func (c *TableCell) AVROValue(schema *types.AVROFieldSchema) (interface{}, error) {
	switch v := c.V.(type) {
	case TableRow:
		fields := types.TableFieldSchemasToAVRO(schema.Type.TypeSchema.Fields)
		structValue, err := v.AVROValue(fields)
		if err != nil {
			return nil, err
		}
		// For nullable structs (not REQUIRED mode), wrap in union format
		if types.Mode(schema.Type.TypeSchema.Mode) != types.RequiredMode {
			return map[string]interface{}{schema.Type.Key(): structValue}, nil
		}
		return structValue, nil
	case []*TableCell:
		ret := make([]interface{}, 0, len(v))
		// For repeated fields, we need to create an element schema that represents
		// the individual array elements, not the parent array field
		// In AVRO, array elements are REQUIRED (not wrapped in unions), but their
		// inner fields can be nullable
		elementSchema := &types.AVROFieldSchema{
			Name: schema.Name,
			Type: &types.AVROType{
				TypeSchema: &bigqueryv2.TableFieldSchema{
					Name:   schema.Type.TypeSchema.Name,
					Type:   schema.Type.TypeSchema.Type,
					Mode:   "REQUIRED", // Array elements themselves are required, not nullable unions
					Fields: schema.Type.TypeSchema.Fields,
				},
				Namespace: schema.Type.Namespace, // Preserve namespace for nested records
			},
		}
		for _, vv := range v {
			avrov, err := vv.AVROValue(elementSchema)
			if err != nil {
				return nil, err
			}
			ret = append(ret, avrov)
		}
		return ret, nil
	default:
		if v == nil {
			return map[string]interface{}{schema.Type.Key(): nil}, nil
		}
		text, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("failed to cast to string from %s", v)
		}
		// Use AVROPrimitiveValue for AVRO encoding (returns AVRO primitive types)
		// instead of CastValue (which returns Go native types)
		value, err := schema.Type.AVROPrimitiveValue(text)
		if err != nil {
			return nil, err
		}
		if types.Mode(schema.Type.TypeSchema.Mode) == types.RequiredMode {
			return value, nil
		}
		return map[string]interface{}{schema.Type.Key(): value}, nil
	}
}

func (r *TableRow) AppendValueToARROWBuilder(builder *array.RecordBuilder) error {
	for idx, cell := range r.F {
		if err := cell.AppendValueToARROWBuilder(builder.Field(idx)); err != nil {
			return err
		}
	}
	return nil
}

func (r *TableRow) appendValueToARROWBuilder(builder *array.StructBuilder) error {
	for idx, cell := range r.F {
		if err := cell.AppendValueToARROWBuilder(builder.FieldBuilder(idx)); err != nil {
			return err
		}
	}
	return nil
}

func (c *TableCell) AppendValueToARROWBuilder(builder array.Builder) error {
	switch v := c.V.(type) {
	case TableRow:
		b, ok := builder.(*array.StructBuilder)
		if !ok {
			return fmt.Errorf("failed to convert to struct builder from %T", builder)
		}
		b.Append(true)
		return v.appendValueToARROWBuilder(b)
	case []*TableCell:
		listBuilder, ok := builder.(*array.ListBuilder)
		if !ok {
			return fmt.Errorf("failed to convert to list builder from %T", builder)
		}
		// Append once per row (list), not per element
		listBuilder.Append(true)
		b := listBuilder.ValueBuilder()
		for _, vv := range v {
			if err := vv.AppendValueToARROWBuilder(b); err != nil {
				return err
			}
		}
		return nil
	default:
		if v == nil {
			return types.AppendValueToARROWBuilder(nil, builder)
		}
		text, ok := v.(string)
		if !ok {
			return fmt.Errorf("failed to cast to string from %s", v)
		}
		return types.AppendValueToARROWBuilder(&text, builder)
	}
}

func Format(schema *bigqueryv2.TableSchema, rows []*TableRow, useInt64Timestamp bool) []*TableRow {
	if !useInt64Timestamp {
		return rows
	}
	formattedRows := make([]*TableRow, 0, len(rows))
	for _, row := range rows {
		cells := make([]*TableCell, 0, len(row.F))
		for colIdx, cell := range row.F {
			if schema.Fields[colIdx].Type == "TIMESTAMP" && cell.V != nil {
				t, _ := zetasqlite.TimeFromTimestampValue(cell.V.(string))
				cells = append(cells, &TableCell{
					V: fmt.Sprint(t.UnixMicro()),
				})
			} else {
				cells = append(cells, cell)
			}
		}
		formattedRows = append(formattedRows, &TableRow{
			F: cells,
		})
	}
	return formattedRows
}
