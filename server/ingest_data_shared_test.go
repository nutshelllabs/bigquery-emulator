package server

import (
	"testing"

	"github.com/goccy/bigquery-emulator/types"
	"github.com/google/go-cmp/cmp"
	bigqueryv2 "google.golang.org/api/bigquery/v2"
)

func testSchema() *bigqueryv2.TableSchema {
	return &bigqueryv2.TableSchema{
		Fields: []*bigqueryv2.TableFieldSchema{
			{Name: "id", Type: "INTEGER"},
			{Name: "name", Type: "STRING"},
			{Name: "foo", Type: "INTEGER"},
			{Name: "bar", Type: "STRING"},
		},
	}
}

func columnNames(columns []*types.Column) []string {
	names := make([]string, 0, len(columns))
	for _, column := range columns {
		names = append(names, column.Name)
	}
	return names
}

func TestParseCSVRecordsWithSchema(t *testing.T) {
	partitionValues := map[string]interface{}{"foo": int64(11), "bar": "aa"}

	for _, test := range []struct {
		name        string
		records     [][]string
		opts        csvParseOptions
		wantColumns []string
		wantData    types.Data
		wantErr     bool
	}{
		{
			name:        "external table with header row",
			records:     [][]string{{"id", "name"}, {"1", "a"}, {"2", "b"}},
			opts:        csvParseOptions{partitionValues: partitionValues},
			wantColumns: []string{"id", "name"},
			wantData: types.Data{
				{"id": int64(1), "name": "a", "foo": int64(11), "bar": "aa"},
				{"id": int64(2), "name": "b", "foo": int64(11), "bar": "aa"},
			},
		},
		{
			// Regression: a headerless external CSV must not lose its first row,
			// and its columns are the schema minus the partition columns.
			name:        "external table without header row",
			records:     [][]string{{"1", "a"}, {"2", "b"}},
			opts:        csvParseOptions{partitionValues: partitionValues},
			wantColumns: []string{"id", "name"},
			wantData: types.Data{
				{"id": int64(1), "name": "a", "foo": int64(11), "bar": "aa"},
				{"id": int64(2), "name": "b", "foo": int64(11), "bar": "aa"},
			},
		},
		{
			name:    "external table skips leading rows before header detection",
			records: [][]string{{"junk", "junk"}, {"id", "name"}, {"1", "a"}},
			opts: csvParseOptions{
				skipLeadingRows: 1,
				partitionValues: partitionValues,
			},
			wantColumns: []string{"id", "name"},
			wantData: types.Data{
				{"id": int64(1), "name": "a", "foo": int64(11), "bar": "aa"},
			},
		},
		{
			name:        "external table with only a header row",
			records:     [][]string{{"id", "name"}},
			opts:        csvParseOptions{partitionValues: partitionValues},
			wantColumns: []string{"id", "name"},
			wantData:    types.Data{},
		},
		{
			name:        "load job always consumes the first row",
			records:     [][]string{{"id", "name", "foo", "bar"}, {"1", "a", "11", "aa"}},
			opts:        csvParseOptions{headerRowAlwaysConsumed: true},
			wantColumns: []string{"id", "name", "foo", "bar"},
			wantData: types.Data{
				{"id": int64(1), "name": "a", "foo": int64(11), "bar": "aa"},
			},
		},
		{
			name:    "load job SkipLeadingRows counts the header row",
			records: [][]string{{"id", "name", "foo", "bar"}, {"junk", "junk", "junk", "junk"}, {"1", "a", "11", "aa"}},
			opts: csvParseOptions{
				skipLeadingRows:         2,
				headerRowAlwaysConsumed: true,
			},
			wantColumns: []string{"id", "name", "foo", "bar"},
			wantData: types.Data{
				{"id": int64(1), "name": "a", "foo": int64(11), "bar": "aa"},
			},
		},
		{
			name:        "row with too few fields is rejected",
			records:     [][]string{{"1"}},
			opts:        csvParseOptions{partitionValues: partitionValues},
			wantColumns: nil,
			wantErr:     true,
		},
		{
			name:        "row with too few fields is padded when jagged rows are allowed",
			records:     [][]string{{"1"}},
			opts:        csvParseOptions{allowJaggedRows: true, partitionValues: partitionValues},
			wantColumns: []string{"id", "name"},
			wantData: types.Data{
				{"id": int64(1), "name": nil, "foo": int64(11), "bar": "aa"},
			},
		},
		{
			name:        "extra fields are dropped when unknown values are ignored",
			records:     [][]string{{"1", "a", "extra"}},
			opts:        csvParseOptions{ignoreUnknownValues: true, partitionValues: partitionValues},
			wantColumns: []string{"id", "name"},
			wantData: types.Data{
				{"id": int64(1), "name": "a", "foo": int64(11), "bar": "aa"},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			columns, data, err := parseCSVRecordsWithSchema(test.records, testSchema(), test.opts)
			if test.wantErr {
				if err == nil {
					t.Fatal("expected error but got nil")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(test.wantColumns, columnNames(columns)); diff != "" {
				t.Errorf("columns (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(test.wantData, data); diff != "" {
				t.Errorf("data (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHivePartitionPath(t *testing.T) {
	for _, test := range []struct {
		name      string
		objectURI string
		path      string
		options   *bigqueryv2.HivePartitioningOptions
		want      string
		wantErr   bool
	}{
		{
			name:      "no prefix scans the whole object path",
			objectURI: "gs://bucket/hive/foo=1/bar=a/data.jsonl",
			path:      "hive/foo=1/bar=a/data.jsonl",
			options:   &bigqueryv2.HivePartitioningOptions{Mode: "AUTO"},
			want:      "hive/foo=1/bar=a/data.jsonl",
		},
		{
			name:      "prefix is stripped before parsing",
			objectURI: "gs://bucket/warehouse/v=2/hive/foo=1/bar=a/data.jsonl",
			path:      "warehouse/v=2/hive/foo=1/bar=a/data.jsonl",
			options: &bigqueryv2.HivePartitioningOptions{
				Mode:            "AUTO",
				SourceUriPrefix: "gs://bucket/warehouse/v=2/hive",
			},
			want: "foo=1/bar=a/data.jsonl",
		},
		{
			name:      "custom mode prefix is cut at the key schema",
			objectURI: "gs://bucket/hive/foo=1/bar=a/data.jsonl",
			path:      "hive/foo=1/bar=a/data.jsonl",
			options: &bigqueryv2.HivePartitioningOptions{
				Mode:            "CUSTOM",
				SourceUriPrefix: "gs://bucket/hive/{foo:INTEGER}/{bar:STRING}",
			},
			want: "foo=1/bar=a/data.jsonl",
		},
		{
			name:      "object outside the prefix is an error",
			objectURI: "gs://bucket/other/foo=1/data.jsonl",
			path:      "other/foo=1/data.jsonl",
			options: &bigqueryv2.HivePartitioningOptions{
				Mode:            "AUTO",
				SourceUriPrefix: "gs://bucket/hive",
			},
			wantErr: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := hivePartitionPath(test.objectURI, test.path, test.options)
			if test.wantErr {
				if err == nil {
					t.Fatal("expected error but got nil")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Errorf("got %q, want %q", got, test.want)
			}
		})
	}
}
