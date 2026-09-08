package server

import (
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	bigqueryv2 "google.golang.org/api/bigquery/v2"
)

func hiveTable(mode, sourceURIPrefix string, fields ...*bigqueryv2.TableFieldSchema) *bigqueryv2.Table {
	return &bigqueryv2.Table{
		TableReference: &bigqueryv2.TableReference{TableId: "t"},
		Schema:         &bigqueryv2.TableSchema{Fields: fields},
		ExternalDataConfiguration: &bigqueryv2.ExternalDataConfiguration{
			SourceFormat: "NEWLINE_DELIMITED_JSON",
			SourceUris:   []string{"gs://bucket/hive/*"},
			HivePartitioningOptions: &bigqueryv2.HivePartitioningOptions{
				Mode:            mode,
				SourceUriPrefix: sourceURIPrefix,
			},
		},
	}
}

func partitionValues(pairs ...string) []hivePartitionValue {
	values := make([]hivePartitionValue, 0, len(pairs)/2)
	for i := 0; i < len(pairs); i += 2 {
		values = append(values, hivePartitionValue{key: pairs[i], value: pairs[i+1]})
	}
	return values
}

func fieldPairs(fields []*bigqueryv2.TableFieldSchema) []string {
	out := make([]string, 0, len(fields))
	for _, field := range fields {
		out = append(out, field.Name+":"+field.Type)
	}
	return out
}

func TestParseHivePartitionValuesFromPath(t *testing.T) {
	got, err := parseHivePartitionValuesFromPath("dt=2024-01-01/country=US/part-000.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	// Path order decides the order the columns are appended to the schema.
	want := partitionValues("dt", "2024-01-01", "country", "US")
	if diff := cmp.Diff(want, got, cmp.AllowUnexported(hivePartitionValue{})); diff != "" {
		t.Errorf("(-want +got):\n%s", diff)
	}
}

func TestInferHivePartitionFieldType(t *testing.T) {
	for _, test := range []struct {
		name   string
		values []string
		want   string
	}{
		{name: "integers", values: []string{"1", "2026", "-3"}, want: "INTEGER"},
		{name: "dates", values: []string{"2024-01-01", "2024-12-31"}, want: "DATE"},
		{name: "timestamps", values: []string{"2024-01-01T10:00:00Z"}, want: "TIMESTAMP"},
		{name: "strings", values: []string{"eu", "us"}, want: "STRING"},
		{name: "mixed falls back to string", values: []string{"1", "eu"}, want: "STRING"},
		{name: "integer wins over timestamp for digits", values: []string{"20240101"}, want: "INTEGER"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := inferHivePartitionFieldType(test.values); got != test.want {
				t.Errorf("got %s, want %s", got, test.want)
			}
		})
	}
}

func TestInferHivePartitionFields(t *testing.T) {
	for _, test := range []struct {
		name            string
		mode            string
		sourceURIPrefix string
		objects         [][]hivePartitionValue
		want            []string
		wantErr         string
	}{
		{
			name: "auto infers a type per key",
			mode: "AUTO",
			objects: [][]hivePartitionValue{
				partitionValues("dt", "2024-01-01", "id", "7", "region", "eu"),
				partitionValues("dt", "2024-01-02", "id", "8", "region", "us"),
			},
			want: []string{"dt:DATE", "id:INTEGER", "region:STRING"},
		},
		{
			name: "strings mode types everything as string",
			mode: "STRINGS",
			objects: [][]hivePartitionValue{
				partitionValues("dt", "2024-01-01", "id", "7"),
			},
			want: []string{"dt:STRING", "id:STRING"},
		},
		{
			name:            "custom mode takes names and types from the prefix",
			mode:            "CUSTOM",
			sourceURIPrefix: "gs://bucket/hive/{dt:DATE}/{country:STRING}",
			objects: [][]hivePartitionValue{
				partitionValues("dt", "2024-01-01", "country", "US"),
			},
			want: []string{"dt:DATE", "country:STRING"},
		},
		{
			name:            "custom mode rejects a layout that does not match the prefix",
			mode:            "CUSTOM",
			sourceURIPrefix: "gs://bucket/hive/{dt:DATE}",
			objects: [][]hivePartitionValue{
				partitionValues("other", "1"),
			},
			wantErr: "do not match the object layout",
		},
		{
			name:            "custom mode rejects an unknown type",
			mode:            "CUSTOM",
			sourceURIPrefix: "gs://bucket/hive/{dt:BOOL}",
			objects: [][]hivePartitionValue{
				partitionValues("dt", "1"),
			},
			wantErr: "unsupported hive partition key type",
		},
		{
			name: "inconsistent layouts are rejected",
			mode: "AUTO",
			objects: [][]hivePartitionValue{
				partitionValues("dt", "2024-01-01"),
				partitionValues("dt", "2024-01-02", "region", "eu"),
			},
			wantErr: "inconsistent hive partition layout",
		},
		{
			name:    "nothing to infer from",
			mode:    "AUTO",
			objects: nil,
			wantErr: "without any source object",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := inferHivePartitionFields(hiveTable(test.mode, test.sourceURIPrefix), test.objects)
			if test.wantErr != "" {
				if err == nil {
					t.Fatalf("expected error containing %q but got nil", test.wantErr)
				}
				if !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("expected error containing %q, got %v", test.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(test.want, fieldPairs(got)); diff != "" {
				t.Errorf("(-want +got):\n%s", diff)
			}
		})
	}
}

func TestSchemaWithHivePartitionFields(t *testing.T) {
	schema := &bigqueryv2.TableSchema{Fields: []*bigqueryv2.TableFieldSchema{
		{Name: "id", Type: "STRING"},
		{Name: "payload", Type: "STRING"},
	}}
	inferred := []*bigqueryv2.TableFieldSchema{
		{Name: "dt", Type: "DATE"},
		{Name: "region", Type: "STRING"},
	}

	merged, err := schemaWithHivePartitionFields(schema, inferred)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"id:STRING", "payload:STRING", "dt:DATE", "region:STRING"}
	if diff := cmp.Diff(want, fieldPairs(merged.Fields)); diff != "" {
		t.Errorf("(-want +got):\n%s", diff)
	}
	// The supplied schema must not be modified in place.
	if len(schema.Fields) != 2 {
		t.Errorf("supplied schema was mutated: %v", fieldPairs(schema.Fields))
	}

	// Cloud BigQuery derives the partition columns itself, so declaring one is
	// an error rather than something to merge.
	declared := &bigqueryv2.TableSchema{Fields: []*bigqueryv2.TableFieldSchema{
		{Name: "id", Type: "STRING"},
		{Name: "Region", Type: "STRING"},
	}}
	_, err = schemaWithHivePartitionFields(declared, inferred)
	if err == nil {
		t.Fatal("expected error but got nil")
	}
	// Matching is case-insensitive, and the error names the declared spelling.
	if !strings.Contains(err.Error(), "Region") {
		t.Errorf("expected the error to name the conflicting column, got %v", err)
	}
	if !strings.Contains(err.Error(), "must not be declared in the table schema") {
		t.Errorf("unexpected error: %v", err)
	}
}
