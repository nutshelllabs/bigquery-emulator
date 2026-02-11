package server

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"cloud.google.com/go/storage"
	"github.com/goccy/bigquery-emulator/internal/connection"
	"github.com/goccy/bigquery-emulator/internal/metadata"
	"github.com/goccy/bigquery-emulator/types"
	"github.com/goccy/go-json"
	bigqueryv2 "google.golang.org/api/bigquery/v2"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

type hiveGCSObject struct {
	bucket string
	path   string
	uri    string
}

func isHivePartitionedTable(table *bigqueryv2.Table) bool {
	return table != nil &&
		table.ExternalDataConfiguration != nil &&
		table.ExternalDataConfiguration.HivePartitioningOptions != nil
}

func validateHivePartitionedExternalTable(table *bigqueryv2.Table) error {
	if !isHivePartitionedTable(table) {
		return fmt.Errorf("hive partitioning options require externalDataConfiguration")
	}
	if table.View != nil {
		return fmt.Errorf("hive partitioning is only supported for external tables")
	}
	if table.TableReference == nil || table.TableReference.TableId == "" {
		return fmt.Errorf("hive partitioned external table requires tableReference.tableId")
	}
	if table.Schema == nil || len(table.Schema.Fields) == 0 {
		return fmt.Errorf("hive partitioned external table requires an explicit schema")
	}
	if len(table.ExternalDataConfiguration.SourceUris) == 0 {
		return fmt.Errorf("hive partitioned external table requires at least one source URI")
	}
	for _, uri := range table.ExternalDataConfiguration.SourceUris {
		if !strings.HasPrefix(uri, gcsURIPrefix) {
			return fmt.Errorf("hive partitioned external table source uri must start with gs://: %s", uri)
		}
	}
	sourceFormat := strings.ToUpper(table.ExternalDataConfiguration.SourceFormat)
	if sourceFormat == "" {
		sourceFormat = "NEWLINE_DELIMITED_JSON"
	}
	switch sourceFormat {
	case "NEWLINE_DELIMITED_JSON", "CSV":
	default:
		return fmt.Errorf("hive partitioned external table only supports NEWLINE_DELIMITED_JSON and CSV source formats")
	}
	return nil
}

func hiveTableCacheKey(projectID, datasetID, tableID string) string {
	return fmt.Sprintf("%s.%s.%s", projectID, datasetID, tableID)
}

func (s *Server) getHiveIngestedFiles(tableKey string) map[string]struct{} {
	s.hiveIngestedFilesMu.RLock()
	defer s.hiveIngestedFilesMu.RUnlock()
	files := map[string]struct{}{}
	for file := range s.hiveIngestedFiles[tableKey] {
		files[file] = struct{}{}
	}
	return files
}

func (s *Server) applyHiveIngestUpdates(tableKey string, reset bool, files []string) {
	s.hiveIngestedFilesMu.Lock()
	defer s.hiveIngestedFilesMu.Unlock()
	if reset {
		s.hiveIngestedFiles[tableKey] = map[string]struct{}{}
	}
	if _, exists := s.hiveIngestedFiles[tableKey]; !exists {
		s.hiveIngestedFiles[tableKey] = map[string]struct{}{}
	}
	for _, file := range files {
		s.hiveIngestedFiles[tableKey][file] = struct{}{}
	}
}

func (s *Server) clearHiveTableIngestCache(projectID, datasetID, tableID string) {
	s.hiveIngestedFilesMu.Lock()
	defer s.hiveIngestedFilesMu.Unlock()
	delete(s.hiveIngestedFiles, hiveTableCacheKey(projectID, datasetID, tableID))
}

func newGCSClientForIngest(ctx context.Context) (*storage.Client, error) {
	var opts []option.ClientOption
	if host := os.Getenv(gcsEmulatorHostEnvName); host != "" {
		opts = append(
			opts,
			storage.WithJSONReads(),
			option.WithoutAuthentication(),
		)
	}
	return storage.NewClient(ctx, opts...)
}

func listHiveGCSObjectsForURI(ctx context.Context, client *storage.Client, uri string) ([]hiveGCSObject, error) {
	if !strings.HasPrefix(uri, gcsURIPrefix) {
		return nil, fmt.Errorf("hive partitioned external table source uri must start with gs://")
	}
	trimmed := strings.TrimPrefix(uri, gcsURIPrefix)
	parts := strings.Split(trimmed, "/")
	if len(parts) < 2 {
		return nil, fmt.Errorf("unexpected gcs uri format %s", uri)
	}

	bucketName := parts[0]
	objectPath := strings.Join(parts[1:], "/")
	switch strings.Count(objectPath, "*") {
	case 0:
		return []hiveGCSObject{{
			bucket: bucketName,
			path:   objectPath,
			uri:    fmt.Sprintf("%s%s/%s", gcsURIPrefix, bucketName, objectPath),
		}}, nil
	case 1:
		splitPath := strings.Split(objectPath, "*")
		prefix := splitPath[0]
		suffix := splitPath[1]
		query := &storage.Query{Prefix: prefix}
		query.SetAttrSelection([]string{"Name"})
		it := client.Bucket(bucketName).Objects(ctx, query)

		objects := []hiveGCSObject{}
		for {
			attrs, err := it.Next()
			if errors.Is(err, iterator.Done) {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("failed to list gcs object for %s: %w", uri, err)
			}
			if !strings.HasSuffix(attrs.Name, suffix) {
				continue
			}
			objects = append(objects, hiveGCSObject{
				bucket: bucketName,
				path:   attrs.Name,
				uri:    fmt.Sprintf("%s%s/%s", gcsURIPrefix, bucketName, attrs.Name),
			})
		}
		sort.Slice(objects, func(i, j int) bool {
			return objects[i].path < objects[j].path
		})
		return objects, nil
	default:
		return nil, fmt.Errorf("the number of wildcards in gcs uri must be 0 or 1")
	}
}

func parseHivePartitionValuesFromPath(objectPath string) (map[string]string, error) {
	segments := strings.Split(strings.Trim(objectPath, "/"), "/")
	if len(segments) < 2 {
		return nil, fmt.Errorf("failed to infer hive partition columns from object path %s", objectPath)
	}
	values := map[string]string{}
	for _, segment := range segments[:len(segments)-1] {
		idx := strings.Index(segment, "=")
		if idx <= 0 || idx == len(segment)-1 {
			continue
		}
		values[segment[:idx]] = segment[idx+1:]
	}
	if len(values) == 0 {
		return nil, fmt.Errorf("failed to infer hive partition columns from object path %s", objectPath)
	}
	return values, nil
}

func convertHivePartitionValues(partitionValues map[string]string, schemaTypes map[string]types.Type) (map[string]interface{}, error) {
	converted := map[string]interface{}{}
	for name, raw := range partitionValues {
		typ, exists := schemaTypes[name]
		if !exists {
			return nil, fmt.Errorf("partition column %s is not defined in table schema", name)
		}
		value, err := convertCSVValue(raw, typ)
		if err != nil {
			return nil, fmt.Errorf("failed to convert partition value %q for column %s: %w", raw, name, err)
		}
		converted[name] = value
	}
	return converted, nil
}

func csvDelimiter(options *bigqueryv2.CsvOptions) rune {
	if options == nil || options.FieldDelimiter == "" {
		return ','
	}
	if options.FieldDelimiter == `\t` {
		return '\t'
	}
	return []rune(options.FieldDelimiter)[0]
}

func buildCSVColumnsAndHeaderMap(schema *bigqueryv2.TableSchema, header []string) ([]*types.Column, error) {
	columnToType := map[string]types.Type{}
	for _, field := range schema.Fields {
		columnToType[field.Name] = types.Type(field.Type)
	}
	columns := []*types.Column{}
	for _, col := range header {
		typ, exists := columnToType[col]
		if !exists {
			return nil, fmt.Errorf("header column %s does not exist in schema", col)
		}
		columns = append(columns, &types.Column{Name: col, Type: typ})
	}
	return columns, nil
}

func schemaColumns(schema *bigqueryv2.TableSchema) []*types.Column {
	columns := make([]*types.Column, 0, len(schema.Fields))
	for _, field := range schema.Fields {
		columns = append(columns, &types.Column{
			Name: field.Name,
			Type: types.Type(field.Type),
		})
	}
	return columns
}

func readHivePartitionedCSVRows(
	reader io.Reader,
	schema *bigqueryv2.TableSchema,
	options *bigqueryv2.CsvOptions,
	ignoreUnknownValues bool,
	partitionValues map[string]interface{},
) (types.Data, error) {
	if schema == nil || len(schema.Fields) == 0 {
		return nil, fmt.Errorf("schema must not be empty for CSV hive partitioned data")
	}
	csvReader := csv.NewReader(reader)
	csvReader.Comma = csvDelimiter(options)
	records, err := csvReader.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("failed to read csv: %w", err)
	}
	if len(records) == 0 {
		return nil, nil
	}

	dataRows := records
	skipLeadingRows := int64(0)
	if options != nil {
		skipLeadingRows = options.SkipLeadingRows
	}
	if skipLeadingRows > 0 {
		if int(skipLeadingRows) >= len(dataRows) {
			return nil, nil
		}
		dataRows = dataRows[skipLeadingRows:]
	}
	if len(dataRows) == 0 {
		return nil, nil
	}

	columns := schemaColumns(schema)
	if headerColumns, err := buildCSVColumnsAndHeaderMap(schema, dataRows[0]); err == nil {
		columns = headerColumns
		dataRows = dataRows[1:]
	}
	if len(dataRows) == 0 {
		return nil, nil
	}

	allowJaggedRows := options != nil && options.AllowJaggedRows
	data := types.Data{}
	for _, record := range dataRows {
		if len(record) > len(columns) {
			if !ignoreUnknownValues {
				return nil, fmt.Errorf("invalid column number: found broken row data: %v", record)
			}
			record = record[:len(columns)]
		}
		if len(record) < len(columns) && !allowJaggedRows {
			return nil, fmt.Errorf("invalid column number: found broken row data: %v", record)
		}

		rowData := map[string]interface{}{}
		for i, col := range columns {
			if i >= len(record) {
				rowData[col.Name] = nil
				continue
			}
			converted, err := convertCSVValue(record[i], col.Type)
			if err != nil {
				return nil, fmt.Errorf("failed to convert value %q for column %s: %w", record[i], col.Name, err)
			}
			rowData[col.Name] = converted
		}
		for k, v := range partitionValues {
			rowData[k] = v
		}
		data = append(data, rowData)
	}
	return data, nil
}

func readHivePartitionedJSONRows(reader io.Reader, columnMap map[string]*types.Column, partitionValues map[string]interface{}) (types.Data, error) {
	normalizer := &uploadContentHandler{}
	decoder := json.NewDecoder(reader)
	decoder.UseNumber()

	data := types.Data{}
	for {
		row := map[string]interface{}{}
		if err := decoder.Decode(&row); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		normalizer.normalizeColumnNameForJSONData(columnMap, row)
		for k, v := range partitionValues {
			row[k] = v
		}
		data = append(data, row)
	}
	return data, nil
}

func hiveColumnsFromSchema(schema *bigqueryv2.TableSchema) ([]*types.Column, map[string]*types.Column, map[string]types.Type, error) {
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

func (s *Server) ingestHivePartitionedTable(
	ctx context.Context,
	tx *connection.Tx,
	projectID,
	datasetID,
	tableID string,
	table *bigqueryv2.Table,
	knownIngested map[string]struct{},
	requireExistingFiles bool,
) ([]string, error) {
	if err := validateHivePartitionedExternalTable(table); err != nil {
		return nil, err
	}
	if tableID == "" {
		return nil, fmt.Errorf("tableID must not be empty")
	}

	columns, columnMap, schemaTypes, err := hiveColumnsFromSchema(table.Schema)
	if err != nil {
		return nil, err
	}

	client, err := newGCSClientForIngest(ctx)
	if err != nil {
		return nil, err
	}
	defer client.Close()

	ingestedInThisRun := map[string]struct{}{}
	ingestedFiles := []string{}
	for _, sourceURI := range table.ExternalDataConfiguration.SourceUris {
		objects, err := listHiveGCSObjectsForURI(ctx, client, sourceURI)
		if err != nil {
			return nil, err
		}
		if requireExistingFiles && len(objects) == 0 {
			return nil, fmt.Errorf("hive partitioned external table requires files in %s", sourceURI)
		}

		for _, object := range objects {
			if _, exists := knownIngested[object.uri]; exists {
				continue
			}
			if _, exists := ingestedInThisRun[object.uri]; exists {
				continue
			}

			partitionValues, err := parseHivePartitionValuesFromPath(object.path)
			if err != nil {
				return nil, err
			}
			convertedPartitionValues, err := convertHivePartitionValues(partitionValues, schemaTypes)
			if err != nil {
				return nil, err
			}

			reader, err := client.Bucket(object.bucket).Object(object.path).NewReader(ctx)
			if err != nil {
				return nil, fmt.Errorf("failed to get gcs object reader for %s: %w", object.uri, err)
			}

			sourceFormat := strings.ToUpper(table.ExternalDataConfiguration.SourceFormat)
			if sourceFormat == "" {
				sourceFormat = "NEWLINE_DELIMITED_JSON"
			}
			var data types.Data
			var readErr error
			switch sourceFormat {
			case "CSV":
				data, readErr = readHivePartitionedCSVRows(
					reader,
					table.Schema,
					table.ExternalDataConfiguration.CsvOptions,
					table.ExternalDataConfiguration.IgnoreUnknownValues,
					convertedPartitionValues,
				)
			case "NEWLINE_DELIMITED_JSON":
				data, readErr = readHivePartitionedJSONRows(reader, columnMap, convertedPartitionValues)
			default:
				readErr = fmt.Errorf("unsupported source format for hive partitioning: %s", sourceFormat)
			}
			closeErr := reader.Close()
			if readErr != nil {
				return nil, fmt.Errorf("failed to read hive partitioned object %s: %w", object.uri, readErr)
			}
			if closeErr != nil {
				return nil, closeErr
			}

			tableDef := &types.Table{
				ID:      tableID,
				Columns: columns,
				Data:    data,
			}
			if err := s.contentRepo.AddTableData(ctx, tx, projectID, datasetID, tableDef, false); err != nil {
				return nil, err
			}
			ingestedInThisRun[object.uri] = struct{}{}
			ingestedFiles = append(ingestedFiles, object.uri)
		}
	}

	return ingestedFiles, nil
}

func (s *Server) refreshHivePartitionedTables(ctx context.Context, project *metadata.Project) error {
	datasets, err := project.FetchDatasets(ctx)
	if err != nil {
		return err
	}
	for _, dataset := range datasets {
		tables, err := dataset.Tables(ctx)
		if err != nil {
			return err
		}
		for _, tableMeta := range tables {
			tableContent, err := tableMeta.Content()
			if err != nil {
				return err
			}
			if !isHivePartitionedTable(tableContent) {
				continue
			}

			tableKey := hiveTableCacheKey(project.ID, dataset.ID, tableMeta.ID)
			knownIngested := s.getHiveIngestedFiles(tableKey)

			conn := connectionFromContext(ctx).ConfigureScope(project.ID, dataset.ID)
			tx, err := conn.Begin(ctx)
			if err != nil {
				return fmt.Errorf("failed to start transaction for hive table refresh: %w", err)
			}

			ingestedFiles, err := s.ingestHivePartitionedTable(
				ctx,
				tx,
				project.ID,
				dataset.ID,
				tableMeta.ID,
				tableContent,
				knownIngested,
				false,
			)
			if err != nil {
				tx.RollbackIfNotCommitted()
				return fmt.Errorf("failed to refresh hive partitioned table %s: %w", tableKey, err)
			}

			if err := tx.Commit(); err != nil {
				tx.RollbackIfNotCommitted()
				return fmt.Errorf("failed to commit hive table refresh: %w", err)
			}
			s.applyHiveIngestUpdates(tableKey, false, ingestedFiles)
		}
	}
	return nil
}
