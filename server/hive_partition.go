package server

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/goccy/bigquery-emulator/internal/connection"
	"github.com/goccy/bigquery-emulator/internal/logger"
	"github.com/goccy/bigquery-emulator/internal/metadata"
	"github.com/goccy/bigquery-emulator/types"
	"go.uber.org/zap"
	bigqueryv2 "google.golang.org/api/bigquery/v2"
)

const (
	// gcsIngestTimeoutEnvName overrides how long a single hive ingest may spend
	// talking to GCS, as a Go duration string (e.g. "2m").
	gcsIngestTimeoutEnvName = "BIGQUERY_EMULATOR_GCS_TIMEOUT"
	defaultGCSIngestTimeout = 30 * time.Second
)

// gcsIngestTimeout bounds the GCS work of one ingest. Without a bound an
// unreachable bucket leaves the storage client retrying for minutes, and since
// the emulator serializes requests that stalls every other caller too.
func gcsIngestTimeout() time.Duration {
	if v := os.Getenv(gcsIngestTimeoutEnvName); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return defaultGCSIngestTimeout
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
	options := table.ExternalDataConfiguration.HivePartitioningOptions
	switch strings.ToUpper(options.Mode) {
	case "", "AUTO", "STRINGS", "CUSTOM":
		// Partition column types always come from the table schema, so all three
		// modes are read the same way here.
	default:
		return fmt.Errorf("unsupported hive partitioning mode: %s", options.Mode)
	}
	if options.SourceUriPrefix != "" && !strings.HasPrefix(options.SourceUriPrefix, gcsURIPrefix) {
		return fmt.Errorf("hive partitioning sourceUriPrefix must start with gs://: %s", options.SourceUriPrefix)
	}
	sourceFormat := hiveSourceFormat(table)
	switch sourceFormat {
	case "NEWLINE_DELIMITED_JSON", "CSV":
	default:
		return fmt.Errorf("hive partitioned external table only supports NEWLINE_DELIMITED_JSON and CSV source formats")
	}
	return nil
}

func hiveSourceFormat(table *bigqueryv2.Table) string {
	sourceFormat := strings.ToUpper(table.ExternalDataConfiguration.SourceFormat)
	if sourceFormat == "" {
		return "NEWLINE_DELIMITED_JSON"
	}
	return sourceFormat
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
	if _, exists := s.hiveIngestedFiles[tableKey]; reset || !exists {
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

// hivePartitionPath returns the part of objectURI that encodes the partition
// directories, i.e. everything below the configured sourceUriPrefix. When no
// prefix is configured the whole object path is scanned, which is what BigQuery
// does for AUTO layouts rooted at the bucket.
func hivePartitionPath(objectURI, objectPath string, options *bigqueryv2.HivePartitioningOptions) (string, error) {
	if options == nil || options.SourceUriPrefix == "" {
		return objectPath, nil
	}
	prefix := options.SourceUriPrefix
	// In CUSTOM mode the prefix embeds the partition key schema, e.g.
	// gs://bucket/path/{dt:DATE}/{country:STRING}. Everything from the first "{"
	// on describes partition directories rather than a literal prefix.
	if idx := strings.Index(prefix, "{"); idx >= 0 {
		prefix = prefix[:idx]
	}
	prefix = strings.TrimSuffix(prefix, "/") + "/"
	if !strings.HasPrefix(objectURI, prefix) {
		return "", fmt.Errorf("object %s is not under hive partitioning sourceUriPrefix %s", objectURI, options.SourceUriPrefix)
	}
	return strings.TrimPrefix(objectURI, prefix), nil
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

// hiveObjectRows is one source object after it has been read and decoded.
type hiveObjectRows struct {
	uri  string
	data types.Data
}

// hiveIngestBatch is everything an ingest read out of GCS, buffered in memory so
// that the transaction which writes it never spans network I/O. Holding a
// transaction open across a slow or unreachable bucket wedges the whole
// emulator, because requests are serialized and a cancelled request closes the
// pooled database connection for good.
type hiveIngestBatch struct {
	columns []*types.Column
	objects []hiveObjectRows
}

func (b *hiveIngestBatch) ingestedURIs() []string {
	uris := make([]string, 0, len(b.objects))
	for _, object := range b.objects {
		uris = append(uris, object.uri)
	}
	return uris
}

// fetchHivePartitionedTable reads every source object that has not been ingested
// yet. It does all of the GCS work for an ingest and touches no database state,
// so callers can open their transaction afterwards and keep it short.
func fetchHivePartitionedTable(
	ctx context.Context,
	table *bigqueryv2.Table,
	knownIngested map[string]struct{},
	requireExistingFiles bool,
) (*hiveIngestBatch, error) {
	if err := validateHivePartitionedExternalTable(table); err != nil {
		return nil, err
	}

	columns, _, schemaTypes, err := columnsAndTypesFromSchema(table.Schema)
	if err != nil {
		return nil, err
	}
	sourceFormat := hiveSourceFormat(table)

	ctx, cancel := context.WithTimeout(ctx, gcsIngestTimeout())
	defer cancel()

	client, err := newGCSClient(ctx)
	if err != nil {
		return nil, err
	}
	defer client.Close()

	batch := &hiveIngestBatch{columns: columns}
	seen := map[string]struct{}{}
	for _, sourceURI := range table.ExternalDataConfiguration.SourceUris {
		objects, err := listGCSObjectsByURI(ctx, client, sourceURI)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve gcs uri %s: %w", sourceURI, err)
		}
		if requireExistingFiles && len(objects) == 0 {
			return nil, fmt.Errorf("hive partitioned external table requires files in %s", sourceURI)
		}

		for _, object := range objects {
			if _, exists := knownIngested[object.uri]; exists {
				continue
			}
			if _, exists := seen[object.uri]; exists {
				continue
			}
			seen[object.uri] = struct{}{}

			data, err := readHivePartitionedObject(ctx, client, table, sourceFormat, schemaTypes, object)
			if err != nil {
				return nil, err
			}
			batch.objects = append(batch.objects, hiveObjectRows{uri: object.uri, data: data})
		}
	}
	return batch, nil
}

func readHivePartitionedObject(
	ctx context.Context,
	client *storage.Client,
	table *bigqueryv2.Table,
	sourceFormat string,
	schemaTypes map[string]types.Type,
	object gcsObject,
) (types.Data, error) {
	partitionPath, err := hivePartitionPath(object.uri, object.path, table.ExternalDataConfiguration.HivePartitioningOptions)
	if err != nil {
		return nil, err
	}
	partitionValues, err := parseHivePartitionValuesFromPath(partitionPath)
	if err != nil {
		return nil, err
	}
	convertedPartitionValues, err := convertHivePartitionValues(partitionValues, schemaTypes)
	if err != nil {
		return nil, err
	}

	reader, err := gcsBucket(client, object.bucket).Object(object.path).NewReader(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get gcs object reader for %s: %w", object.uri, err)
	}

	var data types.Data
	var readErr error
	switch sourceFormat {
	case "CSV":
		opts := csvParseOptions{
			ignoreUnknownValues: table.ExternalDataConfiguration.IgnoreUnknownValues,
			partitionValues:     convertedPartitionValues,
		}
		var fieldDelimiter string
		if csvOptions := table.ExternalDataConfiguration.CsvOptions; csvOptions != nil {
			fieldDelimiter = csvOptions.FieldDelimiter
			opts.skipLeadingRows = csvOptions.SkipLeadingRows
			opts.allowJaggedRows = csvOptions.AllowJaggedRows
		}
		var csvRecords [][]string
		csvRecords, readErr = readCSVRecords(reader, fieldDelimiter)
		if readErr == nil {
			_, data, readErr = parseCSVRecordsWithSchema(csvRecords, table.Schema, opts)
		}
	case "NEWLINE_DELIMITED_JSON":
		_, data, readErr = parseJSONRowsWithSchema(reader, table.Schema, convertedPartitionValues)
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
	return data, nil
}

// writeHivePartitionedBatch inserts a batch read by fetchHivePartitionedTable.
// It performs no network I/O, so the caller's transaction stays short.
func (s *Server) writeHivePartitionedBatch(
	ctx context.Context,
	tx *connection.Tx,
	projectID,
	datasetID,
	tableID string,
	batch *hiveIngestBatch,
) error {
	if tableID == "" {
		return fmt.Errorf("tableID must not be empty")
	}
	for _, object := range batch.objects {
		tableDef := &types.Table{
			ID:      tableID,
			Columns: batch.columns,
			Data:    object.data,
		}
		if err := s.contentRepo.AddTableData(ctx, tx, projectID, datasetID, tableDef, false); err != nil {
			return err
		}
	}
	return nil
}

// refreshHivePartitionedTables ingests any source objects that appeared since the
// last refresh. It is called before every query, so newly written files become
// visible without recreating the table.
func (s *Server) refreshHivePartitionedTables(ctx context.Context, project *metadata.Project) error {
	// Serialize against other refreshes and against table creation: the
	// read-ingest-record sequence below is not atomic, so concurrent runs would
	// otherwise ingest the same object twice.
	s.hiveIngestMu.Lock()
	defer s.hiveIngestMu.Unlock()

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

			// Read from GCS before opening a transaction, so that a slow or
			// unreachable bucket cannot hold one open.
			batch, err := fetchHivePartitionedTable(ctx, tableContent, knownIngested, false)
			if err != nil {
				// One unreadable source must not fail queries against every
				// other table in the project. Serve what was already ingested
				// and say why the table may be stale.
				logger.Logger(ctx).Warn(
					"failed to refresh hive partitioned table",
					zap.String("table", tableKey),
					zap.Error(err),
				)
				continue
			}
			if len(batch.objects) == 0 {
				continue
			}

			conn := connectionFromContext(ctx).ConfigureScope(project.ID, dataset.ID)
			tx, err := conn.Begin(ctx)
			if err != nil {
				return fmt.Errorf("failed to start transaction for hive table refresh: %w", err)
			}
			if err := s.writeHivePartitionedBatch(ctx, tx, project.ID, dataset.ID, tableMeta.ID, batch); err != nil {
				tx.RollbackIfNotCommitted()
				return fmt.Errorf("failed to refresh hive partitioned table %s: %w", tableKey, err)
			}
			if err := tx.Commit(); err != nil {
				tx.RollbackIfNotCommitted()
				return fmt.Errorf("failed to commit hive table refresh: %w", err)
			}
			s.applyHiveIngestUpdates(tableKey, false, batch.ingestedURIs())
		}
	}
	return nil
}
