package server

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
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

// hivePartitionValue is one key=value directory segment of an object path.
type hivePartitionValue struct {
	key   string
	value string
}

// parseHivePartitionValuesFromPath returns the key=value directory segments of
// objectPath in path order. Order matters: it is the order in which the
// partition columns are appended to the table schema.
func parseHivePartitionValuesFromPath(objectPath string) ([]hivePartitionValue, error) {
	segments := strings.Split(strings.Trim(objectPath, "/"), "/")
	if len(segments) < 2 {
		return nil, fmt.Errorf("failed to infer hive partition columns from object path %s", objectPath)
	}
	values := []hivePartitionValue{}
	for _, segment := range segments[:len(segments)-1] {
		idx := strings.Index(segment, "=")
		if idx <= 0 || idx == len(segment)-1 {
			continue
		}
		values = append(values, hivePartitionValue{key: segment[:idx], value: segment[idx+1:]})
	}
	if len(values) == 0 {
		return nil, fmt.Errorf("failed to infer hive partition columns from object path %s", objectPath)
	}
	return values, nil
}

func hivePartitionKeys(values []hivePartitionValue) []string {
	keys := make([]string, 0, len(values))
	for _, value := range values {
		keys = append(keys, value.key)
	}
	return keys
}

func convertHivePartitionValues(partitionValues []hivePartitionValue, schemaTypes map[string]types.Type) (map[string]interface{}, error) {
	converted := map[string]interface{}{}
	for _, partitionValue := range partitionValues {
		typ, exists := schemaTypes[partitionValue.key]
		if !exists {
			return nil, fmt.Errorf("partition column %s is not defined in table schema", partitionValue.key)
		}
		value, err := convertCSVValue(partitionValue.value, typ)
		if err != nil {
			return nil, fmt.Errorf("failed to convert partition value %q for column %s: %w", partitionValue.value, partitionValue.key, err)
		}
		converted[partitionValue.key] = value
	}
	return converted, nil
}

// hivePartitionFieldTypes are the types Cloud BigQuery can infer for a
// partition column, most specific first. Anything that fits none of them is a
// STRING.
var hivePartitionFieldTypes = []struct {
	name  string
	parse func(string) error
}{
	{name: "INTEGER", parse: func(v string) error {
		_, err := strconv.ParseInt(v, 10, 64)
		return err
	}},
	{name: "DATE", parse: func(v string) error {
		_, err := parseAndConvertDate(v)
		return err
	}},
	{name: "TIMESTAMP", parse: func(v string) error {
		_, err := parseTimestampValue(v)
		return err
	}},
}

// inferHivePartitionFieldType picks the narrowest type that every observed
// value of one partition key parses as. The parsers are the same ones used to
// convert the values later, so an inferred type is always convertible.
func inferHivePartitionFieldType(values []string) string {
	for _, candidate := range hivePartitionFieldTypes {
		fits := true
		for _, value := range values {
			if err := candidate.parse(value); err != nil {
				fits = false
				break
			}
		}
		if fits {
			return candidate.name
		}
	}
	return "STRING"
}

// parseCustomHivePartitionFields reads the partition schema out of a CUSTOM
// mode sourceUriPrefix, which spells out both names and types, e.g.
// gs://bucket/path/{dt:DATE}/{country:STRING}.
func parseCustomHivePartitionFields(sourceURIPrefix string) ([]*bigqueryv2.TableFieldSchema, error) {
	idx := strings.Index(sourceURIPrefix, "{")
	if idx < 0 {
		return nil, fmt.Errorf("hive partitioning mode CUSTOM requires partition keys in sourceUriPrefix, e.g. %s/{key:STRING}", strings.TrimSuffix(sourceURIPrefix, "/"))
	}
	fields := []*bigqueryv2.TableFieldSchema{}
	for _, segment := range strings.Split(strings.Trim(sourceURIPrefix[idx:], "/"), "/") {
		if !strings.HasPrefix(segment, "{") || !strings.HasSuffix(segment, "}") {
			return nil, fmt.Errorf("unexpected hive partition key %q in sourceUriPrefix, want {key:TYPE}", segment)
		}
		key, typ, found := strings.Cut(strings.TrimSuffix(strings.TrimPrefix(segment, "{"), "}"), ":")
		if !found || key == "" || typ == "" {
			return nil, fmt.Errorf("unexpected hive partition key %q in sourceUriPrefix, want {key:TYPE}", segment)
		}
		typ = strings.ToUpper(typ)
		switch typ {
		case "STRING", "INTEGER", "INT64", "DATE", "TIMESTAMP":
		default:
			return nil, fmt.Errorf("unsupported hive partition key type %s for column %s", typ, key)
		}
		fields = append(fields, &bigqueryv2.TableFieldSchema{Name: key, Type: typ})
	}
	return fields, nil
}

// inferHivePartitionFields derives the partition columns that Cloud BigQuery
// would add to the table schema. AUTO infers each type from the observed
// values, STRINGS makes them all STRING, and CUSTOM takes names and types from
// sourceUriPrefix. Every object must carry the same keys in the same order.
func inferHivePartitionFields(table *bigqueryv2.Table, objectValues [][]hivePartitionValue) ([]*bigqueryv2.TableFieldSchema, error) {
	if len(objectValues) == 0 {
		return nil, fmt.Errorf("cannot infer hive partition columns without any source object")
	}
	keys := hivePartitionKeys(objectValues[0])
	for _, values := range objectValues[1:] {
		if got := hivePartitionKeys(values); !slices.Equal(got, keys) {
			return nil, fmt.Errorf(
				"inconsistent hive partition layout: expected partition keys [%s] but found [%s]",
				strings.Join(keys, ", "), strings.Join(got, ", "),
			)
		}
	}

	options := table.ExternalDataConfiguration.HivePartitioningOptions
	if strings.ToUpper(options.Mode) == "CUSTOM" {
		fields, err := parseCustomHivePartitionFields(options.SourceUriPrefix)
		if err != nil {
			return nil, err
		}
		declared := make([]string, 0, len(fields))
		for _, field := range fields {
			declared = append(declared, field.Name)
		}
		if !slices.Equal(declared, keys) {
			return nil, fmt.Errorf(
				"hive partition keys in sourceUriPrefix [%s] do not match the object layout [%s]",
				strings.Join(declared, ", "), strings.Join(keys, ", "),
			)
		}
		return fields, nil
	}

	stringsMode := strings.ToUpper(options.Mode) == "STRINGS"
	fields := make([]*bigqueryv2.TableFieldSchema, 0, len(keys))
	for i, key := range keys {
		typ := "STRING"
		if !stringsMode {
			observed := make([]string, 0, len(objectValues))
			for _, values := range objectValues {
				observed = append(observed, values[i].value)
			}
			typ = inferHivePartitionFieldType(observed)
		}
		fields = append(fields, &bigqueryv2.TableFieldSchema{Name: key, Type: typ})
	}
	return fields, nil
}

// schemaWithHivePartitionFields appends the inferred partition columns to the
// schema supplied at create time. Cloud BigQuery derives these columns itself,
// so a schema that already declares one is rejected rather than merged.
func schemaWithHivePartitionFields(schema *bigqueryv2.TableSchema, fields []*bigqueryv2.TableFieldSchema) (*bigqueryv2.TableSchema, error) {
	declared := map[string]string{}
	for _, field := range schema.Fields {
		declared[strings.ToLower(field.Name)] = field.Name
	}
	conflicts := []string{}
	for _, field := range fields {
		if name, exists := declared[strings.ToLower(field.Name)]; exists {
			conflicts = append(conflicts, name)
		}
	}
	if len(conflicts) > 0 {
		return nil, fmt.Errorf(
			"hive partition column(s) [%s] must not be declared in the table schema: they are inferred from the source URI layout",
			strings.Join(conflicts, ", "),
		)
	}
	merged := &bigqueryv2.TableSchema{Fields: make([]*bigqueryv2.TableFieldSchema, 0, len(schema.Fields)+len(fields))}
	merged.Fields = append(merged.Fields, schema.Fields...)
	merged.Fields = append(merged.Fields, fields...)
	return merged, nil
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
	// schema is the effective table schema. When partition columns were
	// inferred it is the supplied schema plus those columns, which is what the
	// table is created with and what tables.get reports.
	schema  *bigqueryv2.TableSchema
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

type hiveFetchOptions struct {
	knownIngested        map[string]struct{}
	requireExistingFiles bool

	// inferPartitionColumns derives the partition columns from the source
	// layout and appends them to the schema, rejecting a schema that already
	// declares one. This is what Cloud BigQuery does at create time. A later
	// refresh reads a stored schema that already carries those columns, so it
	// leaves the schema alone.
	inferPartitionColumns bool
}

// fetchHivePartitionedTable reads every source object that has not been ingested
// yet. It does all of the GCS work for an ingest and touches no database state,
// so callers can open their transaction afterwards and keep it short.
func fetchHivePartitionedTable(
	ctx context.Context,
	table *bigqueryv2.Table,
	opts hiveFetchOptions,
) (*hiveIngestBatch, error) {
	if err := validateHivePartitionedExternalTable(table); err != nil {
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

	// List first: the partition columns are a property of the layout, so they
	// have to be known before any object can be decoded against the schema.
	type pendingObject struct {
		object gcsObject
		values []hivePartitionValue
	}
	var (
		pending      []pendingObject
		objectValues [][]hivePartitionValue
		seen         = map[string]struct{}{}
	)
	for _, sourceURI := range table.ExternalDataConfiguration.SourceUris {
		objects, err := listGCSObjectsByURI(ctx, client, sourceURI)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve gcs uri %s: %w", sourceURI, err)
		}
		if opts.requireExistingFiles && len(objects) == 0 {
			return nil, fmt.Errorf("hive partitioned external table requires files in %s", sourceURI)
		}
		for _, object := range objects {
			if _, exists := seen[object.uri]; exists {
				continue
			}
			seen[object.uri] = struct{}{}

			partitionPath, err := hivePartitionPath(object.uri, object.path, table.ExternalDataConfiguration.HivePartitioningOptions)
			if err != nil {
				return nil, err
			}
			values, err := parseHivePartitionValuesFromPath(partitionPath)
			if err != nil {
				return nil, err
			}
			// Every object informs the inferred layout, even one already
			// ingested, so that a refresh cannot change the column types.
			objectValues = append(objectValues, values)
			if _, exists := opts.knownIngested[object.uri]; exists {
				continue
			}
			pending = append(pending, pendingObject{object: object, values: values})
		}
	}

	schema := table.Schema
	if opts.inferPartitionColumns {
		fields, err := inferHivePartitionFields(table, objectValues)
		if err != nil {
			return nil, err
		}
		if schema, err = schemaWithHivePartitionFields(schema, fields); err != nil {
			return nil, err
		}
	}

	columns, _, schemaTypes, err := columnsAndTypesFromSchema(schema)
	if err != nil {
		return nil, err
	}

	batch := &hiveIngestBatch{schema: schema, columns: columns}
	for _, item := range pending {
		data, err := readHivePartitionedObject(ctx, client, table, schema, sourceFormat, schemaTypes, item)
		if err != nil {
			return nil, err
		}
		batch.objects = append(batch.objects, hiveObjectRows{uri: item.object.uri, data: data})
	}
	return batch, nil
}

func readHivePartitionedObject(
	ctx context.Context,
	client *storage.Client,
	table *bigqueryv2.Table,
	schema *bigqueryv2.TableSchema,
	sourceFormat string,
	schemaTypes map[string]types.Type,
	item struct {
		object gcsObject
		values []hivePartitionValue
	},
) (types.Data, error) {
	object := item.object
	convertedPartitionValues, err := convertHivePartitionValues(item.values, schemaTypes)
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
			_, data, readErr = parseCSVRecordsWithSchema(csvRecords, schema, opts)
		}
	case "NEWLINE_DELIMITED_JSON":
		_, data, readErr = parseJSONRowsWithSchema(reader, schema, convertedPartitionValues)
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
			batch, err := fetchHivePartitionedTable(ctx, tableContent, hiveFetchOptions{
				knownIngested: knownIngested,
			})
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
