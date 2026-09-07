package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"

	"cloud.google.com/go/storage"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

type gcsObject struct {
	bucket string
	path   string
	uri    string
}

func newGCSClient(ctx context.Context) (*storage.Client, error) {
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

// gcsMaxAttempts bounds retries on the storage client. The default retries a
// connection error for minutes, which is far too long for an emulator that
// consults GCS on every query.
const gcsMaxAttempts = 3

// gcsBucket returns a bucket handle that gives up quickly on an unreachable
// bucket instead of retrying to the context deadline.
func gcsBucket(client *storage.Client, name string) *storage.BucketHandle {
	return client.Bucket(name).Retryer(storage.WithMaxAttempts(gcsMaxAttempts))
}

func listGCSObjectsByURI(ctx context.Context, client *storage.Client, uri string) ([]gcsObject, error) {
	if !strings.HasPrefix(uri, gcsURIPrefix) {
		return nil, fmt.Errorf("uri must start with gs://")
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
		return []gcsObject{{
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
		it := gcsBucket(client, bucketName).Objects(ctx, query)

		objects := []gcsObject{}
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
			objects = append(objects, gcsObject{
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
