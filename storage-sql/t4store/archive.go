package t4store

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/apsis-io/apsis/storage-sql/t4store/objectfs"
	"github.com/t4db/t4/pkg/object"
)

// OpenArchive resolves an archive location into a t4 object.Store. It accepts either a
// filesystem path or an s3:// URL:
//
//	/var/lib/kube/t4-archive
//	s3://my-bucket/clusters/engix99
//	s3://my-bucket/prefix?endpoint=http://minio.internal:9000&region=us-east-1
//
// S3 is served by t4's OWN client (pkg/object.S3Store, already a dependency via minio-go) —
// there is no reason to carry a second S3 implementation to do a job the library we already
// import does. The filesystem case is the exception, and deliberately so: it uses our own
// objectfs rather than an off-the-shelf blob store because the obvious candidate, the Go CDK's
// fileblob, contains no fsync at all — it writes a temp file and renames. That is fine for a
// cache and wrong here, because t4 deletes its local WAL segment the moment the archive Put
// returns, so an archive still sitting in the page cache means a power cut loses the last
// durable copy of acknowledged writes.
func OpenArchive(ctx context.Context, spec string) (object.Store, error) {
	if spec == "" {
		return nil, fmt.Errorf("t4store: empty archive location")
	}
	if !strings.Contains(spec, "://") {
		return objectfs.New(spec) // a bare path
	}

	u, err := url.Parse(spec)
	if err != nil {
		return nil, fmt.Errorf("t4store: parse archive location %q: %w", spec, err)
	}
	switch u.Scheme {
	case "file":
		return objectfs.New(u.Path)
	case "s3":
		if u.Host == "" {
			return nil, fmt.Errorf("t4store: %q has no bucket (want s3://bucket/prefix)", spec)
		}
		q := u.Query()
		return object.NewS3StoreFromConfig(ctx, object.S3Config{
			Bucket:   u.Host,
			Prefix:   strings.TrimPrefix(u.Path, "/"),
			Endpoint: q.Get("endpoint"),
			Region:   q.Get("region"),
		})
	default:
		return nil, fmt.Errorf("t4store: unsupported archive scheme %q (want a path, file://, or s3://)", u.Scheme)
	}
}
