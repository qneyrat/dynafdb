package export

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// Object is an entry of a bucket listing.
type Object struct {
	Key  string
	Size int64
}

// ObjectStore is the subset of S3 the exports and imports use. Keys are
// written whole (one PutObject per data file), so a step replayed after a
// failure overwrites its own object with the same bytes.
type ObjectStore interface {
	// Put writes an object and returns its ETag (without quotes).
	Put(ctx context.Context, bucket, key string, body []byte) (etag string, err error)
	// Get opens an object.
	Get(ctx context.Context, bucket, key string) (io.ReadCloser, error)
	// List returns up to 1000 objects whose key starts with prefix, in key
	// order, after the continuation token ("" at first), and the next token
	// ("" at the end).
	List(ctx context.Context, bucket, prefix, token string) ([]Object, string, error)
}

// ObjectError is a failed S3 request: Code is the S3 error code
// (NoSuchBucket, AccessDenied, NoSuchKey, ...), empty for a transport
// error.
type ObjectError struct {
	Op, Bucket, Key, Code, Message string
}

func (e *ObjectError) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("s3 %s s3://%s/%s: %s", e.Op, e.Bucket, e.Key, e.Message)
	}
	return fmt.Sprintf("s3 %s s3://%s/%s: %s: %s", e.Op, e.Bucket, e.Key, e.Code, e.Message)
}

// Permanent reports whether retrying cannot help (a missing bucket or
// object, a refused access, a bad request).
func (e *ObjectError) Permanent() bool {
	switch e.Code {
	case "NoSuchBucket", "NoSuchKey", "AccessDenied", "InvalidBucketName", "AllAccessDisabled", "InvalidAccessKeyId", "SignatureDoesNotMatch", "NotFound":
		return true
	}
	return false
}

// S3Config configures the S3 client. Empty values take the standard AWS
// chain (environment, shared files, instance role).
type S3Config struct {
	// Endpoint is the S3 endpoint URL ("http://192.168.64.1:7130"); empty:
	// AWS S3 of Region.
	Endpoint string
	// Region signs the requests (default: the AWS chain, else us-east-1).
	Region string
	// AccessKey and SecretKey are static credentials (both or none).
	AccessKey, SecretKey string
	// PathStyle addresses buckets as endpoint/bucket/key (needed by most
	// S3-compatible servers).
	PathStyle bool
}

// s3Store is ObjectStore over aws-sdk-go-v2. The client is built on first
// use, so that a server without S3 configuration starts without reading
// any AWS configuration.
type s3Store struct {
	cfg    S3Config
	once   sync.Once
	client *s3.Client
	err    error
}

// NewS3 returns an ObjectStore backed by S3 (or an S3-compatible server).
func NewS3(cfg S3Config) ObjectStore { return &s3Store{cfg: cfg} }

func (s *s3Store) get(ctx context.Context) (*s3.Client, error) {
	s.once.Do(func() {
		var opts []func(*awsconfig.LoadOptions) error
		if s.cfg.Region != "" {
			opts = append(opts, awsconfig.WithRegion(s.cfg.Region))
		}
		if s.cfg.AccessKey != "" {
			opts = append(opts, awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(s.cfg.AccessKey, s.cfg.SecretKey, "")))
		}
		ac, err := awsconfig.LoadDefaultConfig(context.WithoutCancel(ctx), opts...)
		if err != nil {
			s.err = &ObjectError{Op: "LoadConfig", Code: "InvalidConfiguration", Message: err.Error()}
			return
		}
		if ac.Region == "" {
			ac.Region = "us-east-1"
		}
		// Calls run inside a job step's FDB transaction (5 s): no SDK
		// retries (the job framework retries the step) and short timeouts.
		hc := awshttp.NewBuildableClient().
			WithDialerOptions(func(d *net.Dialer) { d.Timeout = 3 * time.Second }).
			WithTransportOptions(func(t *http.Transport) { t.ResponseHeaderTimeout = callTimeout }).
			WithReadTimeout(callTimeout)
		s.client = s3.NewFromConfig(ac, func(o *s3.Options) {
			o.HTTPClient = hc
			o.RetryMaxAttempts = 1
			if s.cfg.Endpoint != "" {
				o.BaseEndpoint = aws.String(s.cfg.Endpoint)
			}
			o.UsePathStyle = s.cfg.PathStyle
			// S3-compatible servers do not all know the default CRC
			// checksums of recent SDKs.
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
			o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		})
	})
	return s.client, s.err
}

func objectError(op, bucket, key string, err error) error {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return &ObjectError{Op: op, Bucket: bucket, Key: key, Code: ae.ErrorCode(), Message: ae.ErrorMessage()}
	}
	return &ObjectError{Op: op, Bucket: bucket, Key: key, Message: err.Error()}
}

// callTimeout bounds one S3 call (and one read of a body).
const callTimeout = 4 * time.Second

func (s *s3Store) Put(ctx context.Context, bucket, key string, body []byte) (string, error) {
	c, err := s.get(ctx)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	out, err := c.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body)))})
	if err != nil {
		return "", objectError("PutObject", bucket, key, err)
	}
	return strings.Trim(aws.ToString(out.ETag), `"`), nil
}

func (s *s3Store) Get(ctx context.Context, bucket, key string) (io.ReadCloser, error) {
	c, err := s.get(ctx)
	if err != nil {
		return nil, err
	}
	out, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		return nil, objectError("GetObject", bucket, key, err)
	}
	return out.Body, nil
}

func (s *s3Store) List(ctx context.Context, bucket, prefix, token string) ([]Object, string, error) {
	c, err := s.get(ctx)
	if err != nil {
		return nil, "", err
	}
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	in := &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix)}
	if token != "" {
		in.ContinuationToken = aws.String(token)
	}
	out, err := c.ListObjectsV2(ctx, in)
	if err != nil {
		return nil, "", objectError("ListObjectsV2", bucket, prefix, err)
	}
	objs := make([]Object, 0, len(out.Contents))
	for _, o := range out.Contents {
		objs = append(objs, Object{Key: aws.ToString(o.Key), Size: aws.ToInt64(o.Size)})
	}
	next := ""
	if aws.ToBool(out.IsTruncated) {
		next = aws.ToString(out.NextContinuationToken)
	}
	return objs, next, nil
}

// MemStore is an in-memory ObjectStore (tests). Buckets must be created
// with CreateBucket; a missing bucket answers NoSuchBucket.
type MemStore struct {
	mu      sync.Mutex
	buckets map[string]map[string][]byte
	// PageSize is the listing page size (default 1000).
	PageSize int
	// FailPut, when set, is called before each Put; a non-nil error is
	// returned instead (fault injection).
	FailPut func(bucket, key string) error
}

// NewMemStore returns an empty MemStore.
func NewMemStore() *MemStore { return &MemStore{buckets: map[string]map[string][]byte{}} }

// CreateBucket adds an empty bucket.
func (m *MemStore) CreateBucket(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.buckets[name] == nil {
		m.buckets[name] = map[string][]byte{}
	}
}

// Object returns the bytes of an object (nil, false when absent).
func (m *MemStore) Object(bucket, key string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.buckets[bucket][key]
	return b, ok
}

// Keys returns the keys of a bucket starting with prefix, sorted.
func (m *MemStore) Keys(bucket, prefix string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for k := range m.buckets[bucket] {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func (m *MemStore) Put(_ context.Context, bucket, key string, body []byte) (string, error) {
	if m.FailPut != nil {
		if err := m.FailPut(bucket, key); err != nil {
			return "", err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.buckets[bucket]
	if b == nil {
		return "", &ObjectError{Op: "PutObject", Bucket: bucket, Key: key, Code: "NoSuchBucket", Message: "The specified bucket does not exist"}
	}
	b[key] = append([]byte(nil), body...)
	sum := md5.Sum(body)
	return hex.EncodeToString(sum[:]), nil
}

func (m *MemStore) Get(_ context.Context, bucket, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.buckets[bucket]
	if b == nil {
		return nil, &ObjectError{Op: "GetObject", Bucket: bucket, Key: key, Code: "NoSuchBucket", Message: "The specified bucket does not exist"}
	}
	v, ok := b[key]
	if !ok {
		return nil, &ObjectError{Op: "GetObject", Bucket: bucket, Key: key, Code: "NoSuchKey", Message: "The specified key does not exist."}
	}
	return io.NopCloser(bytes.NewReader(v)), nil
}

func (m *MemStore) List(_ context.Context, bucket, prefix, token string) ([]Object, string, error) {
	m.mu.Lock()
	b := m.buckets[bucket]
	if b == nil {
		m.mu.Unlock()
		return nil, "", &ObjectError{Op: "ListObjectsV2", Bucket: bucket, Key: prefix, Code: "NoSuchBucket", Message: "The specified bucket does not exist"}
	}
	var keys []string
	for k := range b {
		if strings.HasPrefix(k, prefix) && k > token {
			keys = append(keys, k)
		}
	}
	sizes := map[string]int64{}
	for _, k := range keys {
		sizes[k] = int64(len(b[k]))
	}
	m.mu.Unlock()
	sort.Strings(keys)
	n := m.PageSize
	if n <= 0 {
		n = 1000
	}
	next := ""
	if len(keys) > n {
		keys = keys[:n]
		next = keys[n-1]
	}
	out := make([]Object, len(keys))
	for i, k := range keys {
		out[i] = Object{Key: k, Size: sizes[k]}
	}
	return out, next, nil
}
