package export

import (
	"fmt"
	"strings"

	"github.com/qneyrat/dynafdb/internal/protocol"
)

// BucketPolicy lists the buckets, or prefixes in a bucket, a client may
// name.
type BucketPolicy struct{ places []place }

type place struct{ bucket, prefix string }

// ParseBuckets reads "bucket" and "bucket/prefix" entries separated by
// commas. A prefix is a folder: "b/exports" allows "exports" and
// "exports/...", not "exports-other".
func ParseBuckets(s string) (*BucketPolicy, error) {
	p := &BucketPolicy{}
	for _, e := range strings.Split(s, ",") {
		if e = strings.TrimSpace(e); e == "" {
			continue
		}
		b, prefix, _ := strings.Cut(e, "/")
		if !bucketPattern.MatchString(b) {
			return nil, fmt.Errorf("bad bucket name %q", b)
		}
		p.places = append(p.places, place{b, strings.TrimRight(prefix, "/")})
	}
	return p, nil
}

func (p *BucketPolicy) allows(bucket, prefix string) bool {
	if p == nil {
		return true
	}
	for _, a := range p.places {
		if a.bucket == bucket && (a.prefix == "" || prefix == a.prefix || strings.HasPrefix(prefix, a.prefix+"/")) {
			return true
		}
	}
	return false
}

func (s *Service) checkBucket(bucket, prefix string) error {
	if s.cfg.Buckets.allows(bucket, prefix) {
		return nil
	}
	return protocol.NewAccessDeniedException("This server does not allow exports to or imports from s3://" + bucket + "/" + prefix)
}
