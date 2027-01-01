package export

import "testing"

func TestBucketPolicy(t *testing.T) {
	p, err := ParseBuckets("backups, shared/dynafdb/")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		bucket, prefix string
		ok             bool
	}{
		{"backups", "", true}, {"backups", "any/thing", true},
		{"shared", "dynafdb", true}, {"shared", "dynafdb/a", true},
		{"shared", "", false}, {"shared", "dynafdb-other", false}, {"shared", "/dynafdb", false},
		{"other", "", false}, {"backups2", "", false},
	} {
		if got := p.allows(c.bucket, c.prefix); got != c.ok {
			t.Errorf("s3://%s/%s: %v, want %v", c.bucket, c.prefix, got, c.ok)
		}
	}
	if none, err := ParseBuckets(""); err != nil || none.allows("backups", "") {
		t.Error("an empty policy must allow nothing")
	}
	if !(*BucketPolicy)(nil).allows("b", "") {
		t.Error("no policy allows everything")
	}
	if _, err := ParseBuckets("*"); err == nil {
		t.Error("a wildcard is not a bucket")
	}
}
