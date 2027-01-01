package protocol

import (
	"net/http/httptest"
	"testing"
)

func TestCheckPresigned(t *testing.T) {
	const (
		whole  = "AWS4-HMAC-SHA256 Credential=AK/20261230/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=ab"
		short  = "AWS4-HMAC-SHA256 Credential=x/y, SignedHeaders=host, Signature=ab"
		none   = ""
		refuse = `{"__type":"com.amazon.coral.service#InvalidSignatureException"}`
		both   = `{"__type":"com.amazon.coral.service#InvalidSignatureException","message":"Found both 'X-Amz-Algorithm' as a query-string param and 'Authorization' as HTTP header."}`
		query  = `{"__type":"com.amazon.coral.service#InvalidQueryStringException"}`
	)
	for _, c := range []struct {
		op, query, auth, want string
	}{
		{"ListTables", "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=1", whole, refuse},
		{"ListTables", "X-Amz-Algorithm", whole, refuse},
		{"ListTables", "a=b&X%2dAmz%2DAlgorithm=x", whole, refuse},
		{"ListTables", "X-Amz-Algorithm=%41", whole, refuse},
		{"ListTables", "a=%zz&X-Amz-Algorithm=x", whole, query},
		{"ListTables", "X-Amz-Algorithm=x%4", whole, query},
		{"ListTables", "x-amz-algorithm=x&X-Amz-Signature=x", whole, ""},
		{"ListTables", "", whole, ""},
		{"ListTables", "X-Amz-Algorithm=x", none, ""},
		{"ListTables", "X-Amz-Algorithm=x", "aws4-hmac-sha256 x", ""},
		{"GetItem", "X-Amz-Algorithm=x", whole, both},
		{"PutItem", "a=%zz&X-Amz-Algorithm=x%", whole, both},
		{"GetItem", "X%2DAmz%2DAlgorithm=x", whole, ""},
		{"GetItem", "X%2DAmz%2DAlgorithm=x", short, refuse},
		{"GetItem", "X-Amz-Algorithm=x", "AWS4-HMAC-SHA256 garbage", refuse},
		{"GetItem", "X-Amz-Algorithm=x%zz", "AWS4-HMAC-SHA256 garbage", query},
	} {
		r := httptest.NewRequest("POST", "/?"+c.query, nil)
		if c.auth != none {
			r.Header.Set("Authorization", c.auth)
		}
		got := ""
		if err := checkPresigned(r, ServiceDynamoDB, c.op); err != nil {
			b, _ := err.(*Error).MarshalJSON()
			got = string(b)
		}
		if got != c.want {
			t.Errorf("%s ?%s %q: %s, want %s", c.op, c.query, c.auth, got, c.want)
		}
	}
}
