package catalog

import "strings"

// MsgInvalidARN is DynamoDB Local's answer to a TableName that starts with
// "arn:" but is not a DynamoDB table ARN.
const MsgInvalidARN = "Valid ARN format is 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', where Resource name must have length less than or equal to 255, Resource name must have length greater than or equal to 3, Resource name must satisfyregular expression pattern: [a-zA-Z0-9_.-]+"

// ResolveTableName accepts a table ARN in place of a TableName, as DynamoDB
// does for the data plane ("arn:<partition>:dynamodb:<region>:<account>:table/<name>").
// It returns the table name the request designates: name itself when it
// does not start with "arn:", the resource name of the ARN otherwise, which
// the caller validates as any TableName. DynamoDB Local's rules (observed):
// six ':' fields, a non-empty partition, the vendor "dynamodb", a resource
// "table/<name>"; the region and the account are not checked, and anything
// else is MsgInvalidARN. The real service also checks the region and the
// account (ExtendDB suite, tests/python/test_nul_arn_shapes.py; not
// implemented).
func ResolveTableName(name *string) (*string, error) {
	if name == nil || !strings.HasPrefix(*name, "arn:") {
		return name, nil
	}
	f := strings.SplitN(*name, ":", 6)
	if len(f) != 6 || f[1] == "" || f[2] != "dynamodb" {
		return nil, validation(MsgInvalidARN)
	}
	res, ok := strings.CutPrefix(f[5], "table/")
	if !ok {
		return nil, validation(MsgInvalidARN)
	}
	return &res, nil
}
