package main

import (
	"flag"
	"time"

	"github.com/qneyrat/dynafdb/internal/export"
)

// S3 exports and imports (package export). Credentials: -s3-access-key and
// -s3-secret-key, else the standard AWS chain (AWS_ACCESS_KEY_ID...,
// shared files, instance role).
//
//	-s3-endpoint     S3 endpoint URL (S3-compatible server); empty: AWS S3
//	-s3-region       signing region (default: the AWS chain, else us-east-1)
//	-s3-path-style   path-style addressing (default true when -s3-endpoint is set)
//	-s3-access-key, -s3-secret-key  static credentials
//	-export-min-incremental  shortest incremental export period (15 min, DynamoDB's from memory; lower it only for tests)
var exportFlags struct {
	endpoint, region, accessKey, secretKey string
	pathStyle                              string
	minIncremental                         time.Duration
}

func init() {
	flag.StringVar(&exportFlags.endpoint, "s3-endpoint", "", "S3 endpoint URL for exports and imports (empty: AWS S3)")
	flag.StringVar(&exportFlags.region, "s3-region", "", "S3 signing region (default: AWS chain, else us-east-1)")
	flag.StringVar(&exportFlags.accessKey, "s3-access-key", "", "S3 access key (default: AWS chain)")
	flag.StringVar(&exportFlags.secretKey, "s3-secret-key", "", "S3 secret key (default: AWS chain)")
	flag.DurationVar(&exportFlags.minIncremental, "export-min-incremental", export.DefaultMinIncremental, "shortest incremental export period")
	flag.StringVar(&exportFlags.pathStyle, "s3-path-style", "", "path-style S3 addressing: true or false (default true with -s3-endpoint)")
}

func exportConfig() export.Config {
	ps := exportFlags.endpoint != ""
	switch exportFlags.pathStyle {
	case "true":
		ps = true
	case "false":
		ps = false
	}
	mi := exportFlags.minIncremental
	if mi == 0 {
		mi = -1 // no minimum
	}
	return export.Config{MinIncremental: mi, S3: export.S3Config{Endpoint: exportFlags.endpoint, Region: exportFlags.region,
		AccessKey: exportFlags.accessKey, SecretKey: exportFlags.secretKey, PathStyle: ps}}
}
