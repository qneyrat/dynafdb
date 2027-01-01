package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/qneyrat/dynafdb/internal/export"
)

// S3 exports and imports (package export). Credentials: a static pair,
// else the standard AWS chain (AWS_ACCESS_KEY_ID..., shared files, instance
// role).
//
//	-s3-endpoint     S3 endpoint URL (S3-compatible server); empty: AWS S3
//	-s3-region       signing region (default: the AWS chain, else us-east-1)
//	-s3-path-style   path-style addressing (default true when -s3-endpoint is set)
//	-s3-access-key   static access key (default $DYNAFDB_S3_ACCESS_KEY)
//	-s3-secret-key-file F  file holding the static secret key (default
//	                 $DYNAFDB_S3_SECRET_KEY); -s3-secret-key S still works
//	                 but shows in ps and /proc/<pid>/cmdline: prefer the file
//	                 or the variable
//	-export-min-incremental  shortest incremental export period (15 min, DynamoDB's from memory; lower it only for tests)
//
// A static pair is both keys or none: one without the other is refused at
// startup (package export would ignore a lone secret).
var exportFlags struct {
	endpoint, region, accessKey, secretKey string
	secretKeyFile                          string
	pathStyle                              string
	policy                                 *export.BucketPolicy // -s3-buckets, nil for "*"
	minIncremental                         time.Duration
	buckets                                string
}

// Environment variables of the static S3 credentials.
const (
	envS3AccessKey = "DYNAFDB_S3_ACCESS_KEY"
	envS3SecretKey = "DYNAFDB_S3_SECRET_KEY"
)

func init() {
	flag.StringVar(&exportFlags.endpoint, "s3-endpoint", "", "S3 endpoint URL for exports and imports (empty: AWS S3)")
	flag.StringVar(&exportFlags.region, "s3-region", "", "S3 signing region (default: AWS chain, else us-east-1)")
	flag.StringVar(&exportFlags.accessKey, "s3-access-key", "", "S3 access key (default $"+envS3AccessKey+", else the AWS chain)")
	flag.StringVar(&exportFlags.secretKeyFile, "s3-secret-key-file", "", "file holding the S3 secret key (default $"+envS3SecretKey+", else the AWS chain)")
	flag.StringVar(&exportFlags.secretKey, "s3-secret-key", "", "S3 secret key; visible in the process list: prefer -s3-secret-key-file or $"+envS3SecretKey)
	flag.StringVar(&exportFlags.buckets, "s3-buckets", "", "where clients may export to and import from: comma-separated bucket or bucket/prefix (empty: exports and imports are refused; \"*\": every bucket the server's credentials open)")
	flag.DurationVar(&exportFlags.minIncremental, "export-min-incremental", export.DefaultMinIncremental, "shortest incremental export period")
	flag.StringVar(&exportFlags.pathStyle, "s3-path-style", "", "path-style S3 addressing: true or false (default true with -s3-endpoint)")
}

// resolveS3Credentials resolves the static S3 credentials into
// exportFlags (after flag.Parse): the flags, else the secret file, else the
// environment.
func resolveS3Credentials(log *slog.Logger) error {
	ak, sk, err := s3Credentials(exportFlags.accessKey, exportFlags.secretKey, exportFlags.secretKeyFile, os.Getenv)
	if err != nil {
		return err
	}
	if exportFlags.secretKey != "" {
		log.Warn("-s3-secret-key is visible in the process list; prefer -s3-secret-key-file or $" + envS3SecretKey)
	}
	exportFlags.accessKey, exportFlags.secretKey = ak, sk
	if exportFlags.buckets != "*" {
		if exportFlags.policy, err = export.ParseBuckets(exportFlags.buckets); err != nil {
			return fmt.Errorf("-s3-buckets: %w", err)
		}
	}
	return nil
}

// s3Credentials picks the static S3 pair: access key from the flag or
// $DYNAFDB_S3_ACCESS_KEY; secret from the flag, the file (trimmed) or
// $DYNAFDB_S3_SECRET_KEY. Both or none.
func s3Credentials(accessFlag, secretFlag, secretFile string, getenv func(string) string) (ak, sk string, err error) {
	ak = accessFlag
	if ak == "" {
		ak = getenv(envS3AccessKey)
	}
	switch {
	case secretFlag != "" && secretFile != "":
		return "", "", errors.New("-s3-secret-key and -s3-secret-key-file are exclusive")
	case secretFlag != "":
		sk = secretFlag
	case secretFile != "":
		b, err := os.ReadFile(secretFile)
		if err != nil {
			return "", "", fmt.Errorf("-s3-secret-key-file: %w", err)
		}
		if sk = strings.TrimSpace(string(b)); sk == "" {
			return "", "", fmt.Errorf("-s3-secret-key-file %s is empty", secretFile)
		}
	default:
		sk = getenv(envS3SecretKey)
	}
	if (ak == "") != (sk == "") {
		return "", "", fmt.Errorf("static S3 credentials need both an access key (-s3-access-key or $%s) and a secret key (-s3-secret-key-file or $%s), or neither (AWS chain)", envS3AccessKey, envS3SecretKey)
	}
	return ak, sk, nil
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
	return export.Config{MinIncremental: mi, Buckets: exportFlags.policy, S3: export.S3Config{Endpoint: exportFlags.endpoint, Region: exportFlags.region,
		AccessKey: exportFlags.accessKey, SecretKey: exportFlags.secretKey, PathStyle: ps}}
}
