package main

import (
	"fmt"
	"os"

	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
)

// envArchive is the S3 archive the S3_* variables name.
func envArchive() (*archive.S3, error) {
	var ca []byte
	if file := os.Getenv("S3_CA_FILE"); file != "" {
		var err error
		if ca, err = os.ReadFile(file); err != nil {
			return nil, fmt.Errorf("S3_CA_FILE: %w", err)
		}
	}
	return archive.New(archive.Config{
		Endpoint: os.Getenv("S3_ENDPOINT"), Region: os.Getenv("S3_REGION"),
		Bucket: os.Getenv("S3_BUCKET"), Prefix: os.Getenv("S3_PREFIX"),
		AccessKey: os.Getenv("S3_ACCESS_KEY"), SecretKey: os.Getenv("S3_SECRET_KEY"),
		CABundle: ca, PathStyle: true,
	})
}
