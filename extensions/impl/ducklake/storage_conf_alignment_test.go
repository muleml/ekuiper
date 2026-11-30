package ducklake

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

const sinkMetadataPath = "../../sinks/ducklake/ducklake.json"

// declaredStorageProperties returns the property names the sink metadata
// declares. The metadata is the configuration contract of the sink: a field that
// reads a name the contract does not declare is a field nobody can ever set.
func declaredStorageProperties(t *testing.T) map[string]bool {
	t.Helper()

	raw, err := os.ReadFile(sinkMetadataPath)
	require.NoError(t, err)

	var metadata struct {
		Properties []struct {
			Name string `json:"name"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &metadata))

	declared := make(map[string]bool, len(metadata.Properties))
	for _, property := range metadata.Properties {
		declared[property.Name] = true
	}

	return declared
}

// TestStorageConfReadsOnlyDeclaredProperties pins every storage field to a
// property the sink metadata declares. Without it the struct and the contract
// drift apart in silence, and the sink reads names no caller can produce.
func TestStorageConfReadsOnlyDeclaredProperties(t *testing.T) {
	declared := declaredStorageProperties(t)

	storageType := reflect.TypeOf(StorageConf{})
	for i := 0; i < storageType.NumField(); i++ {
		field := storageType.Field(i)
		property := field.Tag.Get("json")

		require.NotEmpty(t, property, "storage field %s declares no json tag", field.Name)
		require.True(t, declared[property],
			"storage field %s reads property %q, which the sink metadata does not declare", field.Name, property)
	}
}

// TestS3SecretEmitsOnlyDeclaredTransportMembers pins which members of the s3
// secret reach DuckDB. A member the connection does not declare is left to the
// DuckDB default instead of being forced to a value the sink invents, because the
// two disagree on the defaults: DuckDB uses HTTPS and vhost url style for S3,
// while the sink used to force HTTP and path.
func TestS3SecretEmitsOnlyDeclaredTransportMembers(t *testing.T) {
	tests := []struct {
		name     string
		storage  map[string]any
		expected string
	}{
		{
			name: "undeclared transport members keep the duckdb defaults",
			storage: map[string]any{
				"storage_type":     "s3",
				"storage_endpoint": "minio:9000",
				"storage_bucket":   "ducklake",
				"storage_key_id":   "test_id",
				"storage_secret":   "test_secret",
			},
			expected: "CREATE OR REPLACE SECRET s3_secret (TYPE s3, KEY_ID 'test_id', SECRET 'test_secret', ENDPOINT 'minio:9000');",
		},
		{
			name: "declared transport members are emitted",
			storage: map[string]any{
				"storage_type":       "s3",
				"storage_endpoint":   "minio:9000",
				"storage_bucket":     "ducklake",
				"storage_key_id":     "test_id",
				"storage_secret":     "test_secret",
				"storage_use_ssl":    true,
				"storage_path_style": "vhost",
				"storage_verify_ssl": false,
				"storage_region":     "eu-west-1",
			},
			expected: "CREATE OR REPLACE SECRET s3_secret (TYPE s3, KEY_ID 'test_id', SECRET 'test_secret', ENDPOINT 'minio:9000', USE_SSL TRUE, URL_STYLE 'vhost', REGION 'eu-west-1', VERIFY_SSL FALSE);",
		},
		{
			name: "a false use_ssl survives the decode",
			storage: map[string]any{
				"storage_type":     "s3",
				"storage_endpoint": "minio:9000",
				"storage_bucket":   "ducklake",
				"storage_key_id":   "test_id",
				"storage_secret":   "test_secret",
				"storage_use_ssl":  false,
			},
			expected: "CREATE OR REPLACE SECRET s3_secret (TYPE s3, KEY_ID 'test_id', SECRET 'test_secret', ENDPOINT 'minio:9000', USE_SSL FALSE);",
		},
		{
			name: "the role arm carries the transport members too",
			storage: map[string]any{
				"storage_type":                "s3",
				"storage_endpoint":            "s3.eu-west-1.amazonaws.com",
				"storage_bucket":              "ducklake",
				"storage_authentication_type": "aws_iam_role",
				"storage_use_ssl":             true,
				"storage_path_style":          "vhost",
				"storage_region":              "eu-west-1",
			},
			expected: "CREATE OR REPLACE SECRET s3_secret (TYPE s3, PROVIDER credential_chain, ENDPOINT 's3.eu-west-1.amazonaws.com', USE_SSL TRUE, URL_STYLE 'vhost', REGION 'eu-west-1');",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := &DuckLakeSink{}
			require.NoError(t, sink.configure(map[string]any{"storage": tt.storage, "table": "table"}))

			query, err := queryCreateStorageSecret(sink.conf.Storage)
			require.NoError(t, err)
			require.Equal(t, tt.expected, query)
		})
	}
}
