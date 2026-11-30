package ducklake

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestQueryCreateStorageSecretByAuthenticationType pins the s3 secret the sink
// creates for each arm of the storage authentication union. The access key arm
// keeps the members it always had; the role arm carries no key at all, because
// the credentials resolve through the chain of the machine the sink runs on, and
// a role that also declares keys is an error rather than a silent choice of one
// of the two.
func TestQueryCreateStorageSecretByAuthenticationType(t *testing.T) {
	tests := []struct {
		name     string
		conf     StorageConf
		expected string
		errStr   string
	}{
		{
			name: "access key arm omits the region when it is not declared",
			conf: StorageConf{
				Type:     "s3",
				Endpoint: "minio:9000",
				KeyId:    "test_id",
				Secret:   "test_secret",
				UrlStyle: "path",
			},
			expected: "CREATE OR REPLACE SECRET s3_secret (TYPE s3, KEY_ID 'test_id', SECRET 'test_secret', ENDPOINT 'minio:9000', URL_STYLE 'path');",
		},
		{
			name: "access key arm carries the declared region",
			conf: StorageConf{
				Type:     "s3",
				Endpoint: "minio:9000",
				KeyId:    "test_id",
				Secret:   "test_secret",
				UrlStyle: "path",
				Region:   "eu-west-1",
			},
			expected: "CREATE OR REPLACE SECRET s3_secret (TYPE s3, KEY_ID 'test_id', SECRET 'test_secret', ENDPOINT 'minio:9000', URL_STYLE 'path', REGION 'eu-west-1');",
		},
		{
			name: "role arm asks the credential chain for the keys",
			conf: StorageConf{
				Type:            "s3",
				Endpoint:        "s3.eu-west-1.amazonaws.com",
				StorageAuthType: "aws_iam_role",
				UrlStyle:        "path",
				UseSSL:          boolPointer(true),
				Region:          "eu-west-1",
			},
			expected: "CREATE OR REPLACE SECRET s3_secret (TYPE s3, PROVIDER credential_chain, ENDPOINT 's3.eu-west-1.amazonaws.com', USE_SSL TRUE, URL_STYLE 'path', REGION 'eu-west-1');",
		},
		{
			name: "role arm declares no region when the connection declares none",
			conf: StorageConf{
				Type:            "s3",
				Endpoint:        "minio:9000",
				StorageAuthType: "aws_iam_role",
				UrlStyle:        "path",
			},
			expected: "CREATE OR REPLACE SECRET s3_secret (TYPE s3, PROVIDER credential_chain, ENDPOINT 'minio:9000', URL_STYLE 'path');",
		},
		{
			name: "role arm rejects the keys of the other arm",
			conf: StorageConf{
				Type:            "s3",
				Endpoint:        "minio:9000",
				StorageAuthType: "aws_iam_role",
				KeyId:           "test_id",
				Secret:          "test_secret",
			},
			errStr: "role authentication declares no credential member",
		},
		{
			name: "access key arm rejects the keys of no arm",
			conf: StorageConf{
				Type:            "s3",
				Endpoint:        "minio:9000",
				StorageAuthType: "access_key",
			},
			errStr: "access key authentication is required",
		},
		{
			name: "an unknown arm is refused",
			conf: StorageConf{
				Type:            "s3",
				Endpoint:        "minio:9000",
				StorageAuthType: "web_identity",
			},
			errStr: "storage authentication type",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			query, err := queryCreateStorageSecret(tt.conf)
			if tt.errStr != "" {
				require.Error(t, err)
				require.ErrorContains(t, err, tt.errStr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.expected, query)
		})
	}
}

func boolPointer(v bool) *bool {
	return &v
}

// TestConfigureValidatesTheStorageUnion pins the checks provisioning performs on
// the storage block: the authentication union and the url style vocabulary. Both
// are enforced when the sink is provisioned, because a configuration the sink
// cannot turn into a secret must be refused before a stream starts, not after.
func TestConfigureValidatesTheStorageUnion(t *testing.T) {
	accessKeyStorage := func() map[string]any {
		return map[string]any{
			"storage_type":     "s3",
			"storage_endpoint": "minio:9000",
			"storage_bucket":   "ducklake",
			"storage_key_id":   "test_id",
			"storage_secret":   "test_secret",
		}
	}

	tests := []struct {
		name   string
		mutate func(storage map[string]any)
		errStr string
	}{
		{
			name: "the access key arm keeps its keys",
		},
		{
			name: "the role arm carries no credential member",
			mutate: func(storage map[string]any) {
				delete(storage, "storage_key_id")
				delete(storage, "storage_secret")
				storage["storage_authentication_type"] = "aws_iam_role"
			},
		},
		{
			name: "the role arm rejects the keys of the other arm",
			mutate: func(storage map[string]any) {
				storage["storage_authentication_type"] = "aws_iam_role"
			},
			errStr: "role authentication declares no credential member",
		},
		{
			name: "the access key arm rejects a half credential",
			mutate: func(storage map[string]any) {
				delete(storage, "storage_secret")
			},
			errStr: "access key authentication is required",
		},
		{
			name: "an unknown arm is refused",
			mutate: func(storage map[string]any) {
				storage["storage_authentication_type"] = "web_identity"
			},
			errStr: `unsupported storage authentication type "web_identity"`,
		},
		{
			name: "the manager url style dialect is refused with the vocabulary to use",
			mutate: func(storage map[string]any) {
				storage["storage_path_style"] = "virtual_hosted"
			},
			errStr: `unsupported storage url style "virtual_hosted": use path or vhost`,
		},
		{
			name: "the duckdb url style is accepted: path",
			mutate: func(storage map[string]any) {
				storage["storage_path_style"] = "path"
			},
		},
		{
			name: "the duckdb url style is accepted: vhost",
			mutate: func(storage map[string]any) {
				storage["storage_path_style"] = "vhost"
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			storage := accessKeyStorage()
			if tt.mutate != nil {
				tt.mutate(storage)
			}

			err := (&DuckLakeSink{}).configure(map[string]any{"storage": storage, "table": "table"})
			if tt.errStr == "" {
				require.NoError(t, err)
				return
			}

			require.Error(t, err)
			require.Contains(t, err.Error(), tt.errStr)
		})
	}
}
