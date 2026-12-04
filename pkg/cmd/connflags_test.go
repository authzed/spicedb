package cmd

import (
	"testing"

	"github.com/jzelinskie/cobrautil/v2"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	dscmd "github.com/authzed/spicedb/pkg/cmd/datastore"
	"github.com/authzed/spicedb/pkg/cmd/server"
)

// connFlagCommands builds every command that registers the datastore connection
// flags, each paired with the function it uses to resolve them into a connection URI.
func connFlagCommands(t *testing.T) map[string]func() (*cobra.Command, func() (string, error)) {
	datastoreCommand := func(build func(cfg *dscmd.Config) *cobra.Command) func() (*cobra.Command, func() (string, error)) {
		return func() (*cobra.Command, func() (string, error)) {
			cfg := dscmd.NewConfigWithOptionsAndDefaults()
			cmd := build(cfg)
			require.NoError(t, dscmd.RegisterDatastoreFlagsWithPrefix(cmd.Flags(), "", cfg))
			return cmd, func() (string, error) { return dscmd.ConnectionURI(cfg) }
		}
	}

	return map[string]func() (*cobra.Command, func() (string, error)){
		"serve": func() (*cobra.Command, func() (string, error)) {
			config := server.NewConfigWithOptionsAndDefaults()
			cmd := NewServeCommand("spicedb", config)
			require.NoError(t, RegisterServeFlags(cmd, config))
			return cmd, func() (string, error) { return dscmd.ConnectionURI(&config.DatastoreConfig) }
		},
		"migrate": func() (*cobra.Command, func() (string, error)) {
			cmd := NewMigrateCommand("spicedb")
			RegisterMigrateFlags(cmd)
			return cmd, func() (string, error) {
				cfg, err := migrateConfigFromFlags(cmd)
				if err != nil {
					return "", err
				}
				return cfg.DatastoreURI, nil
			}
		},
		"gc": datastoreCommand(func(cfg *dscmd.Config) *cobra.Command {
			return NewGCDatastoreCommand("spicedb", cfg)
		}),
		"repair": datastoreCommand(func(cfg *dscmd.Config) *cobra.Command {
			return NewRepairDatastoreCommand("spicedb", cfg)
		}),
		"delete-relationships": datastoreCommand(func(cfg *dscmd.Config) *cobra.Command {
			return NewDeleteRelationshipsCommand("spicedb", cfg, new(deleteRelationshipsFlags))
		}),
	}
}

// TestConnectionFlagsBehaveTheSameInEveryCommand runs the same flags and environment
// through every command that accepts the datastore connection flags.
//
//nolint:gosec // the credentials below are fixtures, not real secrets
func TestConnectionFlagsBehaveTheSameInEveryCommand(t *testing.T) {
	tests := []struct {
		name        string
		args        []string
		env         map[string]string
		expectedURI string
		expectedErr string
	}{
		{
			name:        "granular flags build the uri",
			args:        []string{"--datastore-engine=postgres", "--datastore-host=db.example.com", "--datastore-username=spicedb", "--datastore-password=secret", "--datastore-database=spicedb"},
			expectedURI: "postgres://spicedb:secret@db.example.com:5432/spicedb",
		},
		{
			name:        "repeated and comma-separated conn params",
			args:        []string{"--datastore-engine=postgres", "--datastore-host=db.example.com", "--datastore-conn-param=sslmode=verify-full,sslrootcert=/certs/ca.crt", "--datastore-conn-param=connect_timeout=5"},
			expectedURI: "postgres://db.example.com:5432?connect_timeout=5&sslmode=verify-full&sslrootcert=%2Fcerts%2Fca.crt",
		},
		{
			name: "granular values from the environment",
			args: []string{"--datastore-engine=postgres"},
			env: map[string]string{
				"SPICEDB_DATASTORE_HOST":       "db.example.com",
				"SPICEDB_DATASTORE_USERNAME":   "spicedb",
				"SPICEDB_DATASTORE_PASSWORD":   "secret",
				"SPICEDB_DATASTORE_CONN_PARAM": "application_name=spicedb,sslmode=require",
			},
			expectedURI: "postgres://spicedb:secret@db.example.com:5432?application_name=spicedb&sslmode=require",
		},
		{
			name: "a quoted pair from the environment keeps its comma",
			args: []string{"--datastore-engine=postgres"},
			env: map[string]string{
				"SPICEDB_DATASTORE_HOST":       "db.example.com",
				"SPICEDB_DATASTORE_CONN_PARAM": `"application_name=spicedb,primary",sslmode=require`,
			},
			expectedURI: "postgres://db.example.com:5432?application_name=spicedb%2Cprimary&sslmode=require",
		},
		{
			name: "allowed mysql conn params from the environment",
			args: []string{"--datastore-engine=mysql"},
			env: map[string]string{
				"SPICEDB_DATASTORE_HOST":       "db.example.com",
				"SPICEDB_DATASTORE_CONN_PARAM": "tls=true,timeout=5s",
			},
			expectedURI: "tcp(db.example.com:3306)/?parseTime=true&timeout=5s&tls=true",
		},
		{
			name: "a malformed conn param from the environment is reported",
			args: []string{"--datastore-engine=postgres"},
			env: map[string]string{
				"SPICEDB_DATASTORE_HOST":       "db.example.com",
				"SPICEDB_DATASTORE_CONN_PARAM": "sslmode",
			},
			expectedErr: "--datastore-conn-param value 1 must be a comma-separated list of key=value pairs",
		},
		{
			name:        "uri and a granular flag conflict",
			args:        []string{"--datastore-engine=postgres", "--datastore-conn-uri=postgres://db.example.com/spicedb", "--datastore-host=db.example.com"},
			expectedErr: "cannot specify both --datastore-conn-uri and --datastore-host",
		},
		{
			name: "uri and a granular value from the environment conflict",
			args: []string{"--datastore-engine=postgres", "--datastore-conn-uri=postgres://db.example.com/spicedb"},
			env: map[string]string{
				"SPICEDB_DATASTORE_CONN_PARAM": "sslmode=require",
			},
			expectedErr: "cannot specify both --datastore-conn-uri and --datastore-conn-param",
		},
		{
			name:        "empty granular flags alongside a uri are treated as unset",
			args:        []string{"--datastore-engine=postgres", "--datastore-conn-uri=postgres://db.example.com/spicedb", "--datastore-conn-param=", "--datastore-password="},
			expectedURI: "postgres://db.example.com/spicedb",
		},
		{
			name: "empty granular values from the environment alongside a uri are treated as unset",
			args: []string{"--datastore-engine=postgres", "--datastore-conn-uri=postgres://db.example.com/spicedb"},
			env: map[string]string{
				"SPICEDB_DATASTORE_HOST":       "",
				"SPICEDB_DATASTORE_CONN_PARAM": "",
			},
			expectedURI: "postgres://db.example.com/spicedb",
		},
		{
			name:        "granular flags without a host are rejected",
			args:        []string{"--datastore-engine=postgres", "--datastore-username=spicedb"},
			expectedErr: "--datastore-host is required when configuring the connection with --datastore-username",
		},
		{
			name:        "a password without a username is rejected",
			args:        []string{"--datastore-engine=postgres", "--datastore-host=db.example.com", "--datastore-password=secret"},
			expectedErr: "--datastore-password requires --datastore-username",
		},
		{
			name:        "a conn param that overrides the host is rejected",
			args:        []string{"--datastore-engine=cockroachdb", "--datastore-host=staging.internal", "--datastore-conn-param=host=prod.internal"},
			expectedErr: `connection parameter "host" is not supported with --datastore-conn-param; use --datastore-conn-uri instead`,
		},
		{
			name:        "a conn param that changes the schema is rejected",
			args:        []string{"--datastore-engine=postgres", "--datastore-host=db.example.com", "--datastore-conn-param=sslmode=require,options=-c search_path=archive"},
			expectedErr: `connection parameter "options" is not supported with --datastore-conn-param`,
		},
		{
			name: "a conn param from the environment that reads a service file is rejected",
			args: []string{"--datastore-engine=postgres"},
			env: map[string]string{
				"SPICEDB_DATASTORE_HOST":       "db.example.com",
				"SPICEDB_DATASTORE_CONN_PARAM": "service=prod,servicefile=/tmp/pg_service.conf",
			},
			expectedErr: "is not supported with --datastore-conn-param",
		},
		{
			name:        "a differently-cased allowed conn param is rejected",
			args:        []string{"--datastore-engine=postgres", "--datastore-host=db.example.com", "--datastore-conn-param=SSLMODE=require"},
			expectedErr: `connection parameter "SSLMODE" is not supported with --datastore-conn-param`,
		},
		{
			name:        "a mysql param the driver panics on is rejected",
			args:        []string{"--datastore-engine=mysql", "--datastore-host=db.example.com", "--datastore-conn-param=strict=false"},
			expectedErr: `connection parameter "strict" is not supported with --datastore-conn-param`,
		},
		{
			name:        "an engine without granular support is rejected",
			args:        []string{"--datastore-engine=spanner", "--datastore-host=db.example.com"},
			expectedErr: `datastore engine "spanner" does not support granular connection parameters`,
		},
	}

	for _, tt := range tests {
		for name, build := range connFlagCommands(t) {
			t.Run(tt.name+"/"+name, func(t *testing.T) {
				for key, value := range tt.env {
					t.Setenv(key, value)
				}

				cmd, connectionURI := build()
				require.NoError(t, cmd.Flags().Parse(tt.args))
				require.NoError(t, cobrautil.SyncViperPreRunE("spicedb")(cmd, nil))

				uri, err := connectionURI()
				if tt.expectedErr != "" {
					require.ErrorContains(t, err, tt.expectedErr)
					return
				}
				require.NoError(t, err)
				require.Equal(t, tt.expectedURI, uri)
			})
		}
	}
}
