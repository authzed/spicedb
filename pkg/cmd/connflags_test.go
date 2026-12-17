package cmd

import (
	"io"
	"slices"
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
	// The granular flags of a complete connection, for cases about something else.
	granular := func(engine string, more ...string) []string {
		return append([]string{"--datastore-engine=" + engine, "--datastore-host=db.example.com", "--datastore-username=spicedb", "--datastore-database=spicedb"}, more...)
	}

	tests := []struct {
		name        string
		args        []string
		env         map[string]string
		expectedURI string
		expectedErr string
	}{
		{
			name:        "granular flags build the uri",
			args:        granular("postgres", "--datastore-password=secret"),
			expectedURI: "postgres://spicedb:secret@db.example.com:5432/spicedb",
		},
		{
			name:        "repeated and comma-separated conn params",
			args:        granular("postgres", "--datastore-conn-param=sslmode=verify-full,sslrootcert=/certs/ca.crt", "--datastore-conn-param=connect_timeout=5"),
			expectedURI: "postgres://spicedb@db.example.com:5432/spicedb?connect_timeout=5&sslmode=verify-full&sslrootcert=%2Fcerts%2Fca.crt",
		},
		{
			name: "granular values from the environment",
			args: []string{"--datastore-engine=postgres"},
			env: map[string]string{
				"SPICEDB_DATASTORE_HOST":       "db.example.com",
				"SPICEDB_DATASTORE_PORT":       "6432",
				"SPICEDB_DATASTORE_USERNAME":   "spicedb",
				"SPICEDB_DATASTORE_PASSWORD":   "secret",
				"SPICEDB_DATASTORE_DATABASE":   "spicedb",
				"SPICEDB_DATASTORE_CONN_PARAM": "application_name=spicedb,sslmode=require",
			},
			expectedURI: "postgres://spicedb:secret@db.example.com:6432/spicedb?application_name=spicedb&sslmode=require",
		},
		{
			name:        "a quoted pair from the environment keeps its comma",
			args:        granular("postgres"),
			env:         map[string]string{"SPICEDB_DATASTORE_CONN_PARAM": `"application_name=spicedb,primary",sslmode=require`},
			expectedURI: "postgres://spicedb@db.example.com:5432/spicedb?application_name=spicedb%2Cprimary&sslmode=require",
		},
		{
			name:        "allowed mysql conn params from the environment",
			args:        granular("mysql"),
			env:         map[string]string{"SPICEDB_DATASTORE_CONN_PARAM": "tls=true,timeout=5s"},
			expectedURI: "spicedb@tcp(db.example.com:3306)/spicedb?parseTime=true&timeout=5s&tls=true",
		},
		{
			name:        "a malformed conn param from the environment is reported",
			args:        granular("postgres"),
			env:         map[string]string{"SPICEDB_DATASTORE_CONN_PARAM": "sslmode"},
			expectedErr: "--datastore-conn-param value 1 must be a comma-separated list of key=value pairs",
		},
		{
			name:        "an unterminated quote in a conn param from the environment is reported",
			args:        granular("postgres"),
			env:         map[string]string{"SPICEDB_DATASTORE_CONN_PARAM": `"application_name=client,sslmode=verify-full`},
			expectedErr: "--datastore-conn-param value 1 is not a comma-separated list of key=value pairs",
		},
		{
			name:        "uri and a granular flag conflict",
			args:        []string{"--datastore-engine=postgres", "--datastore-conn-uri=postgres://db.example.com/spicedb", "--datastore-host=db.example.com"},
			expectedErr: "cannot specify both --datastore-conn-uri and --datastore-host",
		},
		{
			name:        "uri and a granular value from the environment conflict",
			args:        []string{"--datastore-engine=postgres", "--datastore-conn-uri=postgres://db.example.com/spicedb"},
			env:         map[string]string{"SPICEDB_DATASTORE_CONN_PARAM": "sslmode=require"},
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
			name:        "a host without a username is rejected",
			args:        []string{"--datastore-engine=postgres", "--datastore-host=db.example.com", "--datastore-database=spicedb", "--datastore-password=secret"},
			expectedErr: "--datastore-username is required with --datastore-host",
		},
		{
			name:        "a host without a database is rejected",
			args:        []string{"--datastore-engine=mysql", "--datastore-host=db.example.com", "--datastore-username=spicedb"},
			expectedErr: "--datastore-database is required with --datastore-host",
		},
		{
			name:        "a port that adds a second server is rejected",
			args:        granular("postgres", "--datastore-port=5432,prod.internal:5432"),
			expectedErr: "--datastore-port must be a number from 1 to 65535",
		},
		{
			name:        "a port from the environment that is not a number is rejected",
			args:        granular("mysql"),
			env:         map[string]string{"SPICEDB_DATASTORE_PORT": "http"},
			expectedErr: "--datastore-port must be a number from 1 to 65535",
		},
		{
			name:        "a list of hosts is rejected",
			args:        []string{"--datastore-engine=cockroachdb", "--datastore-host=staging.internal,prod.internal", "--datastore-username=spicedb", "--datastore-database=spicedb"},
			expectedErr: "--datastore-host must be a single hostname or IP address",
		},
		{
			name:        "a database with a leading slash is rejected",
			args:        []string{"--datastore-engine=postgres", "--datastore-host=db.example.com", "--datastore-username=spicedb", "--datastore-database=/archive"},
			expectedErr: "--datastore-database must not contain a slash",
		},
		{
			name:        "a conn param that overrides the host is rejected",
			args:        granular("cockroachdb", "--datastore-conn-param=host=prod.internal"),
			expectedErr: `connection parameter "host" is not supported with --datastore-conn-param; use --datastore-conn-uri instead`,
		},
		{
			name:        "a conn param that changes the schema is rejected",
			args:        granular("postgres", "--datastore-conn-param=sslmode=require,options=-c search_path=archive"),
			expectedErr: `connection parameter "options" is not supported with --datastore-conn-param`,
		},
		{
			name:        "a conn param from the environment that reads a service file is rejected",
			args:        granular("postgres"),
			env:         map[string]string{"SPICEDB_DATASTORE_CONN_PARAM": "service=prod,servicefile=/tmp/pg_service.conf"},
			expectedErr: "is not supported with --datastore-conn-param",
		},
		{
			name:        "a differently-cased allowed conn param is rejected",
			args:        granular("postgres", "--datastore-conn-param=SSLMODE=require"),
			expectedErr: `connection parameter "SSLMODE" is not supported with --datastore-conn-param`,
		},
		{
			name:        "an invalid value of an allowed conn param is rejected",
			args:        granular("postgres", "--datastore-conn-param=default_query_exec_mode=fast"),
			expectedErr: `invalid value for connection parameter "default_query_exec_mode"`,
		},
		{
			name:        "a mysql param the driver panics on is rejected",
			args:        granular("mysql", "--datastore-conn-param=strict=false"),
			expectedErr: `connection parameter "strict" is not supported with --datastore-conn-param`,
		},
		{
			name:        "an engine without granular support is rejected",
			args:        granular("spanner"),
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

// TestCommandsRejectInvalidConnectionFlagsWhenRun executes each command as the binary
// does, from its registration under the root or datastore command through flag
// parsing and its own run function, and asserts that it stops on connection flags
// that fail validation. This covers the wiring that the test above calls directly.
//
// Only rejected inputs are run this way: an accepted one would go on to open the
// datastore.
func TestCommandsRejectInvalidConnectionFlagsWhenRun(t *testing.T) {
	deleteArgs := []string{
		"delete-relationships", "--yes",
		"--resource-type=" + anyToken, "--resource-id=" + anyToken, "--resource-id-prefix=" + anyToken, "--relation=" + anyToken,
		"--subject-type=" + anyToken, "--subject-id=" + anyToken, "--subject-relation=" + anyToken,
	}

	commands := map[string]struct {
		build func(t *testing.T) *cobra.Command
		args  []string
	}{
		"serve": {
			build: func(t *testing.T) *cobra.Command {
				config := server.NewConfigWithOptionsAndDefaults()
				cmd := NewServeCommand("spicedb", config)
				require.NoError(t, RegisterRootFlags(cmd))
				require.NoError(t, RegisterServeFlags(cmd, config))
				return cmd
			},
			args: []string{"--grpc-preshared-key=some-key"},
		},
		"migrate":              {build: newDatastoreCommandForTest, args: []string{"migrate", "head"}},
		"gc":                   {build: newDatastoreCommandForTest, args: []string{"gc"}},
		"repair":               {build: newDatastoreCommandForTest, args: []string{"repair", "transaction-ids"}},
		"delete-relationships": {build: newDatastoreCommandForTest, args: deleteArgs},
	}

	inputs := []struct {
		name        string
		args        []string
		expectedErr string
	}{
		{
			name:        "uri and a granular flag",
			args:        []string{"--datastore-engine=postgres", "--datastore-conn-uri=postgres://db.example.com/spicedb", "--datastore-host=db.example.com"},
			expectedErr: "cannot specify both --datastore-conn-uri and --datastore-host",
		},
		{
			name:        "a port that adds a second server",
			args:        []string{"--datastore-engine=postgres", "--datastore-host=staging.internal", "--datastore-port=5432,prod.internal:5432", "--datastore-username=spicedb", "--datastore-database=spicedb"},
			expectedErr: "--datastore-port must be a number from 1 to 65535",
		},
		{
			name:        "a conn param that is not allowed",
			args:        []string{"--datastore-engine=mysql", "--datastore-host=db.example.com", "--datastore-username=spicedb", "--datastore-database=spicedb", "--datastore-conn-param=strict=false"},
			expectedErr: `connection parameter "strict" is not supported with --datastore-conn-param`,
		},
	}

	for name, command := range commands {
		for _, input := range inputs {
			t.Run(name+"/"+input.name, func(t *testing.T) {
				cmd := command.build(t)
				cmd.SetArgs(append(slices.Clone(command.args), input.args...))
				cmd.SetOut(io.Discard)
				cmd.SetErr(io.Discard)

				require.ErrorContains(t, cmd.Execute(), input.expectedErr)
			})
		}
	}
}

func newDatastoreCommandForTest(t *testing.T) *cobra.Command {
	cmd, err := NewDatastoreCommand("spicedb")
	require.NoError(t, err)
	require.NoError(t, RegisterRootFlags(cmd))
	return cmd
}
