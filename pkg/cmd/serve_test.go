package cmd

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/pkg/cmd/server"
)

// Run a serve command with specified command line args
// and call `assertConfig` with the merged configuration.
func RunServeTest(t *testing.T, args []string, assertConfig func(t *testing.T, mergedConfig *server.Config)) {
	config := server.NewConfigWithOptionsAndDefaults()
	cmd := NewServeCommand("spicedb", config)
	err := RegisterRootFlags(cmd)
	require.NoError(t, err)
	require.NoError(t, RegisterServeFlags(cmd, config))

	cmd.SetArgs(args)

	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		ctx, cancel := context.WithCancel(cmd.Context())
		t.Cleanup(cancel)

		_, err := config.Complete(ctx)
		if err != nil {
			return err
		}
		assertConfig(t, config)
		return nil
	}
	require.NoError(t, cmd.Execute())
}

func prepareTempConfigDir(t *testing.T) string {
	testdir := t.TempDir()
	t.Chdir(testdir)
	return testdir
}

func prepareTempConfigFile(t *testing.T, config string) {
	confdir := prepareTempConfigDir(t)
	confFile, err := os.Create(filepath.Join(confdir, "spicedb.env"))
	require.NoError(t, err)
	_, err = confFile.WriteString(config)
	require.NoError(t, err)
	require.NoError(t, confFile.Close())
	prevEnv := os.Environ()
	restore := func() {
		restoreEnv(prevEnv)
	}
	t.Cleanup(restore)
}

func restoreEnv(prevEnv []string) {
	os.Clearenv()
	for _, line := range prevEnv {
		envvar := strings.SplitN(line, "=", 2)
		os.Setenv(envvar[0], envvar[1])
	}
}

// TestConfigDefaultsMatchCLIFlags asserts that NewConfigWithOptionsAndDefaults
// (the library entry point) produces the same Config as RegisterServeFlags
// (the CLI entry point). Any drift is a bug: a new flag or a new struct field
// added without a matching default tag/SetDefaults hook will be caught here.
//
// pflag writes each flag's default into the bound destination at registration
// time, so RegisterServeFlags alone (no ParseFlags call) is enough to fully
// populate cliCfg with the CLI defaults.
func TestConfigDefaultsMatchCLIFlags(t *testing.T) {
	cliCfg := &server.Config{}
	require.NoError(t, RegisterServeFlags(&cobra.Command{}, cliCfg))

	libCfg := server.NewConfigWithOptionsAndDefaults()

	require.Equal(t, cliCfg.DebugMap(), libCfg.DebugMap())
}

func TestDefaultConfig(t *testing.T) {
	flags := []string{
		"--grpc-preshared-key", "some_key",
	}
	RunServeTest(t, flags, func(t *testing.T, mergedConfig *server.Config) {
		require.True(t, mergedConfig.GRPCServer.Enabled)
		require.Equal(t, ":50051", mergedConfig.GRPCServer.Address)
		require.False(t, mergedConfig.HTTPGateway.HTTPEnabled)
		require.Equal(t, ":8443", mergedConfig.HTTPGateway.HTTPAddress)
		require.Equal(t, "memory", mergedConfig.DatastoreConfig.Engine)
		require.Equal(t, uint16(1024), mergedConfig.DatastoreConfig.WatchBufferLength)
	})
}

func TestFlagsAreParsed(t *testing.T) {
	flags := []string{
		"--grpc-preshared-key", "some_key",
		"--grpc-addr", "127.0.0.1:9051",
		"--http-enabled",
		"--http-addr", "127.0.0.1:9443",
		"--datastore-engine", "memory",
		"--datastore-watch-buffer-length", "9000",
	}
	RunServeTest(t, flags, func(t *testing.T, mergedConfig *server.Config) {
		require.True(t, mergedConfig.GRPCServer.Enabled)
		require.Equal(t, "127.0.0.1:9051", mergedConfig.GRPCServer.Address)
		require.True(t, mergedConfig.HTTPGateway.HTTPEnabled)
		require.Equal(t, "127.0.0.1:9443", mergedConfig.HTTPGateway.HTTPAddress)
		require.Equal(t, "memory", mergedConfig.DatastoreConfig.Engine)
		require.Equal(t, uint16(9000), mergedConfig.DatastoreConfig.WatchBufferLength)
	})
}

func TestEnvVarsAreParsed(t *testing.T) {
	t.Setenv("SPICEDB_GRPC_PRESHARED_KEY", "some_key")
	t.Setenv("SPICEDB_GRPC_ADDR", "127.0.0.1:10051")
	t.Setenv("SPICEDB_HTTP_ENABLED", "1")
	t.Setenv("SPICEDB_HTTP_ADDR", "127.0.0.1:10443")
	t.Setenv("SPICEDB_DATASTORE_ENGINE", "memory")
	t.Setenv("SPICEDB_DATASTORE_WATCH_BUFFER_LENGTH", "10000")
	flags := []string{}
	RunServeTest(t, flags, func(t *testing.T, mergedConfig *server.Config) {
		require.True(t, mergedConfig.GRPCServer.Enabled)
		require.Equal(t, "127.0.0.1:10051", mergedConfig.GRPCServer.Address)
		require.True(t, mergedConfig.HTTPGateway.HTTPEnabled)
		require.Equal(t, "127.0.0.1:10443", mergedConfig.HTTPGateway.HTTPAddress)
		require.Equal(t, "memory", mergedConfig.DatastoreConfig.Engine)
		require.Equal(t, uint16(10000), mergedConfig.DatastoreConfig.WatchBufferLength)
	})
}

func TestConfigFileValuesAreParsed(t *testing.T) {
	config := `
	SPICEDB_GRPC_PRESHARED_KEY=some_key
	SPICEDB_GRPC_ADDR=127.0.0.1:11051
	SPICEDB_HTTP_ENABLED=1
	SPICEDB_HTTP_ADDR=127.0.0.1:11443
	SPICEDB_DATASTORE_ENGINE=memory
	SPICEDB_DATASTORE_WATCH_BUFFER_LENGTH=11000`
	prepareTempConfigFile(t, config)
	flags := []string{}
	RunServeTest(t, flags, func(t *testing.T, mergedConfig *server.Config) {
		require.True(t, mergedConfig.GRPCServer.Enabled)
		require.Equal(t, "127.0.0.1:11051", mergedConfig.GRPCServer.Address)
		require.True(t, mergedConfig.HTTPGateway.HTTPEnabled)
		require.Equal(t, "127.0.0.1:11443", mergedConfig.HTTPGateway.HTTPAddress)
		require.Equal(t, "memory", mergedConfig.DatastoreConfig.Engine)
		require.Equal(t, uint16(11000), mergedConfig.DatastoreConfig.WatchBufferLength)
	})
}

func TestConfigsAreMerged(t *testing.T) {
	config := `
	SPICEDB_GRPC_PRESHARED_KEY=some_key
	SPICEDB_GRPC_ADDR=127.0.0.1:12051`
	prepareTempConfigFile(t, config)

	t.Setenv("SPICEDB_HTTP_ENABLED", "1")
	t.Setenv("SPICEDB_HTTP_ADDR", "127.0.0.1:12443")

	flags := []string{
		"--datastore-engine", "memory",
		"--datastore-watch-buffer-length", "12000",
	}
	RunServeTest(t, flags, func(t *testing.T, mergedConfig *server.Config) {
		require.True(t, mergedConfig.GRPCServer.Enabled)
		require.Equal(t, "127.0.0.1:12051", mergedConfig.GRPCServer.Address)
		require.True(t, mergedConfig.HTTPGateway.HTTPEnabled)
		require.Equal(t, "127.0.0.1:12443", mergedConfig.HTTPGateway.HTTPAddress)
		require.Equal(t, "memory", mergedConfig.DatastoreConfig.Engine)
		require.Equal(t, uint16(12000), mergedConfig.DatastoreConfig.WatchBufferLength)
	})
}

func TestConfigPrecedence(t *testing.T) {
	// Config file has lowest precedence (over default values)
	config := `
	SPICEDB_GRPC_PRESHARED_KEY=some_key
	SPICEDB_GRPC_ADDR=127.0.0.1:21051
	SPICEDB_HTTP_ENABLED=1
	SPICEDB_HTTP_ADDR=127.0.0.1:21443
	SPICEDB_DATASTORE_ENGINE=memory
	SPICEDB_DATASTORE_WATCH_BUFFER_LENGTH=21000`
	prepareTempConfigFile(t, config)

	// Env variables override config file
	t.Setenv("SPICEDB_HTTP_ENABLED", "1")
	t.Setenv("SPICEDB_HTTP_ADDR", "127.0.0.1:22443")
	t.Setenv("SPICEDB_DATASTORE_ENGINE", "memory")
	t.Setenv("SPICEDB_DATASTORE_WATCH_BUFFER_LENGTH", "22000")

	// command line flags override everything
	flags := []string{
		"--datastore-engine", "memory",
		"--datastore-watch-buffer-length", "23000",
	}
	RunServeTest(t, flags, func(t *testing.T, mergedConfig *server.Config) {
		require.True(t, mergedConfig.GRPCServer.Enabled)
		require.Equal(t, "127.0.0.1:21051", mergedConfig.GRPCServer.Address)
		require.True(t, mergedConfig.HTTPGateway.HTTPEnabled)
		require.Equal(t, "127.0.0.1:22443", mergedConfig.HTTPGateway.HTTPAddress)
		require.Equal(t, "memory", mergedConfig.DatastoreConfig.Engine)
		require.Equal(t, uint16(23000), mergedConfig.DatastoreConfig.WatchBufferLength)
	})
}

func TestMetricsModeFlagIsParsed(t *testing.T) {
	flags := []string{
		"--grpc-preshared-key", "some_key",
		"--metrics-mode", "metrics",
	}
	RunServeTest(t, flags, func(t *testing.T, mergedConfig *server.Config) {
		require.Equal(t, "metrics", mergedConfig.MetricsMode)
		require.True(t, mergedConfig.MetricsAPI.HTTPEnabled)
	})
}

func TestValidateMetricsFlags(t *testing.T) {
	tcs := []struct {
		name    string
		args    []string
		env     map[string]string
		wantErr bool
	}{
		{name: "neither set"},
		{name: "only enabled", args: []string{"--metrics-enabled=false"}},
		{name: "only mode", args: []string{"--metrics-mode=metrics-and-pprof"}},
		{name: "both flags", args: []string{"--metrics-enabled=true", "--metrics-mode=metrics"}, wantErr: true},
		{name: "both flags, disabled", args: []string{"--metrics-enabled=false", "--metrics-mode=disabled"}, wantErr: true},
		{
			name:    "enabled from env var, mode from flag",
			args:    []string{"--metrics-mode=metrics"},
			env:     map[string]string{"SPICEDB_METRICS_ENABLED": "true"},
			wantErr: true,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}

			config := server.NewConfigWithOptionsAndDefaults()
			cmd := NewServeCommand("spicedb", config)
			require.NoError(t, RegisterRootFlags(cmd))
			require.NoError(t, RegisterServeFlags(cmd, config))
			cmd.SetArgs(append([]string{"--grpc-preshared-key", "some_key"}, tc.args...))

			// Run the real PreRunE so values from the environment are synced
			// onto the flags, but stop before the server is built.
			var validateErr error
			cmd.RunE = func(cmd *cobra.Command, args []string) error {
				validateErr = validateMetricsFlags(cmd.Flags())
				return nil
			}
			require.NoError(t, cmd.Execute())

			if tc.wantErr {
				require.ErrorContains(t, validateErr, "cannot both be set")
			} else {
				require.NoError(t, validateErr)
			}
		})
	}
}
