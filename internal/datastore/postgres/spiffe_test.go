package postgres

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/spiffetls"
)

func TestWithSPIFFEOption(t *testing.T) {
	opts := spiffetls.Options{
		Enabled:  true,
		Socket:   "unix:///run/spire/agent.sock",
		ID:       "spiffe://client.test/spicedb",
		ServerID: "spiffe://db.test/postgres",
	}

	config, err := generateConfig([]Option{WithSPIFFE(opts)})
	require.NoError(t, err)
	require.Equal(t, opts, config.spiffeOptions)
}

// The SPIFFE checks of the datastore constructor run before anything tries
// to reach a database or a Workload API, so these tests need neither.

func TestNewPostgresDatastoreSPIFFEConflictingURI(t *testing.T) {
	_, err := NewPostgresDatastore(t.Context(),
		"postgres://spicedb@localhost:1/spicedb?sslmode=disable",
		WithSPIFFE(spiffetls.Options{Enabled: true, Socket: "unix:///nonexistent.sock"}),
	)
	require.ErrorContains(t, err, "the connection URI sets sslmode=disable")
}

func TestNewPostgresDatastoreSPIFFEOptionsNotEnabled(t *testing.T) {
	_, err := NewPostgresDatastore(t.Context(),
		"postgres://spicedb@localhost:1/spicedb",
		WithSPIFFE(spiffetls.Options{Socket: "unix:///run/spire/agent.sock"}),
	)
	require.ErrorContains(t, err, "set --datastore-spiffe")
}
