package common

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/spiffetls"
	"github.com/authzed/spicedb/internal/testutil/spiffetest"
)

func spiffeOptions(t *testing.T) spiffetls.Options {
	t.Helper()

	api := spiffetest.NewWorkloadAPI(t)
	clientCA := spiffetest.NewCA(t, "client.test")
	serverCA := spiffetest.NewCA(t, "db.test")
	api.SetX509SVIDs(t, []*x509svid.SVID{clientCA.MintX509SVID(t, "spiffe://client.test/spicedb")}, clientCA, serverCA)

	return spiffetls.Options{Enabled: true, Socket: api.Addr, ID: "spiffe://client.test/spicedb", ServerID: "spiffe://db.test/postgres"}
}

func parseConnConfig(t *testing.T, connString string) *pgx.ConnConfig {
	t.Helper()
	cfg, err := pgx.ParseConfig(connString)
	require.NoError(t, err)
	return cfg
}

func TestMaybeConfigureSPIFFEUnset(t *testing.T) {
	cfg := parseConnConfig(t, "postgres://user@db:5432/spicedb")
	tlsBefore := cfg.TLSConfig

	source, err := MaybeConfigureSPIFFE(t.Context(), cfg, spiffetls.Options{})
	require.NoError(t, err)
	require.Nil(t, source)
	require.Same(t, tlsBefore, cfg.TLSConfig, "an unset identity must leave TLS to the connection URI")
	require.Len(t, cfg.Fallbacks, 1, "an unset identity must leave the plaintext fallback of sslmode=prefer in place")
}

func TestMaybeConfigureSPIFFE(t *testing.T) {
	for _, connString := range []string{
		"postgres://user@db:5432/spicedb",
		"postgres://user@db:5432/spicedb?sslmode=require",
		"postgres://user@db:5432/spicedb?sslmode=verify-full",
	} {
		t.Run(connString, func(t *testing.T) {
			cfg := parseConnConfig(t, connString)

			source, err := MaybeConfigureSPIFFE(t.Context(), cfg, spiffeOptions(t))
			require.NoError(t, err)
			t.Cleanup(func() { _ = source.Close() })

			require.NotNil(t, cfg.TLSConfig)
			require.NotNil(t, cfg.TLSConfig.GetClientCertificate, "the SVID must be resolved per handshake")
			require.NotNil(t, cfg.TLSConfig.VerifyPeerCertificate, "the server must be verified by its SPIFFE ID")
			require.Empty(t, cfg.Fallbacks, "a connection that cannot do mutual TLS must fail, never fall back to plaintext")
		})
	}
}

func TestMaybeConfigureSPIFFESurvivesPoolCopy(t *testing.T) {
	poolConfig, err := pgxpool.ParseConfig("postgres://user@db:5432/spicedb")
	require.NoError(t, err)

	source, err := MaybeConfigureSPIFFE(t.Context(), poolConfig.ConnConfig, spiffeOptions(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = source.Close() })

	// The datastore copies the configuration for each of its pools; the
	// copies have to keep resolving through the source.
	copied := poolConfig.Copy()
	require.NotNil(t, copied.ConnConfig.TLSConfig)
	require.NotNil(t, copied.ConnConfig.TLSConfig.GetClientCertificate)
	require.NotNil(t, copied.ConnConfig.TLSConfig.VerifyPeerCertificate)
}

func TestMaybeConfigureSPIFFEConflicts(t *testing.T) {
	for _, sslmode := range []string{"disable", "allow", "prefer"} {
		t.Run(sslmode, func(t *testing.T) {
			cfg := parseConnConfig(t, "postgres://user@db:5432/spicedb?sslmode="+sslmode)

			// No Workload API is needed: the conflict is reported first.
			_, err := MaybeConfigureSPIFFE(t.Context(), cfg, spiffetls.Options{
				Enabled:  true,
				Socket:   "unix:///nonexistent.sock",
				ID:       "spiffe://client.test/spicedb",
				ServerID: "spiffe://db.test/postgres",
			})
			require.ErrorContains(t, err, "the connection URI sets sslmode="+sslmode)
		})
	}
}

func TestCheckSPIFFEURIConflicts(t *testing.T) {
	for _, connString := range []string{
		"postgres://user@db:5432/spicedb?sslcert=/tmp/cert.pem",
		"postgres://user@db:5432/spicedb?sslkey=/tmp/key.pem",
		"postgres://user@db:5432/spicedb?sslrootcert=/tmp/ca.pem",
		"postgres://user@db:5432/spicedb?sslpassword=secret",
		"postgres://user@db:5432/spicedb?ssl=false",
		"postgres://user@db:5432/spicedb?sslcertmode=disable",
		"host=db user=spicedb sslcert=/tmp/cert.pem",
		"host=db user=spicedb sslmode=disable",
	} {
		require.Error(t, checkSPIFFEURIConflicts(connString), connString)
	}

	for _, connString := range []string{
		"postgres://user@db:5432/spicedb",
		"postgres://user@db:5432/spicedb?sslmode=require",
		"postgres://user@db:5432/spicedb?sslmode=verify-ca",
		"postgres://user@db:5432/spicedb?sslmode=verify-full",
		"postgres://user@db:5432/spicedb?ssl=true",
		"host=db user=spicedb sslmode=require",
		"host=db user=spicedb",
	} {
		require.NoError(t, checkSPIFFEURIConflicts(connString), connString)
	}
}

func TestMaybeConfigureSPIFFEInvalidOptions(t *testing.T) {
	cfg := parseConnConfig(t, "postgres://user@db:5432/spicedb")
	tlsBefore := cfg.TLSConfig

	_, err := MaybeConfigureSPIFFE(t.Context(), cfg, spiffetls.Options{Socket: "unix:///run/spire/agent.sock"})
	require.ErrorContains(t, err, "set --datastore-spiffe")
	require.Same(t, tlsBefore, cfg.TLSConfig)
}
