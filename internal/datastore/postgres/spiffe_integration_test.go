//go:build datastore

package postgres

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	pgxcommon "github.com/authzed/spicedb/internal/datastore/postgres/common"
	"github.com/authzed/spicedb/internal/datastore/postgres/migrations"
	"github.com/authzed/spicedb/internal/datastore/postgres/version"
	"github.com/authzed/spicedb/internal/spiffetls"
	"github.com/authzed/spicedb/internal/testutil/spiffetest"
	"github.com/authzed/spicedb/pkg/migrate"
)

const (
	spiffeClientID = "spiffe://client.test/spicedb"
	spiffeServerID = "spiffe://db.test/postgres"
)

// The server reads its certificate, key and client CA from files, so the
// test SVID and bundle are mounted into the container and an init script
// installs them where the server will read them, with the ownership and
// permissions Postgres requires of a private key.
const spiffeCertInstallScript = `#!/bin/sh
set -e
mkdir -p /etc/postgresql/certs
cp /certs-in/server.crt /etc/postgresql/certs/server.crt
cp /certs-in/server.key /etc/postgresql/certs/server.key
cp /certs-in/ca.crt /etc/postgresql/certs/ca.crt
chown postgres:postgres /etc/postgresql/certs/server.crt /etc/postgresql/certs/server.key /etc/postgresql/certs/ca.crt
chmod 600 /etc/postgresql/certs/server.key
cat >> "$PGDATA/postgresql.conf" <<'EOF'
ssl = on
ssl_cert_file = '/etc/postgresql/certs/server.crt'
ssl_key_file = '/etc/postgresql/certs/server.key'
ssl_ca_file = '/etc/postgresql/certs/ca.crt'
track_commit_timestamp = on
EOF
cat > "$PGDATA/pg_hba.conf" <<'EOF'
local   all   all                 trust
hostssl all   spicedb   0.0.0.0/0 cert
hostssl all   spicedb   ::0/0     cert
host    all   all       0.0.0.0/0 reject
host    all   all       ::0/0     reject
EOF
chown postgres:postgres "$PGDATA/pg_hba.conf"
`

func pemEncodeCerts(certs []*x509.Certificate) []byte {
	var buf bytes.Buffer
	for _, cert := range certs {
		_ = pem.Encode(&buf, &pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
	}
	return buf.Bytes()
}

func pemEncodeKey(t *testing.T, svid *x509svid.SVID) []byte {
	t.Helper()

	key, ok := svid.PrivateKey.(*ecdsa.PrivateKey)
	require.True(t, ok, "the test SVIDs are ECDSA")

	der, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der})
}

// TestPostgresSPIFFEIdentity runs the datastore and its migrations against
// a Postgres server that accepts only TLS connections and authenticates the
// SpiceDB user by the common name of its client certificate, with the
// certificate obtained from the SPIFFE Workload API. It then rotates the
// SVID and checks that new connections use it without rebuilding anything.
func TestPostgresSPIFFEIdentity(t *testing.T) {
	ctx := t.Context()

	clientCA := spiffetest.NewCA(t, "client.test")
	serverCA := spiffetest.NewCA(t, "db.test")

	api := spiffetest.NewWorkloadAPI(t)
	api.SetX509SVIDs(t, []*x509svid.SVID{clientCA.MintX509SVID(t, spiffeClientID, "spicedb")}, clientCA, serverCA)
	opts := spiffetls.Options{Enabled: true, Socket: api.Addr, ID: spiffeClientID, ServerID: spiffeServerID}

	serverSVID := serverCA.MintX509SVID(t, spiffeServerID)

	pgContainer, err := tcpostgres.Run(ctx, "mirror.gcr.io/library/postgres:"+version.LatestTestedPostgresVersion,
		tcpostgres.WithUsername("spicedb"),
		tcpostgres.WithPassword("testpass"),
		tcpostgres.WithDatabase("spicedb"),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{Reader: bytes.NewReader(pemEncodeCerts(serverSVID.Certificates)), ContainerFilePath: "/certs-in/server.crt", FileMode: 0o644},
			testcontainers.ContainerFile{Reader: bytes.NewReader(pemEncodeKey(t, serverSVID)), ContainerFilePath: "/certs-in/server.key", FileMode: 0o644},
			testcontainers.ContainerFile{Reader: bytes.NewReader(pemEncodeCerts(clientCA.Bundle())), ContainerFilePath: "/certs-in/ca.crt", FileMode: 0o644},
			testcontainers.ContainerFile{Reader: bytes.NewBufferString(spiffeCertInstallScript), ContainerFilePath: "/docker-entrypoint-initdb.d/01-spiffe-certs.sh", FileMode: 0o755},
		),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	testcontainers.CleanupContainer(t, pgContainer)

	host, err := pgContainer.Host(ctx)
	require.NoError(t, err)
	mappedPort, err := pgContainer.MappedPort(ctx, "5432/tcp")
	require.NoError(t, err)
	uri := fmt.Sprintf("postgres://spicedb@%s:%s/spicedb", host, mappedPort.Port())

	// Migrations authenticate the same way, as `spicedb migrate` would.
	driver, err := migrations.NewAlembicPostgresDriver(ctx, uri, nil, false, opts)
	require.NoError(t, err)
	require.NoError(t, migrations.DatabaseMigrations.Run(ctx, driver, migrate.Head, migrate.LiveRun))
	require.NoError(t, driver.Close(ctx))

	ds, err := newPostgresDatastore(ctx, uri, primaryInstanceID, WithSPIFFE(opts), GCEnabled(false), WithRevisionHeartbeat(false))
	require.NoError(t, err)
	t.Cleanup(func() { _ = ds.Close() })

	pgds, ok := ds.(*pgDatastore)
	require.True(t, ok)

	var user string
	require.NoError(t, pgds.readPool.QueryRow(ctx, "SELECT current_user").Scan(&user))
	require.Equal(t, "spicedb", user)

	// Rotation, at the pgx level: one pool configuration, built once from
	// the Workload API source, must follow the SVID the API currently
	// serves, because the source resolves it on every handshake.
	poolConfig, err := pgxpool.ParseConfig(uri)
	require.NoError(t, err)
	source, err := pgxcommon.MaybeConfigureSPIFFE(ctx, poolConfig.ConnConfig, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = source.Close() })

	currentUser := func() (string, error) {
		pool, err := pgxpool.NewWithConfig(ctx, poolConfig.Copy())
		if err != nil {
			return "", err
		}
		defer pool.Close()

		var user string
		err = pool.QueryRow(ctx, "SELECT current_user").Scan(&user)
		return user, err
	}

	user, err = currentUser()
	require.NoError(t, err)
	require.Equal(t, "spicedb", user)

	// An SVID from an authority the server does not trust: if new
	// connections keep working, they are not presenting the SVID the
	// Workload API serves now.
	untrusted := spiffetest.NewCA(t, "client.test")
	api.SetX509SVIDs(t, []*x509svid.SVID{untrusted.MintX509SVID(t, spiffeClientID, "spicedb")}, untrusted, serverCA)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := currentUser()
		assert.Error(c, err)
	}, 30*time.Second, 100*time.Millisecond, "new connections should present the SVID most recently served")

	rotated := clientCA.MintX509SVID(t, spiffeClientID, "spicedb")
	api.SetX509SVIDs(t, []*x509svid.SVID{rotated}, clientCA, serverCA)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		user, err := currentUser()
		if assert.NoError(c, err) {
			assert.Equal(c, "spicedb", user)
		}
	}, 30*time.Second, 100*time.Millisecond, "new connections should use the rotated SVID without a rebuild")
}
