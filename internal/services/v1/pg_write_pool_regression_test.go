//go:build datastore && postgres

package v1_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"

	pg "github.com/authzed/spicedb/internal/datastore/postgres"
	pgversion "github.com/authzed/spicedb/internal/datastore/postgres/version"
	service "github.com/authzed/spicedb/internal/services/v1"
	testds "github.com/authzed/spicedb/internal/testserver/datastore"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
)

func TestWriteSchemaWithSingleWriteConnection(t *testing.T) {
	version := os.Getenv("POSTGRES_TEST_VERSION")
	if version == "" {
		version = pgversion.LatestTestedPostgresVersion
	}
	b := testds.RunPostgresForTesting(t, version, false)
	for _, n := range []int{2, 1} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ctx := datalayer.ContextWithHandle(t.Context())
			ds := b.NewDatastore(t, func(_, uri string) datastore.Datastore {
				ds, err := pg.NewPostgresDatastore(ctx, uri, pg.WriteConnsMinOpen(1), pg.WriteConnsMaxOpen(n), pg.WithRevisionHeartbeat(false))
				require.NoError(t, err)
				return ds
			})
			dl := datalayer.NewDataLayer(ds, datalayer.WithSchemaMode(datalayer.SchemaModeReadNewWriteNew))
			require.NoError(t, datalayer.SetInContext(ctx, dl))
			ss := service.NewSchemaServer(service.SchemaServerConfig{}, nil)
			_, err := ss.WriteSchema(ctx, &v1.WriteSchemaRequest{Schema: "definition user {}\ndefinition document { relation viewer: user\n}"})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			_, err = ss.WriteSchema(ctx, &v1.WriteSchemaRequest{Schema: "definition user {}"})
			require.NoError(t, err)
		})
	}
}
