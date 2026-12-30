package testserver

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"

	"github.com/authzed/spicedb/internal/grpchelpers"
	"github.com/authzed/spicedb/pkg/cmd/util"
)

// Based on a test originally written by https://github.com/wscalf
func TestCheckPermissionOnTesterNoFlakes(t *testing.T) {
	// Each server registers its metrics on startup, including on repeated test runs.
	previous := prometheus.DefaultRegisterer
	prometheus.DefaultRegisterer = prometheus.NewRegistry()
	t.Cleanup(func() { prometheus.DefaultRegisterer = previous })

	grpcConfig := util.GRPCServerConfig{
		Enabled:    true,
		Network:    util.BufferedNetwork,
		Address:    "passthrough:///buffnet",
		BufferSize: 64 * 1024,
	}
	config := Config{
		GRPCServer:         grpcConfig,
		ReadOnlyGRPCServer: grpcConfig,
		LoadConfigs:        []string{"testdata/bootstrap.yaml"},
	}
	srv, err := config.complete(t.Context())
	require.NoError(t, err)

	var group errgroup.Group
	group.Go(func() error { return srv.Run(t.Context()) })
	t.Cleanup(func() { require.NoError(t, group.Wait()) })

	listener := srv.gRPCServer.BufferedListener()
	for i := range 1000 {
		conn, err := grpchelpers.NewBufferedClient(listener)
		require.NoError(t, err)

		client := v1.NewPermissionsServiceClient(conn)
		result, err := client.CheckPermission(t.Context(), &v1.CheckPermissionRequest{
			Resource: &v1.ObjectReference{
				ObjectType: "access",
				ObjectId:   "blue",
			},
			Permission: "assigned",
			Subject: &v1.SubjectReference{
				Object: &v1.ObjectReference{
					ObjectType: "user",
					ObjectId:   "alice",
				},
			},
		})
		require.NoError(t, conn.Close())

		require.NoError(t, err)
		require.Equal(t, v1.CheckPermissionResponse_PERMISSIONSHIP_HAS_PERMISSION, result.Permissionship, "Error on attempt #%d", i)
	}
}
