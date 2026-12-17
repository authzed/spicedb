package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/dsfortesting"
	"github.com/authzed/spicedb/pkg/cmd/util"
)

func TestMetricsModeConfigDefault(t *testing.T) {
	cfg := NewConfigWithOptionsAndDefaults()
	require.Equal(t, string(MetricsModeAll), cfg.MetricsMode)
}

func TestParseMetricsMode(t *testing.T) {
	for _, valid := range []MetricsMode{MetricsModeAll, MetricsModeMetrics, MetricsModeMetricsAndPprof, MetricsModeDisabled} {
		mode, err := ParseMetricsMode(string(valid))
		require.NoError(t, err)
		require.Equal(t, valid, mode)
	}

	mode, err := ParseMetricsMode("")
	require.NoError(t, err)
	require.Equal(t, MetricsModeAll, mode)

	for _, invalid := range []string{"true", "All", "pprof", "metrics,pprof"} {
		_, err := ParseMetricsMode(invalid)
		require.ErrorContains(t, err, "invalid metrics mode")
	}
}

func TestMetricsHandlerModes(t *testing.T) {
	// A route counts as served when the mux does not answer 404. Status codes
	// beyond that are up to each handler: /debug/config, for example, can
	// answer 500 when the config does not marshal to JSON.
	//
	// /debug/fgprof is only requested when it should be missing: when served
	// it profiles for 30 seconds before responding.
	tcs := []struct {
		mode   string
		pprof  bool
		config bool
	}{
		{mode: "all", pprof: true, config: true},
		{mode: "", pprof: true, config: true},
		{mode: "metrics", pprof: false, config: false},
		{mode: "metrics-and-pprof", pprof: true, config: false},
	}

	for _, tc := range tcs {
		t.Run(fmt.Sprintf("mode=%q", tc.mode), func(t *testing.T) {
			c := NewConfigWithOptionsAndDefaults(WithMetricsMode(tc.mode))
			handler := MetricsHandler(nil, c)

			served := func(path string) bool {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
				return rec.Code != http.StatusNotFound
			}

			require.True(t, served("/metrics"))
			require.Equal(t, tc.pprof, served("/debug/pprof/"))
			require.Equal(t, tc.pprof, served("/debug/pprof/symbol"))
			require.Equal(t, tc.config, served("/debug/config"))
			if !tc.pprof {
				require.False(t, served("/debug/fgprof"))
			}
		})
	}
}

func TestMetricsHandlerNilConfigServesEverything(t *testing.T) {
	handler := MetricsHandler(nil, nil)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	require.Equal(t, http.StatusOK, rec.Code)
}

func TestMetricsHandlerInvalidModeFailsClosed(t *testing.T) {
	for _, mode := range []string{"metric", "pprof", "All", "true"} {
		t.Run(mode, func(t *testing.T) {
			c := NewConfigWithOptionsAndDefaults(WithMetricsMode(mode))
			handler := MetricsHandler(nil, c)

			status := func(path string) int {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
				return rec.Code
			}

			require.NotEqual(t, http.StatusNotFound, status("/metrics"))
			require.Equal(t, http.StatusNotFound, status("/debug/pprof/"))
			require.Equal(t, http.StatusNotFound, status("/debug/fgprof"))
			require.Equal(t, http.StatusNotFound, status("/debug/config"))
		})
	}
}

func TestCompleteMetricsMode(t *testing.T) {
	tcs := []struct {
		name         string
		mode         string
		httpEnabled  bool
		wantErr      string
		wantDisabled bool
	}{
		{name: "all", mode: "all", httpEnabled: true},
		{name: "metrics only", mode: "metrics", httpEnabled: true},
		{name: "disabled mode turns the server off", mode: "disabled", httpEnabled: true, wantDisabled: true},
		{name: "HTTPEnabled false still turns the server off", mode: "all", httpEnabled: false, wantDisabled: true},
		{name: "invalid", mode: "bogus", httpEnabled: true, wantErr: "invalid metrics mode"},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			ds, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, 1*time.Second, 10*time.Second)
			require.NoError(t, err)

			c := ConfigWithOptions(
				&Config{},
				WithPresharedSecureKey("psk"),
				WithDatastore(ds),
				WithGRPCServer(util.GRPCServerConfig{
					Network: util.BufferedNetwork,
					Enabled: true,
				}),
				WithNamespaceCacheConfig(CacheConfig{Enabled: true}),
				WithDispatchCacheConfig(CacheConfig{Enabled: true, MaxCost: "30%"}),
				WithClusterDispatchCacheConfig(CacheConfig{Enabled: true}),
				// Complete only builds the server; nothing listens on this address.
				WithMetricsAPI(util.HTTPServerConfig{HTTPEnabled: tc.httpEnabled, HTTPAddress: "127.0.0.1:0"}),
				WithMetricsMode(tc.mode),
				WithEnableMemoryProtectionMiddleware(false),
			)

			completed, err := c.complete(t.Context())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, completed.closeFunc()) })

			isDisabled := fmt.Sprintf("%T", completed.metricsServer) == "*util.disabledHTTPServer"
			require.Equal(t, tc.wantDisabled, isDisabled)

			// The caller's config is not modified.
			require.Equal(t, tc.httpEnabled, c.MetricsAPI.HTTPEnabled)
		})
	}
}
