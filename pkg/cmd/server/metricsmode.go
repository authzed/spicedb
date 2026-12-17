package server

import "fmt"

// MetricsMode selects which endpoints the metrics server exposes.
type MetricsMode string

const (
	// MetricsModeAll serves /metrics, /telemetry, the pprof and fgprof
	// profiling endpoints and /debug/config. This is the default and matches
	// the behavior from before the mode existed.
	MetricsModeAll MetricsMode = "all"

	// MetricsModeMetrics serves only /metrics and /telemetry.
	MetricsModeMetrics MetricsMode = "metrics"

	// MetricsModeMetricsAndPprof serves /metrics, /telemetry and the pprof and
	// fgprof profiling endpoints, but not /debug/config.
	MetricsModeMetricsAndPprof MetricsMode = "metrics-and-pprof"

	// MetricsModeDisabled does not start the metrics server.
	MetricsModeDisabled MetricsMode = "disabled"
)

// ParseMetricsMode returns the mode for s. An empty string is treated as
// MetricsModeAll. An unknown value returns an error.
func ParseMetricsMode(s string) (MetricsMode, error) {
	switch mode := MetricsMode(s); mode {
	case "":
		return MetricsModeAll, nil
	case MetricsModeAll, MetricsModeMetrics, MetricsModeMetricsAndPprof, MetricsModeDisabled:
		return mode, nil
	default:
		return MetricsModeAll, fmt.Errorf(
			"invalid metrics mode %q, must be one of: all, metrics, metrics-and-pprof, disabled", s)
	}
}

func (m MetricsMode) servesPprof() bool {
	return m == MetricsModeAll || m == MetricsModeMetricsAndPprof
}

func (m MetricsMode) servesDebugConfig() bool {
	return m == MetricsModeAll
}
