package proxy

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"resenje.org/singleflight"

	"github.com/authzed/spicedb/internal/datastore/revisions"
	"github.com/authzed/spicedb/pkg/datastore"
)

// sleepingHeadRevisionDatastore answers HeadRevision after a fixed round trip.
// The Nth call returns revision N and records its start time. Thus a test can
// find if a caller got a revision from a call that started before the caller
// asked.
type sleepingHeadRevisionDatastore struct {
	datastore.Datastore

	roundTrip time.Duration
	calls     atomic.Uint64

	mu     sync.Mutex
	starts []time.Time // GUARDED_BY(mu); starts[N-1] is the start time of call N
}

// callStart returns the start time of the call that read rev.
func (f *sleepingHeadRevisionDatastore) callStart(rev datastore.Revision) time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts[uint64(rev.(revisions.TransactionIDRevision))-1]
}

func (f *sleepingHeadRevisionDatastore) HeadRevision(ctx context.Context) (datastore.RevisionWithSchemaHash, error) {
	f.mu.Lock()
	n := f.calls.Add(1)
	f.starts = append(f.starts, time.Now())
	f.mu.Unlock()

	select {
	case <-time.After(f.roundTrip):
		return datastore.RevisionWithSchemaHash{Revision: revisions.NewForTransactionID(n)}, nil
	case <-ctx.Done():
		return datastore.RevisionWithSchemaHash{Revision: datastore.NoRevision}, ctx.Err()
	}
}

// joinInFlightHeadRevision is a baseline. A caller shares any call in the
// group, also a call that started before the caller arrived.
type joinInFlightHeadRevision struct {
	datastore.Datastore

	group singleflight.Group[string, datastore.RevisionWithSchemaHash]
}

func (j *joinInFlightHeadRevision) HeadRevision(ctx context.Context) (datastore.RevisionWithSchemaHash, error) {
	rev, _, err := j.group.Do(ctx, "", j.Datastore.HeadRevision)
	return rev, err
}

// BenchmarkHeadRevision runs concurrent callers against a datastore with a
// fixed round trip. It reports these metrics:
//   - p50-µs and p99-µs: the latency of each caller.
//   - calls/op: the datastore calls for each caller.
//   - stale/op: the fraction of callers that got a revision from a call that
//     started before the caller asked. Such a revision can miss a write that
//     was acknowledged before the caller asked.
//   - max-stale-µs: the largest time from the start of such a call to the
//     request of the caller.
func BenchmarkHeadRevision(b *testing.B) {
	strategies := []struct {
		name string
		wrap func(datastore.Datastore) datastore.Datastore
	}{
		{"unshared", func(d datastore.Datastore) datastore.Datastore { return d }},
		{"join-in-flight", func(d datastore.Datastore) datastore.Datastore { return &joinInFlightHeadRevision{Datastore: d} }},
		{"join-next", NewSingleflightDatastoreProxy},
	}

	for _, roundTrip := range []time.Duration{200 * time.Microsecond, time.Millisecond} {
		for _, parallelism := range []int{1, 4, 32} {
			for _, s := range strategies {
				name := fmt.Sprintf("rtt=%s/callers=%d/%s", roundTrip, parallelism*runtime.GOMAXPROCS(0), s.name)
				b.Run(name, func(b *testing.B) {
					fake := &sleepingHeadRevisionDatastore{roundTrip: roundTrip}
					ds := s.wrap(fake)

					var mu sync.Mutex
					var latencies []time.Duration
					var stale int
					var maxStale time.Duration

					b.SetParallelism(parallelism)
					b.ResetTimer()
					b.RunParallel(func(pb *testing.PB) {
						local := make([]time.Duration, 0, 1024)
						var localStale int
						var localMaxStale time.Duration
						for pb.Next() {
							start := time.Now()
							rev, err := ds.HeadRevision(b.Context())
							if err != nil {
								b.Error(err)
								return
							}
							local = append(local, time.Since(start))
							if age := start.Sub(fake.callStart(rev.Revision)); age > 0 {
								localStale++
								localMaxStale = max(localMaxStale, age)
							}
						}
						mu.Lock()
						latencies = append(latencies, local...)
						stale += localStale
						maxStale = max(maxStale, localMaxStale)
						mu.Unlock()
					})
					b.StopTimer()

					slices.Sort(latencies)
					quantile := func(q float64) float64 {
						return float64(latencies[int(q*float64(len(latencies)-1))].Microseconds())
					}
					b.ReportMetric(quantile(0.5), "p50-µs")
					b.ReportMetric(quantile(0.99), "p99-µs")
					b.ReportMetric(float64(fake.calls.Load())/float64(len(latencies)), "calls/op")
					b.ReportMetric(float64(stale)/float64(len(latencies)), "stale/op")
					b.ReportMetric(float64(maxStale.Microseconds()), "max-stale-µs")
				})
			}
		}
	}
}
