package datalayer_test

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
	core "github.com/authzed/spicedb/pkg/proto/core/v1"
)

// partialRevision is a revision from a partial order, like a Postgres snapshot:
// two revisions are ordered by seq unless they are marked concurrent, in which
// case neither is greater or less than the other.
type partialRevision struct {
	seq        int
	concurrent []int
}

func (r partialRevision) String() string { return strconv.Itoa(r.seq) }

func (r partialRevision) Equal(o datastore.Revision) bool {
	other, ok := o.(partialRevision)
	return ok && other.seq == r.seq
}

func (r partialRevision) GreaterThan(o datastore.Revision) bool {
	other, ok := o.(partialRevision)
	return ok && !slices.Contains(r.concurrent, other.seq) && r.seq > other.seq
}

func (r partialRevision) LessThan(o datastore.Revision) bool {
	other, ok := o.(partialRevision)
	return ok && !slices.Contains(r.concurrent, other.seq) && r.seq < other.seq
}

func (r partialRevision) ByteSortable() bool { return false }

// storedSchemaDatastore replays fixed watch changes and serves the stored
// schema written at each revision.
type storedSchemaDatastore struct {
	datastore.Datastore
	schemas map[int]*core.StoredSchema_V1StoredSchema
	changes []datastore.RevisionChanges
}

func (ds *storedSchemaDatastore) Watch(_ context.Context, _ datastore.Revision, opts datastore.WatchOptions) (<-chan datastore.RevisionChanges, <-chan error) {
	if opts.Content&datastore.WatchStoredSchema == 0 {
		panic("the DataLayer must watch the stored schema in a read-new mode")
	}
	// Unbuffered, and errs closed last, so every change is received before the
	// watch can see the end of the stream.
	changes := make(chan datastore.RevisionChanges)
	errs := make(chan error)
	go func() {
		for _, change := range ds.changes {
			changes <- change
		}
		close(changes)
		close(errs)
	}()
	return changes, errs
}

func (ds *storedSchemaDatastore) SnapshotReader(rev datastore.Revision) datastore.Reader {
	return storedSchemaReader{schema: ds.schemas[rev.(partialRevision).seq]}
}

type storedSchemaReader struct {
	datastore.Reader
	schema *core.StoredSchema_V1StoredSchema
}

func (r storedSchemaReader) ReadStoredSchema(context.Context) (*datastore.ReadOnlyStoredSchema, error) {
	return datastore.NewReadOnlyStoredSchema(&core.StoredSchema{
		Version:      1,
		VersionOneof: &core.StoredSchema_V1{V1: r.schema},
	}), nil
}

func storedSchema(hash string, namespaces ...string) *core.StoredSchema_V1StoredSchema {
	defs := make(map[string]*core.NamespaceDefinition, len(namespaces))
	for _, name := range namespaces {
		defs[name] = &core.NamespaceDefinition{Name: name}
	}
	return &core.StoredSchema_V1StoredSchema{SchemaHash: hash, NamespaceDefinitions: defs}
}

func TestWatchViaStoredSchemaRevisionOrder(t *testing.T) {
	t.Parallel()

	start := partialRevision{seq: 2, concurrent: []int{1}}

	tests := []struct {
		name    string
		schemas map[int]*core.StoredSchema_V1StoredSchema
		changes []datastore.RevisionChanges
		want    [][]string
	}{
		{
			// A schema write that started before the watch's starting revision and
			// committed after it, as on Postgres: the starting revision does not see
			// it, yet neither revision is greater than the other.
			name: "write concurrent with the starting revision",
			schemas: map[int]*core.StoredSchema_V1StoredSchema{
				1: storedSchema("new", "user", "doc"),
				2: storedSchema("old", "user"),
			},
			changes: []datastore.RevisionChanges{
				{Revision: partialRevision{seq: 1, concurrent: []int{2}}, StoredSchemaChanged: true},
			},
			want: [][]string{{"doc"}},
		},
		{
			// A write delivered again after a later one must not be compared against
			// the later schema, or it would read as a revert.
			name: "older write delivered again",
			schemas: map[int]*core.StoredSchema_V1StoredSchema{
				2: storedSchema("v1", "user"),
				3: storedSchema("v2", "user", "doc"),
				4: storedSchema("v3", "user", "doc", "folder"),
			},
			changes: []datastore.RevisionChanges{
				{Revision: partialRevision{seq: 3}, StoredSchemaChanged: true},
				{Revision: partialRevision{seq: 4}, StoredSchemaChanged: true},
				{Revision: partialRevision{seq: 3}, StoredSchemaChanged: true},
			},
			want: [][]string{{"doc"}, {"folder"}},
		},
		{
			name: "same write delivered twice",
			schemas: map[int]*core.StoredSchema_V1StoredSchema{
				2: storedSchema("v1", "user"),
				3: storedSchema("v2", "user", "doc"),
			},
			changes: []datastore.RevisionChanges{
				{Revision: partialRevision{seq: 3}, StoredSchemaChanged: true},
				{Revision: partialRevision{seq: 3}, StoredSchemaChanged: true},
			},
			want: [][]string{{"doc"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ds := &storedSchemaDatastore{schemas: tt.schemas, changes: tt.changes}
			dl := datalayer.NewDataLayer(ds, datalayer.WithSchemaMode(datalayer.SchemaModeReadNewWriteNew))

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			updates, errs := dl.Watch(ctx, start, datastore.WatchOptions{Content: datastore.WatchSchema})

			var got [][]string
			for update := range updates {
				require.False(t, update.StoredSchemaChanged, "the stored schema marker must not reach callers")
				names := make([]string, 0, len(update.ChangedDefinitions))
				for _, def := range update.ChangedDefinitions {
					names = append(names, def.GetName())
				}
				got = append(got, names)
			}
			for err := range errs {
				require.NoError(t, err)
			}
			require.Equal(t, tt.want, got)
		})
	}
}
