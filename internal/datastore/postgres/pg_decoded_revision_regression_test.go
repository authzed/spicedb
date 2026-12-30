package postgres

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDecodedRevisionUsesConservativeReplicaCheck(t *testing.T) {
	// An older checkpoint can carry a transaction ID that does not prove its
	// entire snapshot has reached the replica.
	oldRevision, err := ParseRevisionString("CAEQAhoBACAKKIitk9OQ5Iq8GA==")
	require.NoError(t, err)
	_, ok := (strictReaderQueryFuncs{
		batcher:  &recordingBatcher{},
		revision: oldRevision.(postgresRevision),
	}).checkFirstTxID()
	require.False(t, ok)

	newRevision := postgresRevision{
		snapshot:     pgSnapshot{xmin: 42, xmax: 42},
		optionalTxID: NewXid8(41),
	}
	txID, ok := (strictReaderQueryFuncs{
		batcher:  &recordingBatcher{},
		revision: newRevision,
	}).checkFirstTxID()
	require.True(t, ok)
	require.Equal(t, uint64(41), txID)

	// Without a proof flag, a newly encoded token is indistinguishable from
	// an old checkpoint after decoding. Both must take the conservative path.
	decoded, err := ParseRevisionString(newRevision.String())
	require.NoError(t, err)
	_, ok = (strictReaderQueryFuncs{
		batcher:  &recordingBatcher{},
		revision: decoded.(postgresRevision),
	}).checkFirstTxID()
	require.False(t, ok)
}
