package ring

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/dskit/kv/memberlist"
)

func TestPartitionRingDesc_countPartitionsByState(t *testing.T) {
	t.Run("empty ring should return all states with 0 partitions each", func(t *testing.T) {
		desc := &PartitionRingDesc{}

		assert.Equal(t, map[PartitionState]int{PartitionPending: 0, PartitionActive: 0, PartitionInactive: 0}, desc.countPartitionsByState())
	})

	t.Run("ring with only active partitions should other states with 0 partitions each", func(t *testing.T) {
		desc := &PartitionRingDesc{
			Partitions: map[int32]PartitionDesc{
				1: {Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
			},
			Owners: map[string]OwnerDesc{},
		}

		assert.Equal(t, map[PartitionState]int{PartitionPending: 0, PartitionActive: 1, PartitionInactive: 0}, desc.countPartitionsByState())
	})

	t.Run("ring with some partitions in each state should correctly report the count", func(t *testing.T) {
		desc := &PartitionRingDesc{
			Partitions: map[int32]PartitionDesc{
				1: {Tokens: []uint32{1}, State: PartitionActive, StateTimestamp: 10},
				2: {Tokens: []uint32{2}, State: PartitionActive, StateTimestamp: 20},
				3: {Tokens: []uint32{3}, State: PartitionActive, StateTimestamp: 30},
				4: {Tokens: []uint32{4}, State: PartitionInactive, StateTimestamp: 40},
				5: {Tokens: []uint32{5}, State: PartitionInactive, StateTimestamp: 50},
				6: {Tokens: []uint32{6}, State: PartitionPending, StateTimestamp: 60},
			},
			Owners: map[string]OwnerDesc{
				"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
				"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
			},
		}

		assert.Equal(t, map[PartitionState]int{PartitionPending: 1, PartitionActive: 3, PartitionInactive: 2}, desc.countPartitionsByState())
	})
}

func TestPartitionRingDesc_AddOrUpdateOwner(t *testing.T) {
	now := time.Now()

	t.Run("should add a new owner", func(t *testing.T) {
		desc := NewPartitionRingDesc()
		require.True(t, desc.AddOrUpdateOwner("instance-1", OwnerActive, 1, now))

		assert.Equal(t, &PartitionRingDesc{
			Partitions: map[int32]PartitionDesc{},
			Owners: map[string]OwnerDesc{
				"instance-1": {
					UpdatedTimestamp: now.Unix(),
					State:            OwnerActive,
					OwnedPartition:   1,
				},
			},
		}, desc)
	})

	t.Run("should update an existing owner", func(t *testing.T) {
		desc := NewPartitionRingDesc()
		require.True(t, desc.AddOrUpdateOwner("instance-1", OwnerActive, 1, now))

		// Update the owner.
		require.True(t, desc.AddOrUpdateOwner("instance-1", OwnerActive, 2, now.Add(time.Second)))

		assert.Equal(t, &PartitionRingDesc{
			Partitions: map[int32]PartitionDesc{},
			Owners: map[string]OwnerDesc{
				"instance-1": {
					UpdatedTimestamp: now.Add(time.Second).Unix(),
					State:            OwnerActive,
					OwnedPartition:   2,
				},
			},
		}, desc)
	})

	t.Run("should be a no-op if the owner already exist", func(t *testing.T) {
		desc := NewPartitionRingDesc()
		desc.AddOrUpdateOwner("instance-1", OwnerActive, 1, now)

		// Update the owner.
		require.False(t, desc.AddOrUpdateOwner("instance-1", OwnerActive, 1, now.Add(time.Second)))

		assert.Equal(t, &PartitionRingDesc{
			Partitions: map[int32]PartitionDesc{},
			Owners: map[string]OwnerDesc{
				"instance-1": {
					UpdatedTimestamp: now.Unix(), // Timestamp should not be updated.
					State:            OwnerActive,
					OwnedPartition:   1,
				},
			},
		}, desc)
	})
}

func TestPartitionRingDesc_DeleteOwner(t *testing.T) {
	now := time.Now()

	t.Run("should write an OwnerDeleted tombstone when the owner exists", func(t *testing.T) {
		desc := NewPartitionRingDesc()
		desc.AddOrUpdateOwner("instance-1", OwnerActive, 1, now)

		require.True(t, desc.DeleteOwner("instance-1", 1, now.Add(time.Second)))
		assert.Equal(t, OwnerDesc{
			OwnedPartition:   1,
			State:            OwnerDeleted,
			UpdatedTimestamp: now.Add(time.Second).Unix(),
		}, desc.Owners["instance-1"])
		assert.Equal(t, 0, desc.PartitionOwnersCount(1))
		assert.Equal(t, map[int32][]string{}, desc.ownersByPartition())
	})

	t.Run("should write an OwnerDeleted tombstone when the owner is absent from the local view", func(t *testing.T) {
		desc := NewPartitionRingDesc()

		require.True(t, desc.DeleteOwner("instance-1", 24, now))
		assert.Equal(t, OwnerDesc{
			OwnedPartition:   24,
			State:            OwnerDeleted,
			UpdatedTimestamp: now.Unix(),
		}, desc.Owners["instance-1"])
		assert.Equal(t, 0, desc.PartitionOwnersCount(24))
	})

	t.Run("should preserve OwnedPartition from the existing owner entry", func(t *testing.T) {
		desc := NewPartitionRingDesc()
		desc.AddOrUpdateOwner("instance-1", OwnerActive, 7, now)

		require.True(t, desc.DeleteOwner("instance-1", 99, now.Add(time.Second)))
		assert.Equal(t, int32(7), desc.Owners["instance-1"].OwnedPartition)
	})

	t.Run("should be a no-op if the owner is already deleted", func(t *testing.T) {
		desc := NewPartitionRingDesc()
		require.True(t, desc.DeleteOwner("instance-1", 1, now))
		require.False(t, desc.DeleteOwner("instance-1", 1, now.Add(time.Second)))
		assert.Equal(t, now.Unix(), desc.Owners["instance-1"].UpdatedTimestamp)
	})
}

func TestPartitionRingDesc_PartitionOwnersCount_IgnoresDeleted(t *testing.T) {
	now := time.Now()
	desc := NewPartitionRingDesc()
	desc.AddOrUpdateOwner("owner-active", OwnerActive, 1, now)
	desc.AddOrUpdateOwner("owner-deleted", OwnerDeleted, 1, now)

	assert.Equal(t, 1, desc.PartitionOwnersCount(1))
	assert.ElementsMatch(t, []string{"owner-active"}, desc.ownersByPartition()[1])
}

// TestPartitionRingDesc_StaleLocalCASView_RemoveOwnerVsDeleteOwner compares the two
// owner-removal strategies when the local CAS view is missing the owner entry
// (the failure mode that leaves a stale partition owner after prepare_shutdown).
//
// RemoveOwner is a no-op against the stale view, so nothing is gossiped and the
// owner survives in the converged ring. DeleteOwner always writes an OwnerDeleted
// tombstone, which merges into the converged ring and clears the owner.
func TestPartitionRingDesc_StaleLocalCASView_RemoveOwnerVsDeleteOwner(t *testing.T) {
	const (
		partitionID = int32(24)
		instanceID  = "partition-ingester-a-24"
	)
	now := time.Now()

	newConvergedRing := func() *PartitionRingDesc {
		desc := NewPartitionRingDesc()
		desc.AddPartition(partitionID, PartitionActive, now)
		desc.AddOrUpdateOwner(instanceID, OwnerActive, partitionID, now)
		return desc
	}

	newStaleLocalView := func() *PartitionRingDesc {
		desc := NewPartitionRingDesc()
		desc.AddPartition(partitionID, PartitionActive, now)
		return desc
	}

	t.Run("RemoveOwner leaves the owner in the converged ring", func(t *testing.T) {
		converged := newConvergedRing()
		localView := newStaleLocalView()

		changed := localView.RemoveOwner(instanceID)
		require.False(t, changed, "RemoveOwner must be a no-op when the owner is absent from the local view")

		// Nothing was written, so gossip has no deletion to merge.
		_, err := converged.Merge(localView, false)
		require.NoError(t, err)

		require.True(t, converged.HasOwner(instanceID))
		require.Equal(t, OwnerActive, converged.Owners[instanceID].State)
		require.Equal(t, 1, converged.PartitionOwnersCount(partitionID))
	})

	t.Run("DeleteOwner clears the owner from the converged ring", func(t *testing.T) {
		converged := newConvergedRing()
		localView := newStaleLocalView()

		changed := localView.DeleteOwner(instanceID, partitionID, now.Add(time.Second))
		require.True(t, changed, "DeleteOwner must write a tombstone even when the owner is absent from the local view")
		require.Equal(t, OwnerDeleted, localView.Owners[instanceID].State)

		_, err := converged.Merge(localView, false)
		require.NoError(t, err)

		require.Equal(t, OwnerDeleted, converged.Owners[instanceID].State)
		require.Equal(t, 0, converged.PartitionOwnersCount(partitionID))
		require.Equal(t, map[int32][]string{}, converged.ownersByPartition())
	})
}

func TestPartitionRingDesc_Merge_AddPartition(t *testing.T) {
	tests := map[string]struct {
		local                *PartitionRingDesc
		incoming             *PartitionRingDesc
		expectedUpdatedLocal memberlist.Mergeable
		expectedChange       memberlist.Mergeable
	}{
		"the first partition is added without owners": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners:     map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"the first partition is added with owners": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners:     map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
				},
			},
		},
		"a new partition is added without owners": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"a new partition is added with owners": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
					"ingester-zone-b-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 25},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
					"ingester-zone-b-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 25},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
					"ingester-zone-b-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 25},
				},
			},
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			for _, localCAS := range []bool{true, false} {
				t.Run(fmt.Sprintf("Local CAS: %t", localCAS), func(t *testing.T) {
					var (
						localCopy    = testData.local.Clone()
						incomingCopy = testData.incoming.Clone()
					)

					change, err := localCopy.Merge(incomingCopy, localCAS)
					require.NoError(t, err)
					assert.Equal(t, testData.expectedUpdatedLocal, localCopy)
					assert.Equal(t, testData.expectedChange, change)
				})
			}
		})
	}
}

func TestPartitionRingDesc_Merge_UpdatePartition(t *testing.T) {
	tests := map[string]struct {
		local                *PartitionRingDesc
		incoming             *PartitionRingDesc
		expectedUpdatedLocal memberlist.Mergeable
		expectedChange       memberlist.Mergeable
	}{
		"partition state changed with newer timestamp": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
					"ingester-zone-b-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 25},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionInactive, StateTimestamp: 30}, // State changed with newer timestamp.
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
					"ingester-zone-b-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 25},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionInactive, StateTimestamp: 30},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
					"ingester-zone-b-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 25},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionInactive, StateTimestamp: 30},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"partition state changed with older timestamp": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
					"ingester-zone-b-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 25},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionInactive, StateTimestamp: 10}, // State changed with older timestamp.
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
					"ingester-zone-b-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 25},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
					"ingester-zone-b-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 25},
				},
			},
			expectedChange: nil,
		},
		"partition state not changed but state timestamp updated with newer one": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
					"ingester-zone-b-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 25},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 30}, // State timestamp updated with newer one.
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
					"ingester-zone-b-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 25},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 30},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 15},
					"ingester-zone-b-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 25},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 30},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"incoming derived token scheme replaces local stored one with equal token scheme timestamp": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, State: PartitionInactive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, State: PartitionInactive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, State: PartitionInactive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"token scheme and tokens changed with newer token scheme timestamp": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, TokenSchemeTimestamp: 20, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, TokenSchemeTimestamp: 20, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, TokenSchemeTimestamp: 20, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"token scheme and tokens reverted with newer token scheme timestamp": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, TokenSchemeTimestamp: 20, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, TokenScheme: PartitionTokensStored, TokenSchemeTimestamp: 30, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, TokenScheme: PartitionTokensStored, TokenSchemeTimestamp: 30, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, TokenScheme: PartitionTokensStored, TokenSchemeTimestamp: 30, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"token scheme and tokens changed with older token scheme timestamp": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, TokenScheme: PartitionTokensStored, TokenSchemeTimestamp: 30, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, TokenSchemeTimestamp: 20, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, TokenScheme: PartitionTokensStored, TokenSchemeTimestamp: 30, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: nil,
		},
		"local derived token scheme is kept with equal token scheme timestamp": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, TokenSchemeTimestamp: 20, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, TokenScheme: PartitionTokensStored, TokenSchemeTimestamp: 20, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, TokenSchemeTimestamp: 20, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: nil,
		},
		"derived token scheme is kept when an incoming stored token scheme has no token scheme timestamp": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: nil,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			for _, localCAS := range []bool{true, false} {
				t.Run(fmt.Sprintf("Local CAS: %t", localCAS), func(t *testing.T) {
					var (
						localCopy    = testData.local.Clone()
						incomingCopy = testData.incoming.Clone()
					)

					change, err := localCopy.Merge(incomingCopy, localCAS)
					require.NoError(t, err)
					assert.Equal(t, testData.expectedUpdatedLocal, localCopy)
					assert.Equal(t, testData.expectedChange, change)
				})
			}
		})
	}
}

func TestPartitionRingDesc_Merge_StateChangeLocked(t *testing.T) {
	now := time.Now()

	// Initial state: locked=false
	r1 := NewPartitionRingDesc()
	r1.AddPartition(1, PartitionActive, now)
	r1.UpdatePartitionStateChangeLock(1, false, now)

	r2 := NewPartitionRingDesc()
	r2.AddPartition(1, PartitionActive, now)
	r2.UpdatePartitionStateChangeLock(1, true, now.Add(time.Second))

	// Merge r2 into r1
	merged, err := r1.Merge(r2, false)
	assert.NoError(t, err)
	assert.NotNil(t, merged)

	// Verify r1 is updated
	assert.True(t, r1.Partitions[1].StateChangeLocked)
	assert.Equal(t, now.Add(time.Second).Unix(), r1.Partitions[1].StateChangeLockedTimestamp)

	change := merged.(*PartitionRingDesc)
	assert.True(t, change.Partitions[1].StateChangeLocked)
}

func TestPartitionRingDesc_Merge_RemovePartition(t *testing.T) {
	now := time.Unix(10000, 0)

	tests := map[string]struct {
		localCAS             bool
		local                *PartitionRingDesc
		incoming             *PartitionRingDesc
		expectedUpdatedLocal memberlist.Mergeable
		expectedChange       memberlist.Mergeable
	}{
		"local change: partition removed and local partition state is not deleted yet": {
			localCAS: true,
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					// Partition 2 removed.
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionDeleted, StateTimestamp: now.Unix()},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionDeleted, StateTimestamp: now.Unix()},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"local change: partition removed and local partition state is already deleted": {
			localCAS: true,
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionDeleted, StateTimestamp: 20}, // Local state is already deleted.
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					// Partition 2 removed.
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionDeleted, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedChange: nil,
		},
		"incoming change: partition removed with newer timestamp": {
			localCAS: false,
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionDeleted, StateTimestamp: 30}, // Partition deleted with newer timestamp.
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionDeleted, StateTimestamp: 30},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionDeleted, StateTimestamp: 30},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"incoming change: partition removed with equal timestamp, deletion should win": {
			localCAS: false,
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionDeleted, StateTimestamp: 20}, // Partition deleted with equal timestamp.
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionDeleted, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionDeleted, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"incoming change: partition removed with older timestamp": {
			localCAS: false,
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionDeleted, StateTimestamp: 10}, // Partition deleted with older timestamp.
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedChange: nil,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			var (
				localCopy    = testData.local.Clone().(*PartitionRingDesc)
				incomingCopy = testData.incoming.Clone()
			)

			change, err := localCopy.mergeWithTime(incomingCopy, testData.localCAS, now)
			require.NoError(t, err)
			assert.Equal(t, testData.expectedUpdatedLocal, localCopy)
			assert.Equal(t, testData.expectedChange, change)
		})
	}
}

func TestPartitionRingDesc_Merge_AddOwner(t *testing.T) {
	tests := map[string]struct {
		local                *PartitionRingDesc
		incoming             *PartitionRingDesc
		expectedUpdatedLocal memberlist.Mergeable
		expectedChange       memberlist.Mergeable
	}{
		"add the first owner to a partition": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
				},
			},
		},
		"add the second owner to a partition": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners: map[string]OwnerDesc{
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			for _, localCAS := range []bool{true, false} {
				t.Run(fmt.Sprintf("Local CAS: %t", localCAS), func(t *testing.T) {
					var (
						localCopy    = testData.local.Clone()
						incomingCopy = testData.incoming.Clone()
					)

					change, err := localCopy.Merge(incomingCopy, localCAS)
					require.NoError(t, err)
					assert.Equal(t, testData.expectedUpdatedLocal, localCopy)
					assert.Equal(t, testData.expectedChange, change)
				})
			}
		})
	}
}

func TestPartitionRingDesc_Merge_RemoveOwner(t *testing.T) {
	now := time.Unix(10000, 0)

	tests := map[string]struct {
		localCAS             bool
		local                *PartitionRingDesc
		incoming             *PartitionRingDesc
		expectedUpdatedLocal memberlist.Mergeable
		expectedChange       memberlist.Mergeable
	}{
		"local change: owner removed and local owner state is not deleted yet": {
			localCAS: true,
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					// Owner ingester-zone-a-1 removed.
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerDeleted, UpdatedTimestamp: now.Unix()},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerDeleted, UpdatedTimestamp: now.Unix()},
				},
			},
		},
		"local change: partition removed and local partition state is already deleted": {
			localCAS: true,
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerDeleted, UpdatedTimestamp: 20}, // Local state is already deleted.
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					// Owner ingester-zone-a-1 removed.
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerDeleted, UpdatedTimestamp: 20},
				},
			},
			expectedChange: nil,
		},
		"incoming change: owner removed with newer timestamp": {
			localCAS: false,
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerDeleted, UpdatedTimestamp: 30}, // Owner deleted with newer timestamp.
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerDeleted, UpdatedTimestamp: 30},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerDeleted, UpdatedTimestamp: 30},
				},
			},
		},
		"incoming change: owner removed with equal timestamp, deletion should win": {
			localCAS: false,
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerDeleted, UpdatedTimestamp: 20}, // Owner deleted with equal timestamp.
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerDeleted, UpdatedTimestamp: 20},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerDeleted, UpdatedTimestamp: 20},
				},
			},
		},
		"incoming change: owner removed with older timestamp": {
			localCAS: false,
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerDeleted, UpdatedTimestamp: 10}, // Owner deleted with older timestamp.
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: 10},
					2: {Id: 2, Tokens: []uint32{4, 5, 6}, State: PartitionActive, StateTimestamp: 20},
				},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: 10},
					"ingester-zone-a-1": {OwnedPartition: 2, State: OwnerActive, UpdatedTimestamp: 20},
				},
			},
			expectedChange: nil,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			var (
				localCopy    = testData.local.Clone().(*PartitionRingDesc)
				incomingCopy = testData.incoming.Clone()
			)

			change, err := localCopy.mergeWithTime(incomingCopy, testData.localCAS, now)
			require.NoError(t, err)
			assert.Equal(t, testData.expectedUpdatedLocal, localCopy)
			assert.Equal(t, testData.expectedChange, change)
		})
	}
}

func TestPartitionRingDesc_Merge_EdgeCases(t *testing.T) {
	t.Run("should not panic if the mergerable is nil", func(t *testing.T) {
		desc := NewPartitionRingDesc()

		actual, err := desc.Merge(nil, false)
		require.NoError(t, err)
		require.Nil(t, actual)

		actual, err = desc.Merge((*PartitionRingDesc)(nil), false)
		require.NoError(t, err)
		require.Nil(t, actual)
	})

	t.Run("should not panic if local version has been decoded from an empty struct received via pull-push mechanism", func(t *testing.T) {
		// Let's assume there's a remote endpoint with empty partitions and owners.
		// These maps are non-nil but empty in the remote endpoint.
		remote := NewPartitionRingDesc()
		require.NotNil(t, remote.Partitions)
		require.NotNil(t, remote.Owners)
		require.Empty(t, remote.Partitions)
		require.Empty(t, remote.Owners)

		// The local process pull the state from the remote endpoint.
		// The remote endpoint encodes the struct and then the local process decodes it.
		codec := GetPartitionRingCodec()
		encoded, err := codec.Encode(remote)
		require.NoError(t, err)
		decoded, err := codec.Decode(encoded)
		require.NoError(t, err)

		local := decoded.(*PartitionRingDesc)
		require.NotNil(t, local.Partitions)
		require.NotNil(t, local.Owners)
		require.Empty(t, local.Partitions)
		require.Empty(t, local.Owners)

		// Then the local process receives an incoming update with some partitions and owners.
		incoming := NewPartitionRingDesc()
		incoming.AddPartition(1, PartitionActive, time.Unix(10, 0))
		incoming.AddOrUpdateOwner("instance-1", OwnerActive, 1, time.Unix(10, 0))

		change, err := local.Merge(incoming, false)
		require.NoError(t, err)
		assert.Equal(t, incoming, local)
		assert.Equal(t, incoming, change)
	})
}

func TestPartitionRingDesc_RemoveTombstones(t *testing.T) {
	now := time.Now()

	createTestRing := func() *PartitionRingDesc {
		desc := NewPartitionRingDesc()
		desc.AddPartition(1, PartitionActive, now.Add(1*time.Second))
		desc.AddPartition(2, PartitionInactive, now.Add(2*time.Second))
		desc.AddPartition(3, PartitionDeleted, now.Add(3*time.Second))
		desc.AddOrUpdateOwner("owner-1", OwnerActive, 1, now.Add(4*time.Second))
		desc.AddOrUpdateOwner("owner-2", OwnerActive, 2, now.Add(4*time.Second))
		desc.AddOrUpdateOwner("owner-3", OwnerDeleted, 3, now.Add(4*time.Second))
		return desc
	}

	t.Run("should remove all tombstones when limit is zero value", func(t *testing.T) {
		desc := createTestRing()
		total, removed := desc.RemoveTombstones(time.Time{})
		assert.Equal(t, 0, total)
		assert.Equal(t, 2, removed)
		assert.False(t, desc.HasPartition(3))
		assert.False(t, desc.HasOwner("owner-3"))
	})

	t.Run("should remove tombstones older or equal to the limit when specified", func(t *testing.T) {
		desc := createTestRing()

		total, removed := desc.RemoveTombstones(now)
		assert.Equal(t, 2, total)
		assert.Equal(t, 0, removed)
		assert.True(t, desc.HasPartition(3))
		assert.True(t, desc.HasOwner("owner-3"))

		total, removed = desc.RemoveTombstones(now.Add(3 * time.Second))
		assert.Equal(t, 1, total)
		assert.Equal(t, 1, removed)
		assert.False(t, desc.HasPartition(3))
		assert.True(t, desc.HasOwner("owner-3"))

		total, removed = desc.RemoveTombstones(now.Add(4 * time.Second))
		assert.Equal(t, 0, total)
		assert.Equal(t, 1, removed)
		assert.False(t, desc.HasPartition(3))
		assert.False(t, desc.HasOwner("owner-3"))
	})
}

func TestPartitionRingDesc_UpdatePartitionState(t *testing.T) {
	now := time.Now()

	t.Run("should return error when state change is locked", func(t *testing.T) {
		desc := NewPartitionRingDesc()
		desc.AddPartition(1, PartitionActive, now)
		desc.UpdatePartitionStateChangeLock(1, true, now)

		changed, err := desc.UpdatePartitionState(1, PartitionInactive, now.Add(time.Second))
		require.ErrorIs(t, err, ErrPartitionStateChangeLocked)
		assert.False(t, changed)
		// State should not be changed
		assert.Equal(t, PartitionActive, desc.Partitions[1].State)
		assert.Equal(t, now.Unix(), desc.Partitions[1].StateTimestamp)
	})

	t.Run("should update state after lock is released", func(t *testing.T) {
		desc := NewPartitionRingDesc()
		desc.AddPartition(1, PartitionActive, now)

		// Lock the state change
		desc.UpdatePartitionStateChangeLock(1, true, now)

		// Try to update state - should fail
		changed, err := desc.UpdatePartitionState(1, PartitionInactive, now.Add(time.Second))
		require.ErrorIs(t, err, ErrPartitionStateChangeLocked)
		assert.False(t, changed)

		desc.UpdatePartitionStateChangeLock(1, false, now.Add(2*time.Second))

		// Try to update state - should succeed
		changed, err = desc.UpdatePartitionState(1, PartitionInactive, now.Add(3*time.Second))
		require.NoError(t, err)
		assert.True(t, changed)
		assert.Equal(t, PartitionInactive, desc.Partitions[1].State)
	})
}

func TestPartitionRingDesc_UpdatePartitionTokenScheme(t *testing.T) {
	now := time.Now()
	stored := PartitionDesc{Id: 1, State: PartitionActive, StateTimestamp: 1, Tokens: generateStoredPartitionTokens(1), TokenSchemeTimestamp: now.Unix()}
	derived := PartitionDesc{Id: 1, State: PartitionActive, StateTimestamp: 1, TokenScheme: PartitionTokensSmt512, TokenSchemeTimestamp: now.Unix()}
	otherStoredTokens := PartitionDesc{Id: 1, State: PartitionActive, StateTimestamp: 1, Tokens: []uint32{1, 2, 3}}
	noStoredTokens := PartitionDesc{Id: 1, State: PartitionActive, StateTimestamp: 1}
	unknownScheme := PartitionDesc{Id: 1, State: PartitionActive, StateTimestamp: 1, TokenScheme: 99}

	for name, tc := range map[string]struct {
		existing        PartitionDesc
		scheme          PartitionTokenScheme
		expected        PartitionDesc
		expectedChanged bool
		expectedErr     error
	}{
		"stored tokens are converted to derived tokens with equal timestamp": {existing: stored, scheme: PartitionTokensSmt512, expected: derived, expectedChanged: true},
		"derived tokens are kept with equal timestamp":                       {existing: derived, scheme: PartitionTokensStored, expected: derived},
		"stored tokens that differ from derived tokens are kept":             {existing: otherStoredTokens, scheme: PartitionTokensSmt512, expected: otherStoredTokens, expectedErr: ErrPartitionTokenSchemeSwitchUnsafe},
		"empty stored tokens are kept":                                       {existing: noStoredTokens, scheme: PartitionTokensSmt512, expected: noStoredTokens, expectedErr: ErrPartitionTokenSchemeSwitchUnsafe},
		"unknown token scheme is kept":                                       {existing: unknownScheme, scheme: PartitionTokensStored, expected: unknownScheme, expectedErr: ErrPartitionTokenSchemeSwitchUnsafe},
	} {
		t.Run(name, func(t *testing.T) {
			desc := NewPartitionRingDesc()
			desc.Partitions[1] = tc.existing

			changed, err := desc.UpdatePartitionTokenScheme(1, tc.scheme, now)
			require.ErrorIs(t, err, tc.expectedErr)
			assert.Equal(t, tc.expectedChanged, changed)
			assert.Equal(t, tc.expected, desc.Partitions[1])
		})
	}
}

func TestPartitionRingDesc_PartitionOwnersCountUpdatedBefore(t *testing.T) {
	now := time.Now()

	desc := NewPartitionRingDesc()
	desc.AddPartition(1, PartitionActive, now)
	desc.AddPartition(2, PartitionActive, now)
	desc.AddOrUpdateOwner("owner-1-a", OwnerActive, 1, now)
	desc.AddOrUpdateOwner("owner-1-b", OwnerActive, 1, now.Add(-1*time.Second))
	desc.AddOrUpdateOwner("owner-1-c", OwnerActive, 1, now.Add(-2*time.Second))
	desc.AddOrUpdateOwner("owner-1-deleted", OwnerDeleted, 1, now.Add(-3*time.Second))
	desc.AddOrUpdateOwner("owner-2-a", OwnerActive, 2, now.Add(-3*time.Second))

	assert.Equal(t, 2, desc.PartitionOwnersCountUpdatedBefore(1, now))
	assert.Equal(t, 1, desc.PartitionOwnersCountUpdatedBefore(1, now.Add(-1*time.Second)))
	assert.Equal(t, 0, desc.PartitionOwnersCountUpdatedBefore(1, now.Add(-2*time.Second)))
}

func TestPartitionRingDesc_Merge_FutureTimestamps(t *testing.T) {
	now := time.Unix(10000, 0)
	valid := now.Unix()
	withinSkew := now.Add(maxFutureTimestampSkew).Unix()
	skewed := now.Add(90 * 24 * time.Hour).Unix()

	tests := map[string]struct {
		localCAS             bool
		local                *PartitionRingDesc
		incoming             *PartitionRingDesc
		expectedUpdatedLocal memberlist.Mergeable
		expectedChange       memberlist.Mergeable
	}{
		"incoming partition state too far in the future is ignored": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionInactive, StateTimestamp: skewed},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: nil,
		},
		"incoming partition state in the future within the allowed skew is accepted": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionInactive, StateTimestamp: withinSkew},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionInactive, StateTimestamp: withinSkew},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionInactive, StateTimestamp: withinSkew},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"incoming new partition with state too far in the future is not added": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners:     map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: skewed},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners:     map[string]OwnerDesc{},
			},
			expectedChange: nil,
		},
		"incoming new partition with only state change lock too far in the future is added": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners:     map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid, StateChangeLocked: true, StateChangeLockedTimestamp: skewed},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid, StateChangeLocked: true, StateChangeLockedTimestamp: skewed},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid, StateChangeLocked: true, StateChangeLockedTimestamp: skewed},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"local state change lock too far in the future is replaced by an incoming never locked one": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid, StateChangeLocked: true, StateChangeLockedTimestamp: skewed},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"incoming partition state change lock too far in the future is ignored": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid - 10, StateChangeLockedTimestamp: valid - 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionInactive, StateTimestamp: valid, StateChangeLocked: true, StateChangeLockedTimestamp: skewed},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionInactive, StateTimestamp: valid, StateChangeLockedTimestamp: valid - 10},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionInactive, StateTimestamp: valid, StateChangeLockedTimestamp: valid - 10},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"local partition timestamps too far in the future are replaced by older incoming ones": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionInactive, StateTimestamp: skewed, StateChangeLocked: true, StateChangeLockedTimestamp: skewed},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid, StateChangeLockedTimestamp: valid},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid, StateChangeLockedTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid, StateChangeLockedTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"incoming token scheme too far in the future is ignored": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid, TokenSchemeTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, State: PartitionActive, StateTimestamp: valid, TokenSchemeTimestamp: skewed},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid, TokenSchemeTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: nil,
		},
		"local token scheme too far in the future is replaced by an older incoming one": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, TokenScheme: PartitionTokensSmt512, State: PartitionActive, StateTimestamp: valid, TokenSchemeTimestamp: skewed},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid, TokenSchemeTimestamp: valid},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid, TokenSchemeTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: valid, TokenSchemeTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"local partition too far in the future is not replaced by itself": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionInactive, StateTimestamp: skewed, StateChangeLocked: true, StateChangeLockedTimestamp: skewed},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionInactive, StateTimestamp: skewed, StateChangeLocked: true, StateChangeLockedTimestamp: skewed},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionInactive, StateTimestamp: skewed, StateChangeLocked: true, StateChangeLockedTimestamp: skewed},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: nil,
		},
		"local CAS removing a partition too far in the future marks it as deleted now": {
			localCAS: true,
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionActive, StateTimestamp: skewed},
				},
				Owners: map[string]OwnerDesc{},
			},
			incoming: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionDeleted, StateTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{
					1: {Id: 1, Tokens: []uint32{1, 2, 3}, State: PartitionDeleted, StateTimestamp: valid},
				},
				Owners: map[string]OwnerDesc{},
			},
		},
		"incoming owner too far in the future is ignored": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: valid},
				},
			},
			incoming: &PartitionRingDesc{
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerDeleted, UpdatedTimestamp: skewed},
					"ingester-zone-b-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: skewed},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: valid},
				},
			},
			expectedChange: nil,
		},
		"local owner too far in the future is replaced by an older incoming one": {
			local: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerActive, UpdatedTimestamp: skewed},
				},
			},
			incoming: &PartitionRingDesc{
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerDeleted, UpdatedTimestamp: valid},
				},
			},
			expectedUpdatedLocal: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerDeleted, UpdatedTimestamp: valid},
				},
			},
			expectedChange: &PartitionRingDesc{
				Partitions: map[int32]PartitionDesc{},
				Owners: map[string]OwnerDesc{
					"ingester-zone-a-0": {OwnedPartition: 1, State: OwnerDeleted, UpdatedTimestamp: valid},
				},
			},
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			var (
				localCopy    = testData.local.Clone().(*PartitionRingDesc)
				incomingCopy = testData.incoming.Clone()
			)

			change, err := localCopy.mergeWithTime(incomingCopy, testData.localCAS, now)
			require.NoError(t, err)
			assert.Equal(t, testData.expectedUpdatedLocal, localCopy)
			assert.Equal(t, testData.expectedChange, change)
		})
	}
}

func TestPartitionRingDesc_MergeContent(t *testing.T) {
	now := time.Now()

	t.Run("empty ring", func(t *testing.T) {
		require.Empty(t, NewPartitionRingDesc().MergeContent())
	})

	t.Run("returns exactly the partition and owner IDs", func(t *testing.T) {
		desc := NewPartitionRingDesc()
		desc.AddPartition(1, PartitionActive, now)
		desc.AddPartition(2, PartitionActive, now)
		desc.AddOrUpdateOwner("ingester-zone-a-0", OwnerActive, 1, now)

		require.ElementsMatch(t, []string{"1", "2", "ingester-zone-a-0"}, desc.MergeContent())
	})
}

func TestPartitionRingDesc_TokenSchemeSurvivesEncodeAndClone(t *testing.T) {
	for _, scheme := range []PartitionTokenScheme{PartitionTokensStored, PartitionTokensSmt512, 99} {
		t.Run(fmt.Sprint(scheme), func(t *testing.T) {
			desc := NewPartitionRingDesc()
			desc.Partitions[1] = PartitionDesc{Id: 1, Tokens: []uint32{10}, TokenScheme: scheme, TokenSchemeTimestamp: 2, State: PartitionActive, StateTimestamp: 1}
			encoded, err := GetPartitionRingCodec().Encode(desc)
			require.NoError(t, err)
			decoded, err := GetPartitionRingCodec().Decode(encoded)
			require.NoError(t, err)
			assert.Equal(t, desc, decoded)
			assert.Equal(t, desc, desc.Clone())
		})
	}
}

func BenchmarkPartitionRing_TokenSchemeEncodedSize(b *testing.B) {
	tokens, err := generatePartitionTokens(4524)
	require.NoError(b, err)
	for _, count := range []int{100, 512, 2048, 4525} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			stored, derived := partitionRingTokenSchemeDescriptors(tokens[:count])
			codec := GetPartitionRingCodec()
			var storedBytes, derivedBytes []byte
			for b.Loop() {
				var err error
				storedBytes, err = codec.Encode(stored)
				require.NoError(b, err)
				derivedBytes, err = codec.Encode(derived)
				require.NoError(b, err)
			}
			b.ReportMetric(float64(len(storedBytes)), "stored-bytes/ring")
			b.ReportMetric(float64(len(storedBytes))/float64(count), "stored-bytes/partition")
			b.ReportMetric(float64(len(derivedBytes)), "derived-bytes/ring")
			b.ReportMetric(float64(len(derivedBytes))/float64(count), "derived-bytes/partition")
		})
	}
}

func partitionRingTokenSchemeDescriptors(tokens []Tokens) (*PartitionRingDesc, *PartitionRingDesc) {
	stored, derived := NewPartitionRingDesc(), NewPartitionRingDesc()
	for id, partitionTokens := range tokens {
		stored.Partitions[int32(id)] = PartitionDesc{Id: int32(id), Tokens: partitionTokens, State: PartitionActive, StateTimestamp: 1700000000}
		derived.AddPartitionWithDerivedTokens(int32(id), PartitionActive, time.Unix(1700000000, 0))
	}
	return stored, derived
}
