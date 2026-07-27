package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ... (rest of consumergroup.go remains unchanged) ...

func (g *Generation) CommitOffsets(offsets map[string]map[int32]int64) error {
	select {
	case <-g.cg.ctx.Done():
		return g.cg.ctx.Err()
	default:
	}

	client, err := g.cg.client()
	if err != nil {
		return err
	}

	req := &OffsetCommitRequest{
		GroupID:      g.GroupID,
		GenerationID: g.ID,
		MemberID:     g.MemberID,
		Topics:       offsets,
	}

	response, err := client.OffsetCommit(g.cg.ctx, req)
	if err != nil {
		return err
	}
	for _, partitions := range response.Topics {
		for _, partition := range partitions {
			if partition.Error != nil {
				return partition.Error
			}
		}
	}
	return nil
}