package kafka

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"
)

// ... (rest of reader.go remains unchanged) ...

type commitRequest struct {
	offsets map[int]int64
	errChan chan error
}

type Reader struct {
	// ... (other fields remain unchanged) ...
	commitChan chan commitRequest
	// ...
}

func NewReader(config ReaderConfig) *Reader {
	// ...
	if config.CommitInterval > 0 {
		r.commitChan = make(chan commitRequest, 100)
		r.wg.Add(1)
		go r.commitLoop()
	}
	// ...
}

func (r *Reader) CommitMessages(ctx context.Context, msgs ...Message) error {
	if len(msgs) == 0 {
		return nil
	}

	if r.config.GroupID == "" {
		return errors.New("cannot commit messages when GroupID is not set")
	}

	offsets := make(map[int]int64)
	for _, msg := range msgs {
		offsets[msg.Partition] = msg.Offset + 1
	}

	if r.config.CommitInterval > 0 {
		select {
		case r.commitChan <- commitRequest{offsets: offsets}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-r.closeChan:
			return io.ErrClosedPipe
		}
	}

	return r.commitOffsets(ctx, offsets)
}

func (r *Reader) commitLoop() {
	defer r.wg.Done()

	ticker := time.NewTicker(r.config.CommitInterval)
	defer ticker.Stop()

	offsets := make(map[int]int64)

	for {
		select {
		case <-ticker.C:
			if len(offsets) > 0 {
				if err := r.commitOffsets(context.Background(), offsets); err != nil {
					// Keep offsets on error to retry later
				} else {
					offsets = make(map[int]int64)
				}
			}
		case req := <-r.commitChan:
			for partition, offset := range req.offsets {
				if offset > offsets[partition] {
					offsets[partition] = offset
				}
			}
			if req.errChan != nil {
				var err error
				if len(offsets) > 0 {
					err = r.commitOffsets(context.Background(), offsets)
					if err == nil {
						offsets = make(map[int]int64)
					}
				}
				req.errChan <- err
			}
		case <-r.closeChan:
			if len(offsets) > 0 {
				r.commitOffsets(context.Background(), offsets)
			}
			return
		}
	}
}

func (r *Reader) flushPendingCommits(ctx context.Context) error {
	if r.config.CommitInterval <= 0 {
		return nil
	}

	errChan := make(chan error, 1)
	select {
	case r.commitChan <- commitRequest{errChan: errChan}:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.closeChan:
		return io.ErrClosedPipe
	}

	select {
	case err := <-errChan:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-r.closeChan:
		return io.ErrClosedPipe
	}
}

func (r *Reader) runGeneration(ctx context.Context, gen *Generation) {
	defer func() {
		if err := r.flushPendingCommits(ctx); err != nil {
			r.error("error flushing pending commits: %s", err)
		}
	}()
	// ... (rest of runGeneration remains unchanged) ...
}

func (r *Reader) commitOffsets(ctx context.Context, offsets map[int]int64) error {
	r.mutex.Lock()
	gen := r.gen
	r.mutex.Unlock()

	if gen == nil {
		return errors.New("no active generation to commit offsets for")
	}

	assignedPartitions := make(map[int]bool)
	for _, partition := range gen.Assignments[r.config.Topic] {
		assignedPartitions[int(partition)] = true
	}

	topicOffsets := make(map[int32]int64)
	for partition, offset := range offsets {
		if assignedPartitions[partition] {
			topicOffsets[int32(partition)] = offset
		}
	}

	if len(topicOffsets) == 0 {
		return nil
	}

	err := gen.CommitOffsets(map[string]map[int32]int64{
		r.config.Topic: topicOffsets,
	})
	return err
}