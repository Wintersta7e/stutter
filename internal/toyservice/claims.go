package toyservice

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/nats-io/nats.go/jetstream"
)

// claimBucket holds one key per stream sequence whose side effect was applied.
const claimBucket = "toy-claims"

// Claims is kvguard's dedupe guard: a create-only write of the message's stream sequence into a
// key/value bucket, taken before the work.
//
// It writes with an expected revision of zero rather than the client's Create. Create answers a
// conflict by reading the key back, so every redelivery would add a read to the effect sequence and
// a working guard would warn instead of passing; this write is refused by the bus and adds nothing.
type Claims struct {
	kv jetstream.KeyValue
}

// OpenClaims opens the guard's bucket, creating it on the service's first start. It never empties
// it: the claims a start finds are the state a reset must restore.
func OpenClaims(ctx context.Context, js jetstream.JetStream) (*Claims, error) {
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: claimBucket, Storage: jetstream.FileStorage})
	if errors.Is(err, jetstream.ErrBucketExists) {
		kv, err = js.KeyValue(ctx, claimBucket)
	}

	if err != nil {
		return nil, fmt.Errorf("open the claim bucket: %w", err)
	}

	return &Claims{kv: kv}, nil
}

// Claim takes the claim on seq, and reports false when another delivery already took it.
func (c *Claims) Claim(ctx context.Context, seq uint64) (bool, error) {
	_, err := c.kv.Update(ctx, strconv.FormatUint(seq, 10), []byte("claimed"), 0)

	var apiErr *jetstream.APIError

	switch {
	case err == nil:
		return true, nil
	case errors.As(err, &apiErr) && apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence:
		return false, nil
	default:
		return false, fmt.Errorf("claim message %d: %w", seq, err)
	}
}
