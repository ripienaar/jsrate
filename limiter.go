package jsrate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/synadia-io/orbit.go/jetstreamext"
)

var ErrRateExceeded = errors.New("rate limit exceeded")
var ErrStorageFailed = errors.New("storage failed")

// Limiter provides distributed rate limiting using JetStream
type Limiter interface {
	// Do takes a slot and runs f, returns ErrRateExceeded if no slot is available, ErrStorageFailed for JetStream errors
	Do(ctx context.Context, item string, f func()) error

	// DoN takes count slots atomically for item and runs f. The function only runs when all the slots can be obtained,
	// else it fails and the batch is backed out. Returns ErrRateExceeded if not enough slots are available,
	// ErrStorageFailed for JetStream errors.
	DoN(ctx context.Context, count int, item string, f func()) error

	// Delete removes the limiter stream
	Delete() error
}

// LimiterConfig configures the rate limiter
type LimiterConfig struct {
	// Window is the time window for rate limiting
	Window time.Duration
	// Limit is the maximum number of operations allowed per item within the window
	Limit int64
	// Storage is the storage type for the stream (defaults to MemoryStorage)
	Storage jetstream.StorageType
	// Replicas is the number of stream replicas (defaults to 1)
	Replicas int
}

type limiter struct {
	js            jetstream.JetStream
	name          string
	stream        jetstream.Stream
	subjectPrefix string
}

// NewLimiter creates a new Limiter with the given configuration.
// If the stream already exists, it attaches to it and config is ignored.
func NewLimiter(js jetstream.JetStream, name string, conf *LimiterConfig) (Limiter, error) {
	if js == nil {
		return nil, fmt.Errorf("jetstream instance is required")
	}
	if name == "" {
		return nil, fmt.Errorf("name is required")
	}

	l := &limiter{
		js:   js,
		name: name,
	}

	// Set subject prefix based on name
	l.subjectPrefix = fmt.Sprintf("jsrate.%s", name)

	// Try to get existing stream
	stream, err := js.Stream(context.Background(), name)
	if err == nil {
		// Stream exists, attach to it
		l.stream = stream
		return l, nil
	}

	// Stream doesn't exist, create it
	if conf == nil {
		return nil, fmt.Errorf("configuration is required when creating a new limiter")
	}

	// Set defaults
	storage := conf.Storage
	if storage == 0 {
		storage = jetstream.MemoryStorage
	}

	replicas := conf.Replicas
	if replicas == 0 {
		replicas = 1
	}

	streamConfig := jetstream.StreamConfig{
		Name:                 name,
		Subjects:             []string{fmt.Sprintf("%s.>", l.subjectPrefix)},
		MaxAge:               conf.Window,
		MaxMsgsPerSubject:    conf.Limit,
		Discard:              jetstream.DiscardNew,
		DiscardNewPerSubject: true,
		AllowDirect:          true,
		Storage:              storage,
		Replicas:             replicas,
		AllowAtomicPublish:   true,
	}

	stream, err = js.CreateStream(context.Background(), streamConfig)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to create stream: %v", ErrStorageFailed, err)
	}

	l.stream = stream
	return l, nil
}

// Do takes a slot for the given item and runs f. Returns ErrRateExceeded if no slot is available,
// ErrStorageFailed for JetStream errors.
func (l *limiter) Do(ctx context.Context, item string, f func()) error {
	// Construct the full subject by appending item to prefix
	subject := fmt.Sprintf("%s.%s", l.subjectPrefix, item)

	// Try to publish a message to claim a slot
	_, err := l.js.Publish(ctx, subject, []byte("slot"))
	if err != nil {
		// Check if it's a JetStream API error indicating rate limit exceeded
		var apiErr *jetstream.APIError
		if errors.As(err, &apiErr) && apiErr.ErrorCode == 10077 {
			return ErrRateExceeded
		}
		return fmt.Errorf("%w: %w", ErrStorageFailed, err)
	}

	// Slot acquired, run the function
	f()
	return nil
}

// DoN takes a number of slots for the given item and runs f. The function only runs when all the slots can be obtained
// else it fails, the batch is written in an atomic way and will be backed out on error. Returns ErrRateExceeded if not
// enough slots are available, ErrStorageFailed for JetStream errors.
func (l *limiter) DoN(ctx context.Context, count int, item string, f func()) error {
	subject := fmt.Sprintf("%s.%s", l.subjectPrefix, item)

	messages := make([]*nats.Msg, 0, count)
	for range count {
		messages = append(messages, &nats.Msg{
			Subject: subject,
			Data:    []byte("slot"),
			Header:  nats.Header{},
		})
	}

	_, err := jetstreamext.PublishMsgBatch(ctx, l.js, messages)
	if err != nil {
		var apiErr *jetstream.APIError
		if errors.As(err, &apiErr) && apiErr.ErrorCode == 10077 {
			return ErrRateExceeded
		}
		return fmt.Errorf("%w: %w", ErrStorageFailed, err)
	}

	f()
	return nil
}

// Delete removes the limiter stream
func (l *limiter) Delete() error {
	err := l.js.DeleteStream(context.Background(), l.name)
	if err != nil {
		return fmt.Errorf("%w: failed to delete stream: %v", ErrStorageFailed, err)
	}
	return nil
}
