package jsrate_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/ripienaar/jsrate"
)

func TestJSRate(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "JSRate Suite")
}

var _ = Describe("Limiter", func() {
	var (
		srv *server.Server
		nc  *nats.Conn
		js  jetstream.JetStream
		err error
	)

	BeforeEach(func() {
		// Create a unique temporary directory for this test
		tmpDir := GinkgoT().TempDir()

		// Start an embedded NATS server with JetStream enabled
		opts := &test.DefaultTestOptions
		opts.Port = -1 // Use random port
		opts.JetStream = true
		opts.StoreDir = tmpDir

		srv = test.RunServer(opts)
		Expect(srv).ToNot(BeNil())

		// Connect to the embedded server
		nc, err = nats.Connect(srv.ClientURL())
		Expect(err).ToNot(HaveOccurred())

		js, err = jetstream.New(nc)
		Expect(err).ToNot(HaveOccurred())
	})

	AfterEach(func() {
		if nc != nil {
			nc.Close()
		}
		if srv != nil {
			srv.Shutdown()
			srv.WaitForShutdown()
		}
	})

	Describe("NewLimiter", func() {
		It("should create a new limiter with valid config", func() {
			conf := &jsrate.LimiterConfig{
				Window: 1 * time.Minute,
				Limit:  10,
			}

			limiter, err := jsrate.NewLimiter(js, "test-limiter", conf)
			Expect(err).ToNot(HaveOccurred())
			Expect(limiter).ToNot(BeNil())

			// Cleanup
			err = limiter.Delete()
			Expect(err).ToNot(HaveOccurred())
		})

		It("should attach to existing stream", func() {
			conf := &jsrate.LimiterConfig{
				Window: 1 * time.Minute,
				Limit:  10,
			}

			limiter1, err := jsrate.NewLimiter(js, "test-limiter-existing", conf)
			Expect(err).ToNot(HaveOccurred())

			// Create second limiter with same name (should attach)
			limiter2, err := jsrate.NewLimiter(js, "test-limiter-existing", nil)
			Expect(err).ToNot(HaveOccurred())
			Expect(limiter2).ToNot(BeNil())

			// Cleanup
			err = limiter1.Delete()
			Expect(err).ToNot(HaveOccurred())
		})

		It("should return error when name is empty", func() {
			conf := &jsrate.LimiterConfig{
				Window: 1 * time.Minute,
				Limit:  10,
			}

			limiter, err := jsrate.NewLimiter(js, "", conf)
			Expect(err).To(HaveOccurred())
			Expect(limiter).To(BeNil())
		})

		It("should return error when jetstream is nil", func() {
			conf := &jsrate.LimiterConfig{
				Window: 1 * time.Minute,
				Limit:  10,
			}

			limiter, err := jsrate.NewLimiter(nil, "test", conf)
			Expect(err).To(HaveOccurred())
			Expect(limiter).To(BeNil())
		})

		It("should return error when creating new stream without config", func() {
			limiter, err := jsrate.NewLimiter(js, "test-no-config", nil)
			Expect(err).To(HaveOccurred())
			Expect(limiter).To(BeNil())
		})
	})

	Describe("Do", func() {
		var limiter jsrate.Limiter

		AfterEach(func() {
			if limiter != nil {
				limiter.Delete()
			}
		})

		It("should execute function when slot is available", func() {
			conf := &jsrate.LimiterConfig{
				Window: 1 * time.Minute,
				Limit:  5,
			}

			limiter, err = jsrate.NewLimiter(js, "test-do", conf)
			Expect(err).ToNot(HaveOccurred())

			executed := false
			err = limiter.Do(context.Background(), "item1", func() {
				executed = true
			})

			Expect(err).ToNot(HaveOccurred())
			Expect(executed).To(BeTrue())
		})

		It("should return ErrRateExceeded when rate limit is hit", func() {
			conf := &jsrate.LimiterConfig{
				Window: 10 * time.Second,
				Limit:  3,
			}

			limiter, err = jsrate.NewLimiter(js, "test-rate-exceeded", conf)
			Expect(err).ToNot(HaveOccurred())

			// Use up all slots for the same item
			for i := 0; i < 3; i++ {
				err = limiter.Do(context.Background(), "item1", func() {})
				Expect(err).ToNot(HaveOccurred())
			}

			// Next call for same item should fail
			err = limiter.Do(context.Background(), "item1", func() {
				Fail("should not execute")
			})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))
		})

		It("should allow new slots after window expires", func() {
			conf := &jsrate.LimiterConfig{
				Window: 2 * time.Second,
				Limit:  2,
			}

			limiter, err = jsrate.NewLimiter(js, "test-window-expiry", conf)
			Expect(err).ToNot(HaveOccurred())

			// Use up all slots for item1
			for i := 0; i < 2; i++ {
				err = limiter.Do(context.Background(), "item1", func() {})
				Expect(err).ToNot(HaveOccurred())
			}

			// Should be rate limited for item1
			err = limiter.Do(context.Background(), "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))

			// Wait for window to expire
			time.Sleep(3 * time.Second)

			// Should be able to use slots again for item1
			err = limiter.Do(context.Background(), "item1", func() {})
			Expect(err).ToNot(HaveOccurred())
		})
	})

	Describe("DoN", func() {
		var limiter jsrate.Limiter

		AfterEach(func() {
			if limiter != nil {
				limiter.Delete()
			}
		})

		It("should execute function when all slots are available", func() {
			conf := &jsrate.LimiterConfig{
				Window: 1 * time.Minute,
				Limit:  5,
			}

			limiter, err = jsrate.NewLimiter(js, "test-don", conf)
			Expect(err).ToNot(HaveOccurred())

			executed := false
			err = limiter.DoN(context.Background(), 3, "item1", func() {
				executed = true
			})

			Expect(err).ToNot(HaveOccurred())
			Expect(executed).To(BeTrue())
		})

		It("should return ErrRateExceeded when batch exceeds limit", func() {
			conf := &jsrate.LimiterConfig{
				Window: 10 * time.Second,
				Limit:  3,
			}

			limiter, err = jsrate.NewLimiter(js, "test-don-exceeds-limit", conf)
			Expect(err).ToNot(HaveOccurred())

			executed := false
			err = limiter.DoN(context.Background(), 5, "item1", func() {
				executed = true
			})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))
			Expect(executed).To(BeFalse())
		})

		It("should return ErrRateExceeded when batch exceeds remaining slots", func() {
			conf := &jsrate.LimiterConfig{
				Window: 10 * time.Second,
				Limit:  5,
			}

			limiter, err = jsrate.NewLimiter(js, "test-don-exceeds-remaining", conf)
			Expect(err).ToNot(HaveOccurred())

			// Use 3 of the 5 slots
			err = limiter.DoN(context.Background(), 3, "item1", func() {})
			Expect(err).ToNot(HaveOccurred())

			// Only 2 left, asking for 3 must fail
			executed := false
			err = limiter.DoN(context.Background(), 3, "item1", func() {
				executed = true
			})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))
			Expect(executed).To(BeFalse())
		})

		It("should not consume any slots when the batch fails (atomicity)", func() {
			conf := &jsrate.LimiterConfig{
				Window: 10 * time.Second,
				Limit:  5,
			}

			limiter, err = jsrate.NewLimiter(js, "test-don-atomic", conf)
			Expect(err).ToNot(HaveOccurred())

			// Consume 3 of 5 slots, 2 remain
			err = limiter.DoN(context.Background(), 3, "item1", func() {})
			Expect(err).ToNot(HaveOccurred())

			// Ask for 3 more, should fail
			err = limiter.DoN(context.Background(), 3, "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))

			// If the failed batch was atomic, exactly 2 slots remain. We
			// should be able to consume both with Do() and then the next
			// Do() must fail.
			err = limiter.Do(context.Background(), "item1", func() {})
			Expect(err).ToNot(HaveOccurred())
			err = limiter.Do(context.Background(), "item1", func() {})
			Expect(err).ToNot(HaveOccurred())

			err = limiter.Do(context.Background(), "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))
		})

		It("should allow new slots after window expires", func() {
			conf := &jsrate.LimiterConfig{
				Window: 2 * time.Second,
				Limit:  3,
			}

			limiter, err = jsrate.NewLimiter(js, "test-don-window-expiry", conf)
			Expect(err).ToNot(HaveOccurred())

			err = limiter.DoN(context.Background(), 3, "item1", func() {})
			Expect(err).ToNot(HaveOccurred())

			err = limiter.DoN(context.Background(), 1, "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))

			// Wait for window to expire
			time.Sleep(3 * time.Second)

			err = limiter.DoN(context.Background(), 3, "item1", func() {})
			Expect(err).ToNot(HaveOccurred())
		})

		It("should rate limit each item independently", func() {
			conf := &jsrate.LimiterConfig{
				Window: 10 * time.Second,
				Limit:  3,
			}

			limiter, err = jsrate.NewLimiter(js, "test-don-per-item", conf)
			Expect(err).ToNot(HaveOccurred())

			err = limiter.DoN(context.Background(), 3, "item1", func() {})
			Expect(err).ToNot(HaveOccurred())

			// item1 is fully consumed
			err = limiter.DoN(context.Background(), 1, "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))

			// item2 has its own budget
			err = limiter.DoN(context.Background(), 3, "item2", func() {})
			Expect(err).ToNot(HaveOccurred())

			err = limiter.DoN(context.Background(), 1, "item2", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))
		})

		It("should respect context cancellation", func() {
			conf := &jsrate.LimiterConfig{
				Window: 1 * time.Minute,
				Limit:  10,
			}

			limiter, err = jsrate.NewLimiter(js, "test-don-context", conf)
			Expect(err).ToNot(HaveOccurred())

			ctx, cancel := context.WithCancel(context.Background())
			cancel() // Cancel immediately

			executed := false
			err = limiter.DoN(ctx, 3, "item1", func() {
				executed = true
			})

			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError(ContainSubstring("storage failed")))
			Expect(executed).To(BeFalse())
		})

		It("should rate limit DoN across multiple limiter instances", func() {
			conf := &jsrate.LimiterConfig{
				Window: 10 * time.Second,
				Limit:  5,
			}

			limiter, err = jsrate.NewLimiter(js, "test-don-distributed", conf)
			Expect(err).ToNot(HaveOccurred())

			// Attach to same stream
			limiter2, err := jsrate.NewLimiter(js, "test-don-distributed", nil)
			Expect(err).ToNot(HaveOccurred())

			err = limiter.DoN(context.Background(), 3, "item1", func() {})
			Expect(err).ToNot(HaveOccurred())

			err = limiter2.DoN(context.Background(), 2, "item1", func() {})
			Expect(err).ToNot(HaveOccurred())

			err = limiter.DoN(context.Background(), 1, "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))

			err = limiter2.DoN(context.Background(), 1, "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))
		})
	})

	Describe("Do and DoN interop", func() {
		It("should share slot consumption between Do and DoN", func() {
			conf := &jsrate.LimiterConfig{
				Window: 10 * time.Second,
				Limit:  5,
			}

			limiter, err := jsrate.NewLimiter(js, "test-interop-share", conf)
			Expect(err).ToNot(HaveOccurred())
			defer limiter.Delete()

			// Consume 3 via Do
			for i := 0; i < 3; i++ {
				err = limiter.Do(context.Background(), "item1", func() {})
				Expect(err).ToNot(HaveOccurred())
			}

			// Only 2 left, DoN(3) must fail
			err = limiter.DoN(context.Background(), 3, "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))

			// DoN(2) should succeed and exhaust the budget
			err = limiter.DoN(context.Background(), 2, "item1", func() {})
			Expect(err).ToNot(HaveOccurred())

			// Now any further Do must fail
			err = limiter.Do(context.Background(), "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))
		})

		It("should let Do see slots consumed by DoN", func() {
			conf := &jsrate.LimiterConfig{
				Window: 10 * time.Second,
				Limit:  3,
			}

			limiter, err := jsrate.NewLimiter(js, "test-interop-don-first", conf)
			Expect(err).ToNot(HaveOccurred())
			defer limiter.Delete()

			err = limiter.DoN(context.Background(), 3, "item1", func() {})
			Expect(err).ToNot(HaveOccurred())

			err = limiter.Do(context.Background(), "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))
		})

		It("should support interleaved Do and DoN calls", func() {
			conf := &jsrate.LimiterConfig{
				Window: 10 * time.Second,
				Limit:  10,
			}

			limiter, err := jsrate.NewLimiter(js, "test-interop-interleave", conf)
			Expect(err).ToNot(HaveOccurred())
			defer limiter.Delete()

			// DoN(3): 7 remaining
			err = limiter.DoN(context.Background(), 3, "item1", func() {})
			Expect(err).ToNot(HaveOccurred())

			// Do x4: 3 remaining
			for i := 0; i < 4; i++ {
				err = limiter.Do(context.Background(), "item1", func() {})
				Expect(err).ToNot(HaveOccurred())
			}

			// DoN(3): 0 remaining
			err = limiter.DoN(context.Background(), 3, "item1", func() {})
			Expect(err).ToNot(HaveOccurred())

			// Do must fail
			err = limiter.Do(context.Background(), "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))

			// DoN(1) must also fail
			err = limiter.DoN(context.Background(), 1, "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))
		})

		It("should keep per-item independence across Do and DoN", func() {
			conf := &jsrate.LimiterConfig{
				Window: 10 * time.Second,
				Limit:  3,
			}

			limiter, err := jsrate.NewLimiter(js, "test-interop-per-item", conf)
			Expect(err).ToNot(HaveOccurred())
			defer limiter.Delete()

			err = limiter.DoN(context.Background(), 3, "item1", func() {})
			Expect(err).ToNot(HaveOccurred())

			// item1 exhausted via DoN
			err = limiter.Do(context.Background(), "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))

			// item2 untouched, Do should succeed
			err = limiter.Do(context.Background(), "item2", func() {})
			Expect(err).ToNot(HaveOccurred())
		})
	})

	Describe("Delete", func() {
		It("should delete the limiter stream", func() {
			conf := &jsrate.LimiterConfig{
				Window: 1 * time.Minute,
				Limit:  10,
			}

			limiter, err := jsrate.NewLimiter(js, "test-delete", conf)
			Expect(err).ToNot(HaveOccurred())

			err = limiter.Delete()
			Expect(err).ToNot(HaveOccurred())

			// Verify stream is deleted by trying to get it
			_, err = js.Stream(context.Background(), "test-delete")
			Expect(err).To(HaveOccurred())
		})
	})

	Describe("Distributed rate limiting", func() {
		It("should rate limit across multiple limiter instances", func() {
			conf := &jsrate.LimiterConfig{
				Window: 10 * time.Second,
				Limit:  5,
			}

			limiter1, err := jsrate.NewLimiter(js, "test-distributed", conf)
			Expect(err).ToNot(HaveOccurred())
			defer limiter1.Delete()

			// Attach to same stream
			limiter2, err := jsrate.NewLimiter(js, "test-distributed", nil)
			Expect(err).ToNot(HaveOccurred())

			// Use slots from both limiters for the same item
			for i := 0; i < 3; i++ {
				err = limiter1.Do(context.Background(), "item1", func() {})
				Expect(err).ToNot(HaveOccurred())
			}

			for i := 0; i < 2; i++ {
				err = limiter2.Do(context.Background(), "item1", func() {})
				Expect(err).ToNot(HaveOccurred())
			}

			// Next call from either should fail for item1
			err = limiter1.Do(context.Background(), "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))

			err = limiter2.Do(context.Background(), "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))
		})
	})

	Describe("Per-item rate limiting", func() {
		It("should rate limit each item independently", func() {
			conf := &jsrate.LimiterConfig{
				Window: 10 * time.Second,
				Limit:  2,
			}

			limiter, err := jsrate.NewLimiter(js, "test-per-item", conf)
			Expect(err).ToNot(HaveOccurred())
			defer limiter.Delete()

			// Use up all slots for item1
			for i := 0; i < 2; i++ {
				err = limiter.Do(context.Background(), "item1", func() {})
				Expect(err).ToNot(HaveOccurred())
			}

			// item1 should be rate limited
			err = limiter.Do(context.Background(), "item1", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))

			// item2 should still have slots available
			err = limiter.Do(context.Background(), "item2", func() {})
			Expect(err).ToNot(HaveOccurred())

			err = limiter.Do(context.Background(), "item2", func() {})
			Expect(err).ToNot(HaveOccurred())

			// Now item2 should also be rate limited
			err = limiter.Do(context.Background(), "item2", func() {})
			Expect(err).To(Equal(jsrate.ErrRateExceeded))
		})
	})

	Describe("Context cancellation", func() {
		It("should respect context cancellation", func() {
			conf := &jsrate.LimiterConfig{
				Window: 1 * time.Minute,
				Limit:  10,
			}

			limiter, err := jsrate.NewLimiter(js, "test-context", conf)
			Expect(err).ToNot(HaveOccurred())
			defer limiter.Delete()

			ctx, cancel := context.WithCancel(context.Background())
			cancel() // Cancel immediately

			err = limiter.Do(ctx, "item1", func() {
				Fail("should not execute")
			})

			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError(ContainSubstring("storage failed")))
		})
	})

	Describe("Test", func() {
		It("Should work", func() {
			conf := &jsrate.LimiterConfig{
				Window: 5 * time.Second,
				Limit:  10,
			}

			limiter, err := jsrate.NewLimiter(js, "test-context", conf)
			Expect(err).ToNot(HaveOccurred())

			for ctr := 1; ctr <= 5000; ctr++ {
				err := limiter.Do(context.Background(), "item1", func() {
					fmt.Printf("Request %d\n", ctr)
				})
				if err != nil {
					fmt.Printf("Request %d: %v\n", ctr, err)
				}
				time.Sleep(100 * time.Millisecond)
			}
		})
	})
})
