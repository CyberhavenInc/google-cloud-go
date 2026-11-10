// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pubsub

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

// ReceiveMany acts in the same way as Subscriber.Receive with the differences that
// messages are passed to the provided handler as they are received from PubSub server
// without goining through the ReceiveScheduler and client-side flow controller is disabled.
//
// It assumes that messages for the same ordering key will only be received by a single
// StreamingPull stream/iterator and each StreamingPullResponse contains the messages
// already ordered with both enforced by the PubSub server.
//
// NOTE(bogdan-rx-ch): This is a Cyberhaven experimental mod of the standard Subscriber.Receive
// method. More details in DDR-37418.
func (s *Subscriber) ReceiveMany(ctx context.Context, f func(context.Context, []*Message)) error {
	s.mu.Lock()
	if s.receiveActive {
		s.mu.Unlock()
		return errReceiveInProgress
	}
	s.receiveActive = true
	s.mu.Unlock()
	defer func() { s.mu.Lock(); s.receiveActive = false; s.mu.Unlock() }()

	// TODO(hongalex): move settings check to a helper function to make it more testable
	maxCount := s.ReceiveSettings.MaxOutstandingMessages
	if maxCount == 0 {
		maxCount = DefaultReceiveSettings.MaxOutstandingMessages
	}
	maxBytes := s.ReceiveSettings.MaxOutstandingBytes
	if maxBytes == 0 {
		maxBytes = DefaultReceiveSettings.MaxOutstandingBytes
	}
	maxExt := s.ReceiveSettings.MaxExtension
	if maxExt == 0 {
		maxExt = DefaultReceiveSettings.MaxExtension
	} else if maxExt < 0 {
		// If MaxExtension is negative, disable automatic extension.
		maxExt = 0
	}
	maxExtPeriod := s.ReceiveSettings.MaxDurationPerAckExtension
	if maxExtPeriod < 0 {
		maxExtPeriod = DefaultReceiveSettings.MaxDurationPerAckExtension
	}
	minExtPeriod := s.ReceiveSettings.MinDurationPerAckExtension
	if minExtPeriod < 0 {
		minExtPeriod = DefaultReceiveSettings.MinDurationPerAckExtension
	}
	var shutdownOpts ShutdownOptions
	if s.ReceiveSettings.ShutdownOptions != nil {
		shutdownOpts = *s.ReceiveSettings.ShutdownOptions
	} else {
		// We can't store these in DefaultReceiveSettings because
		// ShutdownOptions is a pointer, and editing one client's
		/// ReceiveSettings will update the underlying ShutdownOptions value.
		shutdownOpts = ShutdownOptions{
			Behavior: ShutdownBehaviorWaitForProcessing,
			Timeout:  -1,
		}
	}

	var numGoroutines int
	switch {
	case s.ReceiveSettings.NumGoroutines >= 1:
		numGoroutines = s.ReceiveSettings.NumGoroutines
	default:
		numGoroutines = DefaultReceiveSettings.NumGoroutines
	}
	// TODO(jba): add tests that verify that ReceiveSettings are correctly processed.
	po := &pullOptions{
		maxExtension:           maxExt,
		maxExtensionPeriod:     maxExtPeriod,
		minExtensionPeriod:     minExtPeriod,
		maxPrefetch:            trunc32(int64(maxCount)),
		maxOutstandingMessages: maxCount,
		maxOutstandingBytes:    maxBytes,
		clientID:               s.clientID,
	}

	// Wait for all goroutines started by Receive to return, so instead of an
	// obscure goroutine leak we have an obvious blocked call to Receive.
	group, gctx := errgroup.WithContext(ctx)

	type closeablePair struct {
		wg   *sync.WaitGroup
		iter *messageIterator
	}

	var pairs []closeablePair

	// Cancel a sub-context which, when we finish a single receiver, will kick
	// off the context-aware callbacks and the goroutine below (which stops
	// all receivers, iterators, and the scheduler).
	ctx2, cancel2 := context.WithCancel(gctx)
	defer cancel2()

	// This context is for forcefully shutting down the application if ShutdownTimeout
	// is exceeded.
	shutdownKillCtx, shutdownKillCancel := context.WithCancel(context.Background())

	for i := 0; i < numGoroutines; i++ {
		// The iterator does not use the context passed to Receive. If it did,
		// canceling that context would immediately stop the iterator without
		// waiting for unacked messages.
		iter := newMessageIterator(s.c.SubscriptionAdminClient, s.name, po)
		iter.enableTracing = s.enableTracing

		// We cannot use errgroup from Receive here. Receive might already be
		// calling group.Wait, and group.Wait cannot be called concurrently with
		// group.Go. We give each receive() its own WaitGroup instead.
		//
		// Since wg.Add is only called from the main goroutine, wg.Wait is
		// guaranteed to be called after all Adds.
		var wg sync.WaitGroup
		wg.Add(1)
		pairs = append(pairs, closeablePair{wg: &wg, iter: iter})

		group.Go(func() error {
			defer wg.Wait()
			defer cancel2()
			for {
				// If the context is done, don't pull more messages.
				select {
				case <-ctx.Done():
					return nil
				default:
				}

				// This is used to communicate the result of iter.receive.
				msgChan := make(chan []*Message)
				errChan := make(chan error)
				go func() {
					// Make message pulling dependent on iterator for context cancellation.
					// If the context is cancelled while pulling messages, stop reading from stream early.
					select {
					case <-ctx.Done():
						msgChan <- nil
						return
					default:
					}

					msgs, err := iter.receive()
					if errors.Is(err, io.EOF) {
						errChan <- nil
						return
					}
					if err != nil {
						errChan <- err
						return
					}
					msgChan <- msgs
				}()

				var msgs []*Message
				select {
				case err := <-errChan:
					return err
				case msgs = <-msgChan:
					if len(msgs) == 0 {
						continue
					}
				}

				// If context is done and messages have been pulled,
				// nack them.
				select {
				case <-ctx.Done():
					for _, m := range msgs {
						m.Nack()
					}
					return nil
				default:
				}

				cbDone := make(chan struct{})
				go func() {
					defer close(cbDone)
					f(ctx2, msgs)
				}()

				// wait for processing to complete before iterating back to iter.receive() above
				select {
				case <-cbDone:
					// Callback finished gracefully.
				case <-shutdownKillCtx.Done():
					// Shutdown timeout exceeded, stop waiting for callback.
				}
			}
		})
	}

	go func() {
		// Detected cancellation (either user initiated or permanent error).
		<-ctx2.Done()

		// Once shutdown is initiated, start the timer for forceful shutdown.
		if shutdownOpts.Timeout == 0 {
			// Stop all the pullstreams as the first thing we do to prevent new messages.
			for _, p := range pairs {
				p.iter.ps.cancel()
			}
			shutdownKillCancel() // Immediate forceful shutdown.
		} else if shutdownOpts.Timeout > 0 {
			// Stop all the pullstreams as the first thing we do to prevent new messages.
			for _, p := range pairs {
				p.iter.ps.cancel()
			}
			time.AfterFunc(shutdownOpts.Timeout, shutdownKillCancel)
			if shutdownOpts.Behavior == ShutdownBehaviorNackImmediately {
				for _, p := range pairs {
					p.iter.nackInventory(shutdownKillCtx)
				}
			}
		}

		if shutdownOpts.Timeout >= 0 { // Timed shutdown
			go func() {
				for _, p := range pairs {
					// Since we aren't looking for graceful timeout, call
					// each iterator.stop asynchronously.
					go func() {
						p.iter.stop()
					}()
					p.wg.Done()
				}
			}()
		} else { // Graceful shutdown
			for _, p := range pairs {
				p.iter.stop()
				p.wg.Done()
			}
		}
	}()

	return group.Wait()
}
