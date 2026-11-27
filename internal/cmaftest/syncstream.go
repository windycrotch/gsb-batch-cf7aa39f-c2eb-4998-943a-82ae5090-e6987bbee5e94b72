/*
Copyright 2022-2025 The nagare media authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cmaftest

import (
	"context"
	"sync"

	"github.com/nagare-media/ingest/pkg/event"
)

// SyncStream is an event.Stream that fans events out to every subscriber synchronously inside Pub. Tests use it
// instead of the production asynchronous channelStream to make multi-goroutine upload scenarios deterministic: an
// event is fully delivered to all subscribers before Pub returns, so no event can be reordered or missed because a
// dispatch goroutine was scheduled late.
type SyncStream struct {
	mu   sync.RWMutex
	subs []chan event.Event
}

// NewSyncStream creates an empty synchronous event stream.
func NewSyncStream() *SyncStream {
	return &SyncStream{}
}

func (s *SyncStream) Start(context.Context) {}

func (s *SyncStream) Pub(e event.Event) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, ch := range s.subs {
		ch <- e
	}
}

func (s *SyncStream) Sub() <-chan event.Event { return s.SubBuf(event.DefaultBufferLen) }

func (s *SyncStream) SubBuf(n int) <-chan event.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch := make(chan event.Event, n)
	s.subs = append(s.subs, ch)
	return ch
}

func (s *SyncStream) Desub(ch <-chan event.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, sub := range s.subs {
		if sub == ch {
			s.subs = append(s.subs[:i], s.subs[i+1:]...)
			close(sub)
			return
		}
	}
}

// SubscriberCount reports how many subscribers are currently registered.
func (s *SyncStream) SubscriberCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.subs)
}
