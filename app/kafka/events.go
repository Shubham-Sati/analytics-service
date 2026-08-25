package kafka

import (
	"sync"
	"sync/atomic"
)

var (
	// eventChan = make(chan interface{}, 1000)

	stopWorker     = make(chan struct{})
	workerShutdown sync.Once
	workerStarted  atomic.Bool
	workerWG       sync.WaitGroup
	// producerClosed atomic.Bool
)

// ShutdownKafkaWorker waits until the async queue is drained and the sync producer is closed.
// Safe to call if StartKafkaWorker was never started (no-op).
func ShutdownKafkaWorker() {
	workerShutdown.Do(func() {
		if !workerStarted.Load() {
			return
		}
		close(stopWorker)
		workerWG.Wait()
	})
}
