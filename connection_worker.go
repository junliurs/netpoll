//go:build !windows

package netpoll

import (
	"os"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/cloudwego/netpoll/internal/runner"
)

var connectionWorkerPort = listenerPort("NETPOLL_CONN_WORKER_PORT")
var workerMinSetting = os.Getenv("NETPOLL_CONN_WORKER_MIN_DISPATCHES")
var connectionWorkerMinDispatches = func() uint8 {
	n, err := strconv.ParseUint(workerMinSetting, 10, 8)
	if err != nil {
		return 0
	}
	return uint8(n)
}()

// Limit the number of parked worker stacks for this process. Excess
// connections use the existing runner for their entire lifetime.
const maxConnectionWorkers = 1024

var liveConnectionWorkers atomic.Int32
var connWorkerDiagnostics struct{ plans, submitted, excess atomic.Uint64 }

type connectionWork struct {
	connect OnConnect
	request OnRequest
}

type connectionWorker struct {
	once sync.Once
	jobs chan connectionWork
}

func (c *connection) prepareConnectionWorker(opts *options) {
	if opts.adaptiveTTHeader && workerMinSetting == "" {
		c.dispatchesToWorker = 9
		return
	}
	if connectionWorkerMinDispatches != 0 {
		c.dispatchesToWorker = connectionWorkerMinDispatches
		return
	}
	c.reserveConnectionWorker()
}

func (c *connection) countConnectionDispatch() {
	if c.dispatchesToWorker == 0 {
		return
	}
	c.dispatchesToWorker--
	if c.dispatchesToWorker == 0 {
		c.reserveConnectionWorker()
	}
}

func (c *connection) reserveConnectionWorker() {
	if liveConnectionWorkers.Add(1) > maxConnectionWorkers {
		liveConnectionWorkers.Add(-1)
		if diagEnabled {
			connWorkerDiagnostics.excess.Add(1)
		}
		return
	}
	c.worker = &connectionWorker{jobs: make(chan connectionWork, 1)}
	if diagEnabled {
		connWorkerDiagnostics.plans.Add(1)
	}
}

// Processing ownership permits only one submitted job before the current job
// releases its lock. A single buffered slot covers the release/return race.
func (w *connectionWorker) submit(c *connection, job connectionWork) {
	w.once.Do(func() {
		go func() {
			for work := range w.jobs {
				c.runWorkerTask(work)
			}
		}()
	})
	if diagEnabled {
		connWorkerDiagnostics.submitted.Add(1)
		select {
		case w.jobs <- job:
			return
		default:
			diagSubmitWouldBlock.Add(1)
		}
	}
	w.jobs <- job
}

func (c *connection) runWorkerTask(work connectionWork) {
	ctx := c.ctx
	if diagEnabled {
		frameDiagnostics.workerStart.Add(1)
		defer frameDiagnostics.workerDone.Add(1)
	}
	defer func() {
		if v := recover(); v != nil {
			// processTask closed the connection. Let the configured runner
			// deliver this exceptional path to its registered panic hook.
			runner.RunTask(ctx, func() { panic(v) })
		}
	}()
	c.processTask(work.connect, work.request)
}
