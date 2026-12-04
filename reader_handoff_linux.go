package netpoll

import (
	"os"
	"strconv"
)

const autoStandbyReaders = -1

var standbyReaders = parseStandbyReaders(os.Getenv("NETPOLL_HANDOFF_READERS"))

func parseStandbyReaders(value string) int {
	if value == "" || value == "auto" {
		return autoStandbyReaders
	}
	n, _ := strconv.Atoi(value)
	if n < 1 || n > 8 {
		return 0
	}
	return n
}

// Exactly one goroutine owns the descriptor, barriers and operator cache.
// Sending on turn transfers that ownership before the sender enters user code.
type readerHandoff struct {
	turn chan struct{}
	done chan struct{}
	err  error
	auto *adaptiveReaders
}

func (p *defaultPoll) enableReaderHandoff(op *FDOperator, c *connection) {
	if standbyReaders == 0 && lightFrameHandoff == nil {
		return
	}
	c.frames.stageOnPoller = true
	// Only this connection's polling loop invokes InputAck, including readall.
	op.InputAck = func(n int) error { return c.inputAckFor(n, &p.staged) }
}

func (p *defaultPoll) serveWithHandoff() error {
	var auto *adaptiveReaders
	if standbyReaders == autoStandbyReaders {
		if diagEnabled {
			auto = new(adaptiveReaders)
			diagnosticReaderPollers.Store(auto, p.fd)
			defer diagnosticReaderPollers.Delete(auto)
		}
		// Pollers serving other listeners or only light frames need neither
		// handoff channels nor a controller until the first worker candidate.
		if closed, err := p.readEvents(nil, true); closed {
			return err
		}
		if auto == nil {
			auto = new(adaptiveReaders)
		}
		auto.retire = make(chan struct{}, maxAutoReaders)
	}
	h := &readerHandoff{turn: make(chan struct{}), done: make(chan struct{}), auto: auto}
	if auto != nil {
		go h.run(p, true)
		h.controlReaders(p)
		return h.err
	}
	for i := 0; i < standbyReaders; i++ {
		go h.run(p, false)
	}
	// Wait must be able to return even when a prior owner is still in user code.
	go h.run(p, true)
	<-h.done
	return h.err
}

func (h *readerHandoff) run(p *defaultPoll, owner bool) {
	for {
		if !owner {
			if h.auto != nil {
				if !h.awaitAdaptiveTurn() {
					return
				}
			} else {
				select {
				case <-h.done:
					return
				case <-h.turn:
				}
			}
		}
		closed, err := p.readEvents(h, false)
		if closed {
			h.err = err
			close(h.done)
			return
		}
		owner = false
	}
}
