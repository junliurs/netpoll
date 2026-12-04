package netpoll

import (
	"bytes"
	"context"
	"encoding/binary"
	"reflect"
	"testing"
	"time"
)

func TestLightFrameEnvelope(t *testing.T) {
	for _, tc := range []struct {
		name   string
		method string
		split  int
		at     int
		want   bool
	}{
		{"binary call", "GetImpr", 0, -1, true},
		{"header in another node", "GetImpr", 30, -1, true},
		{"different body method", "AddImpr", 0, -1, false},
		{"split TTHeader prefix", "GetImpr", 12, -1, false},
		{"split message prefix", "GetImpr", 43, -1, false},
		{"frame size", "GetImpr", 0, 2, false},
		{"flags", "GetImpr", 0, 6, false},
		{"protocol", "GetImpr", 0, 14, false},
		{"transformed", "GetImpr", 0, 15, false},
		{"inner size", "GetImpr", 0, 32, false},
		{"non-call", "GetImpr", 0, 37, false},
		{"sequence mismatch", "GetImpr", 0, 52, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testLightMethodFrame(123, tc.method)
			if tc.at >= 0 {
				b[tc.at] ^= 0x80
			}
			buf := NewLinkBuffer()
			defer buf.Close()
			parts := [][]byte{b}
			if tc.split > 0 {
				parts = [][]byte{b[:tc.split], b[tc.split:]}
			}
			for _, part := range parts {
				p := NewLinkBuffer()
				p.WriteBinary(part)
				buf.Append(p)
			}
			buf.Flush()
			policy := lightFramePolicy{"GetImpr", len(b)}
			if got := policy.matches(buf); got != tc.want {
				t.Fatalf("admission %v, want %v", got, tc.want)
			}
			policy.maxFrameBytes--
			if policy.matches(buf) {
				t.Fatal("over-size frame admitted")
			}
			data, err := buf.Next(len(b))
			if err != nil || !bytes.Equal(data, b) {
				t.Fatal("eligibility probe consumed or altered the frame")
			}
		})
	}
}

func TestLightBatchDispatch(t *testing.T) {
	policy := lightFrameHandoff
	defer func() { lightFrameHandoff = policy }()
	SetLightFrameHandoff("GetImpr", 8<<10)
	for _, tc := range []struct {
		name    string
		serving bool
	}{
		{"serving", true},
		{"shutdown", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var batch stagedBatch
			var seen []uint32
			request := func(_ context.Context, c Connection) error {
				b, err := c.Reader().Next(256)
				if err != nil {
					t.Fatal(err)
				}
				seen = append(seen, binary.BigEndian.Uint32(b[8:]))
				return c.Reader().Release()
			}
			stage := func(id uint32, method string) *connection {
				c := &connection{
					inputBuffer: NewLinkBuffer(), batchWrites: true,
					operator: new(FDOperator),
					frames:   &frameAdmission{inlineComplete: true, stageOnPoller: true},
					worker:   &connectionWorker{jobs: make(chan connectionWork, 1)},
				}
				t.Cleanup(func() { c.inputBuffer.Close() })
				// Hold worker submissions until the test explicitly runs them.
				c.worker.once.Do(func() {})
				c.inputBuffer.WriteBinary(testLightMethodFrame(id, method))
				c.inputBuffer.Flush()
				if !c.onProcessWithStage(nil, request, &batch) {
					t.Fatalf("failed to claim connection %d", id)
				}
				return c
			}
			first := stage(1, "GetImpr")
			heavy := stage(2, "AddImpr")
			appended := stage(3, "GetImpr")
			light := stage(4, "GetImpr")
			last := stage(5, "GetImpr")
			overflow := stage(6, "GetImpr")
			if batch.conn != first || batch.count != len(batch.light) || len(heavy.worker.jobs) != 1 || len(overflow.worker.jobs) != 1 {
				t.Fatalf("unexpected reservations: %d extra, heavy %d, overflow %d", batch.count, len(heavy.worker.jobs), len(overflow.worker.jobs))
			}
			// Simulate readall on HUP adding one more frame after admission.
			appended.inputBuffer.WriteBinary(testLightMethodFrame(7, "GetImpr"))
			appended.inputBuffer.Flush()
			// A first callback could depend on any of the held requests. All
			// of them must be independently runnable before it is invoked.
			batch.drainLight(tc.serving)
			first.submitLocked(connectionWork{request: batch.request, light: true})
			batch.stagedRequest = stagedRequest{}
			for _, job := range batch.light {
				if job.conn != nil || job.request != nil {
					t.Fatal("poller retained a dispatched connection")
				}
			}
			if batch.count != 0 || len(seen) != 0 {
				t.Fatalf("held %d requests, executed %v on the reader", batch.count, seen)
			}
			for _, c := range []*connection{first, heavy, appended, light, last, overflow} {
				if len(c.worker.jobs) != 1 {
					t.Fatal("connection was not independently dispatched")
				}
				work := <-c.worker.jobs
				wantLight := c == first || (tc.serving && (c == light || c == last))
				if work.light != wantLight {
					t.Fatalf("single-frame work %t, want %t", work.light, wantLight)
				}
				c.runWorkerTask(work)
				if !c.isUnlock(processing) {
					t.Fatal("connection still owns processing")
				}
			}
			want := []uint32{1, 2, 3, 7, 4, 5, 6}
			if !reflect.DeepEqual(seen, want) {
				t.Fatalf("dispatch order %v, want %v", seen, want)
			}
		})
	}
}

// Completing between the batch deadline and the watchdog must train the
// dispatch policy too. Set the deadline directly to avoid timer scheduling.
func TestLightCallbackBudget(t *testing.T) {
	var p defaultPoll
	g := lightReaderGuard{}
	for _, tc := range []struct {
		until time.Duration
		skip  int
	}{
		{time.Hour, 0}, {-time.Hour, 0}, {-time.Hour, 0}, {time.Hour, 0},
		{-time.Hour, 0}, {-time.Hour, 0}, {-time.Hour, 0}, {-time.Hour, 16},
		{-time.Hour, 64}, {time.Hour, 0},
	} {
		g.deadline = time.Now().Add(tc.until)
		c := &connection{inputBuffer: NewLinkBuffer(), operator: new(FDOperator)}
		c.lock(processing)
		c.inputBuffer.WriteBinary([]byte{1})
		c.inputBuffer.Flush()
		job := stagedRequest{c, func(_ context.Context, conn Connection) error {
			conn.Reader().Skip(1)
			return conn.Reader().Release()
		}}
		if g.serve(&p, job) || !c.isUnlock(processing) || g.backoff != tc.skip || g.skip != tc.skip {
			t.Fatalf("after callback with deadline offset %v: skip=%d backoff=%d", tc.until, g.skip, g.backoff)
		}
		c.inputBuffer.Close()
		for i := 0; i < tc.skip; i++ {
			if g.begin(nil, nil) {
				t.Fatal("unexpected direct callback during backoff")
			}
		}
	}
}

// The first callback waits for a peer from the same epoll batch. Both
// processing locks have already been acquired when the direct path starts.
func TestLightBatchTakeoverReleasesSibling(t *testing.T) {
	old := lightFrameHandoff
	defer func() { lightFrameHandoff = old }()
	SetLightFrameHandoff("GetImpr", 8<<10)
	fd, err := openPoll()
	if err != nil {
		t.Fatal(err)
	}
	p := fd.(*defaultPoll)
	p.Reset(128, barriercap)
	h := &readerHandoff{turn: make(chan struct{}), done: make(chan struct{})}
	// An idle poller must stop its watchdog clock and still be able to
	// transfer the very first blocked callback when traffic resumes.
	h.light.wake = make(chan struct{}, 1)
	go h.light.watch(p, h)
	limit := time.Now().Add(time.Second)
	for !h.light.sleeping.Load() {
		if time.Now().After(limit) {
			t.Fatal("idle light-frame watchdog did not park")
		}
		time.Sleep(time.Millisecond)
	}
	sibling := make(chan struct{})
	stage := func(id uint32, fn func()) *connection {
		c := &connection{onEvent: onEvent{ctx: context.Background()}, inputBuffer: NewLinkBuffer(), operator: new(FDOperator),
			batchWrites: true, frames: &frameAdmission{inlineComplete: true, stageOnPoller: true}}
		c.inputBuffer.WriteBinary(testLightMethodFrame(id, "GetImpr"))
		c.inputBuffer.Flush()
		c.onProcessWithStage(nil, func(_ context.Context, conn Connection) error {
			conn.Reader().Skip(256)
			conn.Reader().Release()
			fn()
			return nil
		}, &p.staged)
		return c
	}
	first := stage(1, func() {
		select {
		case <-sibling:
		case <-time.After(2 * time.Second):
			t.Error("another staged light frame could not run")
		}
	})
	stage(2, func() { close(sibling) })
	job := p.staged.stagedRequest
	p.staged.stagedRequest = stagedRequest{}
	if !h.light.begin(p, h) || !h.light.serve(p, job) || !first.isUnlock(processing) {
		t.Fatal("stalled owner did not retire after takeover")
	}
	if err = p.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.done:
	case <-time.After(time.Second):
		t.Fatal("replacement reader did not close")
	}
}
