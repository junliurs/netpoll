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
		name   string
		start  time.Time
		inline bool
	}{
		{"time available", time.Now().Add(time.Hour), true},
		{"expired budget", time.Now().Add(-time.Second), false},
		{"heavy handoff or shutdown", time.Time{}, false},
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
			batch.stagedRequest.serveLight()
			batch.stagedRequest = stagedRequest{}
			batch.drainLight(tc.start)
			for _, job := range batch.light {
				if job.conn != nil || job.request != nil {
					t.Fatal("poller retained a dispatched connection")
				}
			}
			if batch.count != 0 || len(appended.worker.jobs) != 1 || (len(light.worker.jobs) == 0) != tc.inline || (len(last.worker.jobs) == 0) != tc.inline {
				t.Fatalf("unexpected routes: %d held, queued %d/%d/%d", batch.count, len(appended.worker.jobs), len(light.worker.jobs), len(last.worker.jobs))
			}
			for _, c := range []*connection{first, heavy, appended, light, last, overflow} {
				if len(c.worker.jobs) > 0 {
					c.runWorkerTask(<-c.worker.jobs)
				}
				if !c.isUnlock(processing) {
					t.Fatal("connection still owns processing")
				}
			}
			want := []uint32{1, 2, 3, 7, 4, 5, 6}
			if tc.inline {
				want = []uint32{1, 4, 5, 2, 3, 7, 6}
			}
			if !reflect.DeepEqual(seen, want) {
				t.Fatalf("dispatch order %v, want %v", seen, want)
			}
		})
	}
}
