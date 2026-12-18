// Copyright 2026 ByteDance
//
// Netpoll environment switches. Every NETPOLL_* read goes through this file
// so defaults and parsing stay in one place.

package netpoll

import (
	"os"
	"strconv"
)

const (
	envDiag              = "NETPOLL_DIAG"
	envInlineComplete    = "NETPOLL_INLINE_COMPLETE"
	envFrameWantCache    = "NETPOLL_FRAME_WANT_CACHE"
	envPhaseSampleEvery  = "NETPOLL_PHASE_SAMPLE_EVERY"
	envPollerNum         = "NETPOLL_POLLER_NUM"
	envBatchFlush        = "NETPOLL_BATCH_FLUSH"
	envRXRecyclePort     = "NETPOLL_RX_RECYCLE_PORT"
	envScalarRead        = "NETPOLL_SCALAR_READ"
	envScalarSend        = "NETPOLL_SCALAR_SEND"
	envIODiagPort        = "NETPOLL_IO_DIAG_PORT"
	envAccept4Port       = "NETPOLL_ACCEPT4_PORT"
	envDelayedACKPort    = "NETPOLL_DELAYED_ACK_PORT"
	envTTHeaderFramePort = "NETPOLL_TTHEADER_FRAME_PORT"
	envConnWorkerPort    = "NETPOLL_CONN_WORKER_PORT"
	envConnWorkerMin     = "NETPOLL_CONN_WORKER_MIN_DISPATCHES"
	envHandoffReaders    = "NETPOLL_HANDOFF_READERS"
)

func envString(name string) string { return os.Getenv(name) }

func envBool(name string) bool {
	switch os.Getenv(name) {
	case "1", "true", "TRUE", "on", "yes":
		return true
	default:
		return false
	}
}

func envInt(name string, fallback int) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return n
}

func envUint64(name string, fallback uint64) uint64 {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	n, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return fallback
	}
	return n
}

// listenerPort parses a listener-port selector. An omitted port follows the
// server option, an explicit zero disables the feature, and a positive port
// selects it.
func listenerPort(name string) int {
	value := envString(name)
	if value == "" {
		return useTTHeaderListener
	}
	port, err := strconv.Atoi(value)
	if err != nil || port < 1 || port > 65535 {
		return 0
	}
	return port
}
