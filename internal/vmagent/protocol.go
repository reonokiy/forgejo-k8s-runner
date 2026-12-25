package vmagent

import (
	"encoding/binary"
	"fmt"
	"io"
	"time"
)

const (
	PathLeaseRenew = "/v1/lease/renew"
	PathEnv        = "/v1/env"
	PathExec       = "/v1/exec"
	PathCopyIn     = "/v1/copy-in"
	PathCopyOut    = "/v1/copy-out"
	PathShutdown   = "/v1/shutdown"
)

// Exec stream frame types: [1 byte type][4 bytes uint32 big-endian length][payload].
const (
	FrameStdout byte = 1
	FrameStderr byte = 2
	FrameExit   byte = 3
	FrameError  byte = 4

	maxFrameSize = 4 * 1024 * 1024
)

// LeaseRenewRequest extends the VM agent's watchdog lease.
type LeaseRenewRequest struct {
	TTLSeconds int64 `json:"ttl_seconds"`
}

// LeaseRenewResponse acknowledges a lease renewal and reports remaining hard lifetime.
type LeaseRenewResponse struct {
	ExpiresAt          time.Time `json:"expires_at"`
	HardDeadline       time.Time `json:"hard_deadline"`
	RemainingHardSecs  int64     `json:"remaining_hard_seconds"`
	WatchdogNotified   bool      `json:"watchdog_notified"`
}

// EnvResponse reports the VM's OS, architecture, and base environment variables.
type EnvResponse struct {
	OS   string            `json:"os"`
	Arch string            `json:"arch"`
	Env  map[string]string `json:"env"`
}

// ExecRequest describes a command to run directly on the VM.
type ExecRequest struct {
	Command []string          `json:"command"`
	Env     map[string]string `json:"env,omitempty"`
	Workdir string            `json:"workdir,omitempty"`
	User    string            `json:"user,omitempty"`
}

// ShutdownRequest asks the agent to cleanly terminate and power off the VM.
type ShutdownRequest struct {
	Reason string `json:"reason,omitempty"`
}

// WriteFrame writes a single framed message to w.
func WriteFrame(w io.Writer, frameType byte, payload []byte) error {
	if len(payload) > maxFrameSize {
		return fmt.Errorf("frame payload too large: %d > %d", len(payload), maxFrameSize)
	}
	var hdr [5]byte
	hdr[0] = frameType
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

// WriteExitFrame writes a FrameExit containing a 4-byte big-endian int32 exit code.
func WriteExitFrame(w io.Writer, exitCode int32) error {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], uint32(exitCode))
	return WriteFrame(w, FrameExit, buf[:])
}

// ReadFrame reads a single framed message from r.
func ReadFrame(r io.Reader) (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	length := binary.BigEndian.Uint32(hdr[1:5])
	if length > maxFrameSize {
		return 0, nil, fmt.Errorf("frame length %d exceeds max %d", length, maxFrameSize)
	}
	var payload []byte
	if length > 0 {
		payload = make([]byte, length)
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], payload, nil
}
