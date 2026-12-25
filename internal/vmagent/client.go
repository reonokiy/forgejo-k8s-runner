package vmagent

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/hashicorp/yamux"
)

// Client sends RPC-style HTTP requests to a connected VM agent over its reverse yamux session.
type Client struct {
	session    *yamux.Session
	httpClient *http.Client
}

// NewClient creates a Client backed by an established yamux session.
func NewClient(session *yamux.Session) *Client {
	tr := &http.Transport{
		DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
			return session.Open()
		},
		DisableCompression: true,
		MaxIdleConns:       16,
		IdleConnTimeout:    60 * time.Second,
	}
	return &Client{
		session: session,
		httpClient: &http.Client{
			Transport: tr,
		},
	}
}

// Close closes the underlying yamux session.
func (c *Client) Close() error {
	if c == nil || c.session == nil {
		return nil
	}
	return c.session.Close()
}

// IsClosed reports whether the reverse tunnel has been closed.
func (c *Client) IsClosed() bool {
	return c == nil || c.session == nil || c.session.IsClosed()
}

// RenewLease extends the agent's watchdog lease by ttl.
func (c *Client) RenewLease(ctx context.Context, ttl time.Duration) (LeaseRenewResponse, error) {
	body, err := json.Marshal(LeaseRenewRequest{
		TTLSeconds: max(int64(ttl.Seconds()), 10),
	})
	if err != nil {
		return LeaseRenewResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://agent"+PathLeaseRenew, bytes.NewReader(body))
	if err != nil {
		return LeaseRenewResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return LeaseRenewResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return LeaseRenewResponse{}, fmt.Errorf("renew lease status %d: %s", resp.StatusCode, string(msg))
	}
	var out LeaseRenewResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return LeaseRenewResponse{}, err
	}
	return out, nil
}

// GetEnv retrieves the VM's OS, architecture, and base environment variables.
func (c *Client) GetEnv(ctx context.Context) (EnvResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://agent"+PathEnv, nil)
	if err != nil {
		return EnvResponse{}, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return EnvResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return EnvResponse{}, fmt.Errorf("get env status %d: %s", resp.StatusCode, string(msg))
	}
	var out EnvResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return EnvResponse{}, err
	}
	return out, nil
}

// Exec runs a command on the VM, streaming stdout and stderr to the provided writers.
// Returns (exitCode, nil) when the command exited normally (even non-zero), or (0, err) on execution failure.
func (c *Client) Exec(ctx context.Context, execReq ExecRequest, stdout, stderr io.Writer) (int32, error) {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	body, err := json.Marshal(execReq)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://agent"+PathExec, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return 0, fmt.Errorf("exec status %d: %s", resp.StatusCode, string(msg))
	}

	for {
		frameType, payload, err := ReadFrame(resp.Body)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return 0, fmt.Errorf("exec stream ended unexpectedly without exit frame")
			}
			return 0, err
		}
		switch frameType {
		case FrameStdout:
			if _, wErr := stdout.Write(payload); wErr != nil {
				return 0, wErr
			}
		case FrameStderr:
			if _, wErr := stderr.Write(payload); wErr != nil {
				return 0, wErr
			}
		case FrameExit:
			if len(payload) != 4 {
				return 0, fmt.Errorf("malformed exit frame length %d", len(payload))
			}
			return int32(binary.BigEndian.Uint32(payload)), nil
		case FrameError:
			return 0, errors.New(string(payload))
		default:
			return 0, fmt.Errorf("unknown exec frame type %d", frameType)
		}
	}
}

// CopyIn streams a tar archive into destPath on the VM.
func (c *Client) CopyIn(ctx context.Context, destPath string, tarStream io.Reader) error {
	u := "http://agent" + PathCopyIn + "?dest=" + url.QueryEscape(destPath)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, tarStream)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-tar")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("copy-in status %d: %s", resp.StatusCode, string(msg))
	}
	return nil
}

// CopyOut streams a tar archive of srcPath from the VM into tarWriter.
// Returns (false, nil) if srcPath does not exist on the VM.
func (c *Client) CopyOut(ctx context.Context, srcPath string, tarWriter io.Writer) (bool, error) {
	u := "http://agent" + PathCopyOut + "?src=" + url.QueryEscape(srcPath)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return false, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return true, fmt.Errorf("copy-out status %d: %s", resp.StatusCode, string(msg))
	}
	if _, err := io.Copy(tarWriter, resp.Body); err != nil {
		return true, err
	}
	return true, nil
}

// Shutdown asks the agent to stop renewing its watchdog and power off the VM.
func (c *Client) Shutdown(ctx context.Context, reason string) error {
	body, _ := json.Marshal(ShutdownRequest{Reason: reason})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://agent"+PathShutdown, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return nil
}
