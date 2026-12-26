package vmagent

import (
	"archive/tar"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestWatchdogExpiresWithoutRenewal(t *testing.T) {
	var expiredReason atomic.Value
	expiredCh := make(chan struct{}, 1)

	wd := NewWatchdog(WatchdogOptions{
		BootstrapGrace: 1200 * time.Millisecond,
		MaxLifetime:    10 * time.Second,
		OnExpire: func(reason string) {
			expiredReason.Store(reason)
			select {
			case expiredCh <- struct{}{}:
			default:
			}
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go wd.Run(ctx)

	select {
	case <-expiredCh:
		got, _ := expiredReason.Load().(string)
		if !strings.Contains(got, "lease") {
			t.Fatalf("unexpected expire reason %q", got)
		}
	case <-time.After(4 * time.Second):
		t.Fatalf("watchdog did not expire when lease was not renewed (%s)", wd.FormatStatus())
	}
}

func TestWatchdogStaysAliveWithRenewalUntilHardDeadline(t *testing.T) {
	var expiredReason atomic.Value
	expiredCh := make(chan struct{}, 1)

	wd := NewWatchdog(WatchdogOptions{
		BootstrapGrace: 1500 * time.Millisecond,
		MaxLifetime:    2500 * time.Millisecond,
		OnExpire: func(reason string) {
			expiredReason.Store(reason)
			select {
			case expiredCh <- struct{}{}:
			default:
			}
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go wd.Run(ctx)

	// Renew repeatedly with a 10s TTL; hard deadline (2.5s) must still terminate it.
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		for range 8 {
			_, err := wd.Renew(10 * time.Second)
			if err != nil {
				return
			}
			time.Sleep(400 * time.Millisecond)
		}
	}()

	select {
	case <-expiredCh:
		got, _ := expiredReason.Load().(string)
		if !strings.Contains(got, "max_lifetime") {
			t.Fatalf("expected hard max_lifetime expiration, got %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("watchdog did not enforce hard max_lifetime (%s)", wd.FormatStatus())
	}
	<-renewDone
}

func TestReverseMTLSTunnelExecAndCopy(t *testing.T) {
	ca, err := NewCA()
	if err != nil {
		t.Fatalf("NewCA: %v", err)
	}
	hub, err := NewHub("127.0.0.1:0", ca, []string{"127.0.0.1"}, nil)
	if err != nil {
		t.Fatalf("NewHub: %v", err)
	}
	defer hub.Close()

	envID := "env-test-01"
	hub.Register(envID)
	defer hub.Unregister(envID)

	bundle, err := ca.IssueAgentCert(envID, time.Hour, "127.0.0.1")
	if err != nil {
		t.Fatalf("IssueAgentCert: %v", err)
	}
	clientTLS, err := ClientTLSConfig(bundle.CACertPEM, bundle.CertPEM, bundle.KeyPEM, "127.0.0.1")
	if err != nil {
		t.Fatalf("ClientTLSConfig: %v", err)
	}

	agentCtx, agentCancel := context.WithCancel(context.Background())
	defer agentCancel()

	shutdownCh := make(chan string, 1)
	wd := NewWatchdog(WatchdogOptions{
		BootstrapGrace: 30 * time.Second,
		MaxLifetime:    5 * time.Minute,
		OnExpire: func(reason string) {
			shutdownCh <- reason
			agentCancel()
		},
	})
	agent := NewAgent(wd, nil)

	go func() {
		_ = DialAndServe(agentCtx, hub.Addr().String(), clientTLS, agent)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := hub.Wait(ctx, envID)
	if err != nil {
		t.Fatalf("hub.Wait: %v", err)
	}
	defer client.Close()

	// Renew lease
	leaseResp, err := client.RenewLease(ctx, 60*time.Second)
	if err != nil {
		t.Fatalf("RenewLease: %v", err)
	}
	if leaseResp.RemainingHardSecs <= 0 {
		t.Fatalf("expected positive remaining hard seconds, got %d", leaseResp.RemainingHardSecs)
	}

	// GetEnv
	envResp, err := client.GetEnv(ctx)
	if err != nil {
		t.Fatalf("GetEnv: %v", err)
	}
	if envResp.OS == "" || envResp.Arch == "" {
		t.Fatalf("expected non-empty OS/Arch, got %+v", envResp)
	}

	// CopyIn -> Exec -> CopyOut
	tmpDir := t.TempDir()
	var tarBuf bytes.Buffer
	tw := tar.NewWriter(&tarBuf)
	content := []byte("hello from forgejo-aws-runner\n")
	if err := tw.WriteHeader(&tar.Header{
		Name: "hello.txt",
		Mode: 0o644,
		Size: int64(len(content)),
	}); err != nil {
		t.Fatalf("tar WriteHeader: %v", err)
	}
	if _, err := tw.Write(content); err != nil {
		t.Fatalf("tar Write: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar Close: %v", err)
	}

	if err := client.CopyIn(ctx, tmpDir, &tarBuf); err != nil {
		t.Fatalf("CopyIn: %v", err)
	}

	var stdout, stderr bytes.Buffer
	code, err := client.Exec(ctx, ExecRequest{
		Command: []string{"/bin/sh", "-c", "cat hello.txt && echo $FOO && echo err-line >&2"},
		Env:     map[string]string{"FOO": "bar"},
		Workdir: tmpDir,
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr=%q)", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "hello from forgejo-aws-runner") || !strings.Contains(stdout.String(), "bar") {
		t.Fatalf("unexpected stdout: %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "err-line") {
		t.Fatalf("unexpected stderr: %q", stderr.String())
	}

	// Relative workdir resolves against GITHUB_WORKSPACE
	subDir := filepath.Join(tmpDir, "web")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatalf("MkdirAll subDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(subDir, "marker.txt"), []byte("in-web\n"), 0o644); err != nil {
		t.Fatalf("WriteFile marker: %v", err)
	}
	stdout.Reset()
	stderr.Reset()
	code, err = client.Exec(ctx, ExecRequest{
		Command: []string{"/bin/sh", "-c", "cat marker.txt"},
		Env:     map[string]string{"GITHUB_WORKSPACE": tmpDir},
		Workdir: "web",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("Exec relative workdir: %v", err)
	}
	if code != 0 || strings.TrimSpace(stdout.String()) != "in-web" {
		t.Fatalf("relative workdir exec: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}

	// Non-zero exit code
	code, err = client.Exec(ctx, ExecRequest{
		Command: []string{"/bin/sh", "-c", "exit 42"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("Exec non-zero: %v", err)
	}
	if code != 42 {
		t.Fatalf("expected exit 42, got %d", code)
	}

	// CopyOut existing file
	var outTar bytes.Buffer
	found, err := client.CopyOut(ctx, filepath.Join(tmpDir, "hello.txt"), &outTar)
	if err != nil || !found {
		t.Fatalf("CopyOut existing: found=%v err=%v", found, err)
	}
	tr := tar.NewReader(&outTar)
	hdr, err := tr.Next()
	if err != nil || hdr.Name != "hello.txt" {
		t.Fatalf("unexpected tar header: hdr=%+v err=%v", hdr, err)
	}

	// CopyOut missing path
	found, err = client.CopyOut(ctx, filepath.Join(tmpDir, "does-not-exist"), &bytes.Buffer{})
	if err != nil || found {
		t.Fatalf("CopyOut missing: expected found=false err=nil, got found=%v err=%v", found, err)
	}

	// Shutdown triggers watchdog expiration
	if err := client.Shutdown(ctx, "test complete"); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	select {
	case reason := <-shutdownCh:
		if reason != "test complete" {
			t.Fatalf("unexpected shutdown reason %q", reason)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("agent did not trigger shutdown callback")
	}
}

func TestExtractTarRejectsPathTraversal(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	_ = tw.WriteHeader(&tar.Header{
		Name: "../../escape.txt",
		Mode: 0o644,
		Size: 4,
	})
	_, _ = tw.Write([]byte("evil"))
	_ = tw.Close()

	dest := t.TempDir()
	err := ExtractTar(dest, &buf)
	if err == nil {
		t.Fatalf("expected path traversal error, got nil")
	}
	if _, statErr := os.Stat(filepath.Join(dest, "..", "..", "escape.txt")); statErr == nil {
		t.Fatalf("escaped file was created")
	}
}
