package awsbackend

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/reonokiy/forgejo-k8s-runner/internal/vmagent"
	pluginv1alpha "github.com/reonokiy/forgejo-k8s-runner/proto/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"
)

type fakeEC2 struct {
	mu           sync.Mutex
	launched     []LaunchInput
	terminated   []string
	onLaunch     func(in LaunchInput)
}

func (f *fakeEC2) LaunchInstance(_ context.Context, in LaunchInput) (string, error) {
	f.mu.Lock()
	f.launched = append(f.launched, in)
	f.mu.Unlock()
	if f.onLaunch != nil {
		go f.onLaunch(in)
	}
	return "i-fake-" + in.EnvID, nil
}

func (f *fakeEC2) TerminateInstance(_ context.Context, instanceID string) error {
	f.mu.Lock()
	f.terminated = append(f.terminated, instanceID)
	f.mu.Unlock()
	return nil
}

func (f *fakeEC2) ReapExpired(_ context.Context, _ string, _ time.Time) ([]string, error) {
	return nil, nil
}

func TestConfigResolveAndArchInference(t *testing.T) {
	defs := NewDefaults()
	defs.DefaultAMI = "ami-default"
	defs.AMIMap = map[string]string{"ubuntu-24.04": "ami-ubuntu24"}

	cfg, err := defs.Resolve("ubuntu-24.04", map[string]string{
		"instance_type": "c7g.xlarge",
		"spot":          "true",
		"lease_ttl":     "60s",
	}, 2*time.Hour)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if cfg.AMI != "ami-ubuntu24" {
		t.Fatalf("expected ami-ubuntu24, got %q", cfg.AMI)
	}
	if cfg.Arch != "aarch64" {
		t.Fatalf("expected aarch64 for c7g.xlarge, got %q", cfg.Arch)
	}
	if !cfg.Spot {
		t.Fatalf("expected spot=true")
	}
	if cfg.MaxLifetime != 2*time.Hour {
		t.Fatalf("expected max_lifetime=2h, got %s", cfg.MaxLifetime)
	}
	if cfg.LeaseRenewInterval >= cfg.LeaseTTL/2 {
		t.Fatalf("expected lease_renew_interval < lease_ttl/2, got %s vs %s", cfg.LeaseRenewInterval, cfg.LeaseTTL)
	}
}

func TestRenderUserDataIncludesFailClosedGuards(t *testing.T) {
	ca, err := vmagent.NewCA()
	if err != nil {
		t.Fatalf("NewCA: %v", err)
	}
	certs, err := ca.IssueAgentCert("env123", time.Hour, "runner.example.com")
	if err != nil {
		t.Fatalf("IssueAgentCert: %v", err)
	}
	cfg := VMConfig{
		AMI:            "ami-123",
		InstanceType:   "t3.medium",
		AgentURL:       "https://example.com/forgejo-vm-agent",
		AgentSHA256:    "deadbeef",
		AgentBinPath:   "/usr/local/bin/forgejo-vm-agent",
		StartupTimeout: 5 * time.Minute,
		LeaseTTL:       90 * time.Second,
		MaxLifetime:    2 * time.Hour,
	}

	script := RenderUserData(UserDataInput{
		ControllerAddr: "runner.example.com:9443",
		Certs:          certs,
		Config:         cfg,
	})

	for _, want := range []string{
		"trap 'systemctl poweroff -i || poweroff -f' ERR",
		"WatchdogSec=90s",
		"FailureAction=poweroff-force",
		"Restart=no",
		"--controller=runner.example.com:9443",
		"--server-name=runner.example.com",
		"sha256sum -c -",
		"systemd-run --on-active=",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("user-data missing %q:\n%s", want, script)
		}
	}
}

func TestWindowsConfigUserDataAndCreateResponse(t *testing.T) {
	defs := NewDefaults()
	defs.DefaultAMI = "ami-win2022"
	cfg, err := defs.Resolve("", map[string]string{
		"os":           "windows",
		"agent_url":    "https://example.com/forgejo-vm-agent.exe",
		"agent_sha256": "AABBCC",
	}, 2*time.Hour)
	if err != nil {
		t.Fatalf("Resolve windows: %v", err)
	}
	if !cfg.IsWindows() || cfg.OS != "Windows" {
		t.Fatalf("expected OS=Windows, got %q", cfg.OS)
	}
	if cfg.AgentBinPath != WindowsAgentBinPath {
		t.Fatalf("expected WindowsAgentBinPath %q, got %q", WindowsAgentBinPath, cfg.AgentBinPath)
	}

	ca, err := vmagent.NewCA()
	if err != nil {
		t.Fatalf("NewCA: %v", err)
	}
	certs, err := ca.IssueAgentCert("envwin1", time.Hour, "runner.example.com")
	if err != nil {
		t.Fatalf("IssueAgentCert: %v", err)
	}
	script := RenderUserData(UserDataInput{
		ControllerAddr: "runner.example.com:9443",
		Certs:          certs,
		Config:         cfg,
	})
	for _, want := range []string{
		"<powershell>",
		"</powershell>",
		"shutdown.exe /s /t ",
		"shutdown.exe /s /t 0 /f",
		"Invoke-WebRequest",
		"Get-FileHash -Algorithm SHA256",
		"aabbcc",
		"--controller=runner.example.com:9443",
		"run-agent.ps1",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("windows user-data missing %q:\n%s", want, script)
		}
	}

	hub, err := vmagent.NewHub("127.0.0.1:0", ca, []string{"127.0.0.1"}, nil)
	if err != nil {
		t.Fatalf("NewHub: %v", err)
	}
	defer hub.Close()

	srv := New(Options{
		EC2:           &fakeEC2{},
		CA:            ca,
		Hub:           hub,
		Defaults:      defs,
		AdvertiseAddr: hub.Addr().String(),
		ControllerID:  "test-ctrl",
	})
	resp, err := srv.Create(context.Background(), &pluginv1alpha.CreateRequest{
		Name:           "win-job",
		BackendOptions: map[string]string{"os": "Windows"},
	})
	if err != nil {
		t.Fatalf("Create windows: %v", err)
	}
	if resp.GetOs() != "Windows" || !resp.GetEnvironmentCaseInsensitive() || resp.GetPathSeparator() != ";" {
		t.Fatalf("unexpected Windows CreateResponse: %+v", resp)
	}
	if resp.GetRootPath() != WindowsRootPath || resp.GetTempPath() != WindowsTempPath {
		t.Fatalf("unexpected Windows paths: root=%q temp=%q", resp.GetRootPath(), resp.GetTempPath())
	}
}

func TestServerRejectsWorkflowServices(t *testing.T) {
	ca, err := vmagent.NewCA()
	if err != nil {
		t.Fatalf("NewCA: %v", err)
	}
	hub, err := vmagent.NewHub("127.0.0.1:0", ca, []string{"127.0.0.1"}, nil)
	if err != nil {
		t.Fatalf("NewHub: %v", err)
	}
	defer hub.Close()

	defs := NewDefaults()
	defs.DefaultAMI = "ami-123"
	srv := New(Options{
		EC2:           &fakeEC2{},
		CA:            ca,
		Hub:           hub,
		Defaults:      defs,
		AdvertiseAddr: hub.Addr().String(),
		ControllerID:  "test-ctrl",
	})

	_, err = srv.Create(context.Background(), &pluginv1alpha.CreateRequest{
		Name: "job-with-svc",
		Services: []*pluginv1alpha.ServiceContainer{
			{Name: "db", Image: "postgres:16"},
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for services:, got %v", err)
	}
}

func TestServerEndToEndLifecycle(t *testing.T) {
	ca, err := vmagent.NewCA()
	if err != nil {
		t.Fatalf("NewCA: %v", err)
	}
	hub, err := vmagent.NewHub("127.0.0.1:0", ca, []string{"127.0.0.1"}, nil)
	if err != nil {
		t.Fatalf("NewHub: %v", err)
	}
	defer hub.Close()

	defs := NewDefaults()
	defs.DefaultAMI = "ami-test"
	defs.StartupTimeout = 10 * time.Second
	defs.LeaseTTL = 30 * time.Second
	defs.LeaseRenewInterval = 5 * time.Second

	var agentMu sync.Mutex
	var agentCancels []context.CancelFunc
	defer func() {
		agentMu.Lock()
		for _, c := range agentCancels {
			c()
		}
		agentMu.Unlock()
	}()

	ec2Fake := &fakeEC2{}
	srv := New(Options{
		EC2:           ec2Fake,
		CA:            ca,
		Hub:           hub,
		Defaults:      defs,
		AdvertiseAddr: hub.Addr().String(),
		ControllerID:  "test-ctrl",
	})

	// When LaunchInstance is called, spin up an in-process forgejo-vm-agent dialing back to hub.
	ec2Fake.onLaunch = func(in LaunchInput) {
		srv.mu.Lock()
		env := srv.envs[in.EnvID]
		srv.mu.Unlock()
		if env == nil {
			return
		}
		tlsCfg, err := vmagent.ClientTLSConfig(env.certs.CACertPEM, env.certs.CertPEM, env.certs.KeyPEM, env.certs.ServerName)
		if err != nil {
			return
		}
		actx, acancel := context.WithCancel(context.Background())
		agentMu.Lock()
		agentCancels = append(agentCancels, acancel)
		agentMu.Unlock()

		wd := vmagent.NewWatchdog(vmagent.WatchdogOptions{
			BootstrapGrace: 30 * time.Second,
			MaxLifetime:    5 * time.Minute,
			OnExpire:       func(_ string) { acancel() },
		})
		go wd.Run(actx)
		_ = vmagent.DialAndServe(actx, hub.Addr().String(), tlsCfg, vmagent.NewAgent(wd, nil))
	}

	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := grpc.NewServer()
	srv.Register(grpcSrv)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	client := pluginv1alpha.NewBackendPluginClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Capabilities
	caps, err := client.Capabilities(ctx, &pluginv1alpha.CapabilitiesRequest{})
	if err != nil || caps.GetName() != "aws-ec2" {
		t.Fatalf("Capabilities: caps=%+v err=%v", caps, err)
	}

	// Create
	createResp, err := client.Create(ctx, &pluginv1alpha.CreateRequest{
		Name:               "build-job",
		EnvironmentTimeout: durationpb.New(30 * time.Minute),
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	envID := createResp.GetEnvironmentId()

	// Start
	startStream, err := client.Start(ctx, &pluginv1alpha.StartRequest{EnvironmentId: envID})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	var gotComplete bool
	for {
		msg, err := startStream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Start.Recv: %v", err)
		}
		if msg.GetStartComplete() != nil {
			gotComplete = true
		}
	}
	if !gotComplete {
		t.Fatalf("expected StartComplete")
	}

	// CopyIn
	workDir := t.TempDir()
	var tarBuf bytes.Buffer
	tw := tar.NewWriter(&tarBuf)
	data := []byte("aws-ec2-ok\n")
	_ = tw.WriteHeader(&tar.Header{Name: "msg.txt", Mode: 0o644, Size: int64(len(data))})
	_, _ = tw.Write(data)
	_ = tw.Close()

	ciStream, err := client.CopyIn(ctx)
	if err != nil {
		t.Fatalf("CopyIn: %v", err)
	}
	dest := workDir
	if err := ciStream.Send(&pluginv1alpha.CopyInChunk{
		EnvironmentId: &envID,
		DestPath:      &dest,
		Data:          tarBuf.Bytes(),
	}); err != nil {
		t.Fatalf("CopyIn.Send: %v", err)
	}
	if _, err := ciStream.CloseAndRecv(); err != nil {
		t.Fatalf("CopyIn.CloseAndRecv: %v", err)
	}

	// Exec
	execStream, err := client.Exec(ctx, &pluginv1alpha.ExecRequest{
		EnvironmentId: envID,
		Command:       []string{"/bin/sh", "-c", "cat msg.txt"},
		Workdir:       workDir,
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	var outBuf bytes.Buffer
	var exitCode int32 = -1
	for {
		msg, err := execStream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Exec.Recv: %v", err)
		}
		if d := msg.GetData(); d != nil {
			outBuf.Write(d.GetData())
		}
		if c := msg.GetExecComplete(); c != nil {
			exitCode = c.GetExitCode()
		}
	}
	if exitCode != 0 || strings.TrimSpace(outBuf.String()) != "aws-ec2-ok" {
		t.Fatalf("unexpected exec result: code=%d out=%q", exitCode, outBuf.String())
	}

	// CopyOut
	coStream, err := client.CopyOut(ctx, &pluginv1alpha.CopyOutRequest{
		EnvironmentId: envID,
		SrcPath:       filepath.Join(workDir, "msg.txt"),
	})
	if err != nil {
		t.Fatalf("CopyOut: %v", err)
	}
	var outTar bytes.Buffer
	for {
		chunk, err := coStream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("CopyOut.Recv: %v", err)
		}
		outTar.Write(chunk.GetData())
	}
	if outTar.Len() == 0 {
		t.Fatalf("expected non-empty tar from CopyOut")
	}

	// Remove
	if _, err := client.Remove(ctx, &pluginv1alpha.RemoveRequest{EnvironmentId: envID}); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	ec2Fake.mu.Lock()
	terminated := append([]string(nil), ec2Fake.terminated...)
	ec2Fake.mu.Unlock()
	if len(terminated) != 1 || terminated[0] != "i-fake-"+envID {
		t.Fatalf("expected TerminateInstance for i-fake-%s, got %v", envID, terminated)
	}
}
