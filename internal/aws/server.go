package awsbackend

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/reonokiy/forgejo-k8s-runner/internal/vmagent"
	pluginv1alpha "github.com/reonokiy/forgejo-k8s-runner/proto/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

const (
	backendName     = "aws-ec2"
	copyOutChunkLen = 256 * 1024
)

type environment struct {
	mu          sync.Mutex
	id          string
	jobName     string
	cfg         VMConfig
	certs       vmagent.AgentCertBundle
	instanceID  string
	client      *vmagent.Client
	leaseCancel context.CancelFunc
	started     bool
	removed     bool
}

// Server implements plugin.v1alpha.BackendPluginServer backed by ephemeral AWS EC2 VMs.
type Server struct {
	pluginv1alpha.UnimplementedBackendPluginServer

	ec2            EC2Client
	ca             *vmagent.CA
	hub            *vmagent.Hub
	defaults       Defaults
	advertiseAddr  string
	serverName     string
	controllerID   string
	logger         *slog.Logger

	mu   sync.Mutex
	envs map[string]*environment
}

// Options configures a new AWS EC2 BackendPlugin Server.
type Options struct {
	EC2           EC2Client
	CA            *vmagent.CA
	Hub           *vmagent.Hub
	Defaults      Defaults
	AdvertiseAddr string
	ControllerID  string
	Logger        *slog.Logger
}

// New constructs an AWS EC2 BackendPlugin server.
func New(opts Options) *Server {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	serverName := opts.AdvertiseAddr
	if host, _, err := net.SplitHostPort(opts.AdvertiseAddr); err == nil {
		serverName = host
	}
	return &Server{
		ec2:           opts.EC2,
		ca:            opts.CA,
		hub:           opts.Hub,
		defaults:      opts.Defaults,
		advertiseAddr: opts.AdvertiseAddr,
		serverName:    serverName,
		controllerID:  opts.ControllerID,
		logger:        logger,
		envs:          make(map[string]*environment),
	}
}

// Register attaches BackendPlugin and grpc.health.v1 to grpcServer.
func (s *Server) Register(grpcServer *grpc.Server) {
	pluginv1alpha.RegisterBackendPluginServer(grpcServer, s)
	healthSrv := health.NewServer()
	grpc_health_v1.RegisterHealthServer(grpcServer, healthSrv)
	healthSrv.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
}

func (s *Server) getEnv(id string) (*environment, error) {
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "environment_id is required")
	}
	s.mu.Lock()
	env, ok := s.envs[id]
	s.mu.Unlock()
	if !ok {
		return nil, status.Errorf(codes.NotFound, "environment %q not found", id)
	}
	return env, nil
}

// Capabilities reports the backend name ("aws-ec2").
func (s *Server) Capabilities(_ context.Context, _ *pluginv1alpha.CapabilitiesRequest) (*pluginv1alpha.CapabilitiesResponse, error) {
	return &pluginv1alpha.CapabilitiesResponse{
		Name: backendName,
	}, nil
}

// Create validates the job configuration, rejects unsupported workflow services,
// and mints ephemeral mTLS credentials for the upcoming EC2 instance.
func (s *Server) Create(_ context.Context, req *pluginv1alpha.CreateRequest) (*pluginv1alpha.CreateResponse, error) {
	if len(req.GetServices()) > 0 {
		return nil, status.Error(codes.InvalidArgument, "aws-ec2 bare-VM backend does not support workflow services:")
	}

	var envTimeout time.Duration
	if req.GetEnvironmentTimeout() != nil {
		envTimeout = req.GetEnvironmentTimeout().AsDuration()
	}

	cfg, err := s.defaults.Resolve(req.GetImage(), req.GetBackendOptions(), envTimeout)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid backend_options: %v", err)
	}

	envID := newEnvID()
	certs, err := s.ca.IssueAgentCert(envID, cfg.MaxLifetime+30*time.Minute, s.serverName)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "issue agent cert: %v", err)
	}

	s.hub.Register(envID)

	s.mu.Lock()
	s.envs[envID] = &environment{
		id:      envID,
		jobName: req.GetName(),
		cfg:     cfg,
		certs:   certs,
	}
	s.mu.Unlock()

	s.logger.Info("prepared aws-ec2 job environment",
		"env_id", envID,
		"ami", cfg.AMI,
		"instance_type", cfg.InstanceType,
		"spot", cfg.Spot,
		"lease_ttl", cfg.LeaseTTL.String(),
		"max_lifetime", cfg.MaxLifetime.String(),
	)

	rootPath, actPath, toolCachePath, tempPath := cfg.Paths()
	resp := &pluginv1alpha.CreateResponse{
		EnvironmentId:              envID,
		RootPath:                   rootPath,
		ActPath:                    actPath,
		ToolCachePath:              toolCachePath,
		TempPath:                   tempPath,
		EnvironmentCaseInsensitive: cfg.IsWindows(),
		Os:                         cfg.OS,
		Arch:                       cfg.Arch,
	}
	if cfg.IsWindows() {
		sep := ";"
		resp.PathSeparator = &sep
	}
	return resp, nil
}

// Start launches the ephemeral EC2 instance, waits for its reverse mTLS connection,
// establishes the periodic lease renewal loop, and returns the VM's base environment.
func (s *Server) Start(req *pluginv1alpha.StartRequest, stream grpc.ServerStreamingServer[pluginv1alpha.StartOutput]) error {
	env, err := s.getEnv(req.GetEnvironmentId())
	if err != nil {
		return err
	}

	env.mu.Lock()
	defer env.mu.Unlock()

	if env.removed {
		return status.Errorf(codes.NotFound, "environment %q already removed", env.id)
	}

	ctx := stream.Context()
	if env.cfg.StartupTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, env.cfg.StartupTimeout)
		defer cancel()
	}

	sendLog := func(format string, args ...any) {
		msg := fmt.Sprintf(format+"\n", args...)
		_ = stream.Send(&pluginv1alpha.StartOutput{
			Output: &pluginv1alpha.StartOutput_Data{
				Data: &pluginv1alpha.DataChunk{
					Stream: pluginv1alpha.DataChunk_STDOUT,
					Data:   []byte(msg),
				},
			},
		})
	}

	if env.instanceID == "" {
		userData := RenderUserData(UserDataInput{
			ControllerAddr: s.advertiseAddr,
			Certs:          env.certs,
			Config:         env.cfg,
		})
		sendLog("[aws-ec2] launching %s (ami=%s, spot=%v, lease_ttl=%s)",
			env.cfg.InstanceType, env.cfg.AMI, env.cfg.Spot, env.cfg.LeaseTTL)

		instID, err := s.ec2.LaunchInstance(ctx, LaunchInput{
			EnvID:        env.id,
			ControllerID: s.controllerID,
			JobName:      env.jobName,
			Config:       env.cfg,
			UserData:     userData,
			ExpiresAt:    time.Now().UTC().Add(env.cfg.MaxLifetime + 5*time.Minute),
		})
		if err != nil {
			return status.Errorf(codes.Internal, "launch ec2 instance: %v", err)
		}
		env.instanceID = instID
		sendLog("[aws-ec2] instance %s launched; waiting for reverse mTLS agent connection...", instID)
	}

	client, err := s.hub.Wait(ctx, env.id)
	if err != nil {
		// Fail-closed: terminate immediately if startup is canceled or times out.
		s.terminateBestEffort(env.instanceID)
		if errors.Is(err, context.Canceled) {
			return status.Error(codes.Canceled, "start canceled")
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return status.Errorf(codes.DeadlineExceeded, "timed out waiting for EC2 agent %s (%s) to dial back", env.id, env.instanceID)
		}
		return status.Errorf(codes.Internal, "wait for agent %s: %v", env.id, err)
	}

	if _, err := client.RenewLease(ctx, env.cfg.LeaseTTL); err != nil {
		_ = client.Close()
		s.terminateBestEffort(env.instanceID)
		return status.Errorf(codes.Internal, "initial lease renewal failed: %v", err)
	}

	env.client = client
	env.started = true

	leaseCtx, leaseCancel := context.WithCancel(context.Background())
	env.leaseCancel = leaseCancel
	go s.runLeaseLoop(leaseCtx, env.id, env.instanceID, client, env.cfg.LeaseTTL, env.cfg.LeaseRenewInterval)

	envResp, err := client.GetEnv(ctx)
	imageEnv := envResp.Env
	if err != nil || len(imageEnv) == 0 {
		if err != nil {
			s.logger.Warn("failed to read VM env; continuing with defaults", "env_id", env.id, "err", err)
		}
		if env.cfg.IsWindows() {
			imageEnv = map[string]string{
				"PATH": `C:\Windows\system32;C:\Windows;C:\Windows\System32\Wbem;C:\Windows\System32\WindowsPowerShell\v1.0`,
			}
		} else {
			imageEnv = map[string]string{
				"PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
			}
		}
	}

	sendLog("[aws-ec2] instance %s is ready (lease renewing every %s)", env.instanceID, env.cfg.LeaseRenewInterval)

	return stream.Send(&pluginv1alpha.StartOutput{
		Output: &pluginv1alpha.StartOutput_StartComplete{
			StartComplete: &pluginv1alpha.StartComplete{
				ImageEnv: imageEnv,
			},
		},
	})
}

func (s *Server) runLeaseLoop(ctx context.Context, envID, instanceID string, client *vmagent.Client, ttl, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			renewCtx, cancel := context.WithTimeout(ctx, min(interval, 15*time.Second))
			_, err := client.RenewLease(renewCtx, ttl)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				s.logger.Warn("lease renewal failed", "env_id", envID, "instance_id", instanceID, "err", err)
				if client.IsClosed() {
					return
				}
			}
		}
	}
}

// Exec runs a command directly on the EC2 VM via the connected agent.
func (s *Server) Exec(req *pluginv1alpha.ExecRequest, stream grpc.ServerStreamingServer[pluginv1alpha.ExecOutput]) error {
	env, err := s.getEnv(req.GetEnvironmentId())
	if err != nil {
		return err
	}

	env.mu.Lock()
	defer env.mu.Unlock()

	if env.removed || !env.started || env.client == nil {
		return status.Errorf(codes.FailedPrecondition, "environment %q is not running", env.id)
	}
	if len(req.GetCommand()) == 0 {
		return stream.Send(&pluginv1alpha.ExecOutput{
			Output: &pluginv1alpha.ExecOutput_ExecFailed{
				ExecFailed: &pluginv1alpha.ExecFailed{ErrorMessage: "empty command"},
			},
		})
	}

	var sendMu sync.Mutex
	stdout := &execStreamWriter{mu: &sendMu, stream: stream, streamType: pluginv1alpha.DataChunk_STDOUT}
	stderr := &execStreamWriter{mu: &sendMu, stream: stream, streamType: pluginv1alpha.DataChunk_STDERR}

	exitCode, err := env.client.Exec(stream.Context(), vmagent.ExecRequest{
		Command: req.GetCommand(),
		Env:     req.GetEnv(),
		Workdir: req.GetWorkdir(),
		User:    req.GetUser(),
	}, stdout, stderr)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return status.Error(codes.Canceled, "exec canceled")
		}
		return stream.Send(&pluginv1alpha.ExecOutput{
			Output: &pluginv1alpha.ExecOutput_ExecFailed{
				ExecFailed: &pluginv1alpha.ExecFailed{ErrorMessage: err.Error()},
			},
		})
	}

	return stream.Send(&pluginv1alpha.ExecOutput{
		Output: &pluginv1alpha.ExecOutput_ExecComplete{
			ExecComplete: &pluginv1alpha.ExecComplete{ExitCode: exitCode},
		},
	})
}

// CopyIn streams a tar archive directly into the VM's filesystem.
func (s *Server) CopyIn(stream grpc.ClientStreamingServer[pluginv1alpha.CopyInChunk, pluginv1alpha.CopyInResponse]) error {
	first, err := stream.Recv()
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "copyin recv first chunk: %v", err)
	}
	if first.EnvironmentId == nil || first.GetEnvironmentId() == "" {
		return status.Error(codes.InvalidArgument, "first CopyIn chunk must set environment_id")
	}
	if first.DestPath == nil || first.GetDestPath() == "" {
		return status.Error(codes.InvalidArgument, "first CopyIn chunk must set dest_path")
	}

	env, err := s.getEnv(first.GetEnvironmentId())
	if err != nil {
		return err
	}

	env.mu.Lock()
	defer env.mu.Unlock()

	if env.removed || !env.started || env.client == nil {
		return status.Errorf(codes.FailedPrecondition, "environment %q is not running", env.id)
	}

	pr, pw := io.Pipe()
	errCh := make(chan error, 1)

	go func() {
		defer pw.Close()
		if len(first.GetData()) > 0 {
			if _, wErr := pw.Write(first.GetData()); wErr != nil {
				errCh <- wErr
				return
			}
		}
		for {
			chunk, rErr := stream.Recv()
			if errors.Is(rErr, io.EOF) {
				errCh <- nil
				return
			}
			if rErr != nil {
				_ = pw.CloseWithError(rErr)
				errCh <- status.Errorf(codes.Internal, "copyin recv: %v", rErr)
				return
			}
			if chunk.EnvironmentId != nil || chunk.DestPath != nil {
				protoErr := status.Error(codes.InvalidArgument, "environment_id and dest_path must only be set on the first chunk")
				_ = pw.CloseWithError(protoErr)
				errCh <- protoErr
				return
			}
			if len(chunk.GetData()) > 0 {
				if _, wErr := pw.Write(chunk.GetData()); wErr != nil {
					errCh <- wErr
					return
				}
			}
		}
	}()

	copyErr := env.client.CopyIn(stream.Context(), first.GetDestPath(), pr)
	_ = pr.Close()
	recvErr := <-errCh

	if recvErr != nil {
		if _, ok := status.FromError(recvErr); ok {
			return recvErr
		}
		return status.Errorf(codes.Internal, "copyin stream: %v", recvErr)
	}
	if copyErr != nil {
		return status.Errorf(codes.Internal, "copyin extract: %v", copyErr)
	}

	return stream.SendAndClose(&pluginv1alpha.CopyInResponse{})
}

// CopyOut archives a file or directory on the VM and streams tar chunks back.
func (s *Server) CopyOut(req *pluginv1alpha.CopyOutRequest, stream grpc.ServerStreamingServer[pluginv1alpha.CopyOutChunk]) error {
	env, err := s.getEnv(req.GetEnvironmentId())
	if err != nil {
		return err
	}
	if req.GetSrcPath() == "" {
		return status.Error(codes.InvalidArgument, "src_path is required")
	}

	env.mu.Lock()
	defer env.mu.Unlock()

	if env.removed || !env.started || env.client == nil {
		return status.Errorf(codes.FailedPrecondition, "environment %q is not running", env.id)
	}

	writer := &copyOutStreamWriter{stream: stream}
	found, err := env.client.CopyOut(stream.Context(), req.GetSrcPath(), writer)
	if !found {
		return status.Errorf(codes.NotFound, "path %q not found in environment %q", req.GetSrcPath(), env.id)
	}
	if err != nil {
		return status.Errorf(codes.Internal, "copyout: %v", err)
	}
	return nil
}

// Remove stops lease renewal, tells the agent to power off, and terminates the EC2 instance.
func (s *Server) Remove(ctx context.Context, req *pluginv1alpha.RemoveRequest) (*pluginv1alpha.RemoveResponse, error) {
	envID := req.GetEnvironmentId()
	if envID == "" {
		return nil, status.Error(codes.InvalidArgument, "environment_id is required")
	}

	s.mu.Lock()
	env, ok := s.envs[envID]
	if ok {
		delete(s.envs, envID)
	}
	s.mu.Unlock()

	if !ok {
		return nil, status.Errorf(codes.NotFound, "environment %q not found", envID)
	}

	env.mu.Lock()
	defer env.mu.Unlock()
	env.removed = true

	if env.leaseCancel != nil {
		env.leaseCancel()
		env.leaseCancel = nil
	}
	if env.client != nil {
		shutCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_ = env.client.Shutdown(shutCtx, "job removed")
		cancel()
		_ = env.client.Close()
		env.client = nil
	}
	s.hub.Unregister(envID)

	if env.instanceID != "" {
		if err := s.ec2.TerminateInstance(ctx, env.instanceID); err != nil {
			return nil, status.Errorf(codes.Internal, "terminate ec2 instance %s: %v", env.instanceID, err)
		}
	}

	s.logger.Info("removed aws-ec2 job environment", "env_id", envID, "instance_id", env.instanceID)
	return &pluginv1alpha.RemoveResponse{}, nil
}

// Cleanup terminates all EC2 instances tracked by this server (used during graceful shutdown).
func (s *Server) Cleanup(ctx context.Context) {
	s.mu.Lock()
	ids := make([]string, 0, len(s.envs))
	for id := range s.envs {
		ids = append(ids, id)
	}
	s.mu.Unlock()

	for _, id := range ids {
		if _, err := s.Remove(ctx, &pluginv1alpha.RemoveRequest{EnvironmentId: id}); err != nil {
			s.logger.Warn("cleanup remove failed", "env_id", id, "err", err)
		}
	}
}

// RunReaper periodically scans for any orphaned EC2 instances whose ExpiresAt tag has elapsed.
func (s *Server) RunReaper(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	reapOnce := func() {
		reapCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		ids, err := s.ec2.ReapExpired(reapCtx, s.controllerID, time.Now().UTC())
		if err != nil {
			s.logger.Warn("reaper scan failed", "err", err)
			return
		}
		if len(ids) > 0 {
			s.logger.Warn("reaper terminated expired orphan EC2 instances", "instance_ids", ids)
		}
	}

	reapOnce()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reapOnce()
		}
	}
}

func (s *Server) terminateBestEffort(instanceID string) {
	if instanceID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := s.ec2.TerminateInstance(ctx, instanceID); err != nil {
		s.logger.Warn("best-effort ec2 terminate failed", "instance_id", instanceID, "err", err)
	}
}

type execStreamWriter struct {
	mu         *sync.Mutex
	stream     grpc.ServerStreamingServer[pluginv1alpha.ExecOutput]
	streamType pluginv1alpha.DataChunk_Stream
}

func (w *execStreamWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	chunk := make([]byte, len(p))
	copy(chunk, p)
	if err := w.stream.Send(&pluginv1alpha.ExecOutput{
		Output: &pluginv1alpha.ExecOutput_Data{
			Data: &pluginv1alpha.DataChunk{
				Stream: w.streamType,
				Data:   chunk,
			},
		},
	}); err != nil {
		return 0, err
	}
	return len(p), nil
}

type copyOutStreamWriter struct {
	stream grpc.ServerStreamingServer[pluginv1alpha.CopyOutChunk]
}

func (w *copyOutStreamWriter) Write(p []byte) (int, error) {
	total := len(p)
	for len(p) > 0 {
		n := min(len(p), copyOutChunkLen)
		chunk := make([]byte, n)
		copy(chunk, p[:n])
		if err := w.stream.Send(&pluginv1alpha.CopyOutChunk{Data: chunk}); err != nil {
			return total - len(p), err
		}
		p = p[n:]
	}
	return total, nil
}

func newEnvID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

var _ pluginv1alpha.BackendPluginServer = (*Server)(nil)
