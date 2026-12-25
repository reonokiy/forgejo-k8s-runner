package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"sync"
	"time"

	"github.com/reonokiy/forgejo-k8s-runner/internal/config"
	"github.com/reonokiy/forgejo-k8s-runner/internal/k8s"
	pluginv1alpha "github.com/reonokiy/forgejo-k8s-runner/proto/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
)

const (
	backendName     = "kubernetes"
	copyOutChunkLen = 256 * 1024
)

type environment struct {
	mu      sync.Mutex
	id      string
	pod     *corev1.Pod
	cfg     config.PodConfig
	created bool
	removed bool
}

// Server implements plugin.v1alpha.BackendPluginServer backed by native Kubernetes Pods.
type Server struct {
	pluginv1alpha.UnimplementedBackendPluginServer

	client     kubernetes.Interface
	executor   k8s.Executor
	defaults   config.Defaults
	instanceID string
	logger     *slog.Logger

	mu   sync.Mutex
	envs map[string]*environment
}

// Options configures a new Server.
type Options struct {
	Client     kubernetes.Interface
	Executor   k8s.Executor
	Defaults   config.Defaults
	InstanceID string
	Logger     *slog.Logger
}

// New constructs a BackendPlugin server.
func New(opts Options) *Server {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		client:     opts.Client,
		executor:   opts.Executor,
		defaults:   opts.Defaults,
		instanceID: opts.InstanceID,
		logger:     logger,
		envs:       make(map[string]*environment),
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

// Capabilities reports the backend name ("kubernetes").
func (s *Server) Capabilities(_ context.Context, _ *pluginv1alpha.CapabilitiesRequest) (*pluginv1alpha.CapabilitiesResponse, error) {
	return &pluginv1alpha.CapabilitiesResponse{
		Name: backendName,
	}, nil
}

// Create validates the job configuration and prepares the Pod specification.
func (s *Server) Create(_ context.Context, req *pluginv1alpha.CreateRequest) (*pluginv1alpha.CreateResponse, error) {
	var envTimeout time.Duration
	if req.GetEnvironmentTimeout() != nil {
		envTimeout = req.GetEnvironmentTimeout().AsDuration()
	}

	cfg, err := s.defaults.Resolve(req.GetBackendOptions(), envTimeout)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid backend_options: %v", err)
	}

	envID := k8s.NewEnvID()
	pod, err := k8s.BuildPod(k8s.PodBuildInput{
		EnvID:      envID,
		InstanceID: s.instanceID,
		JobName:    req.GetName(),
		Image:      req.GetImage(),
		LabelArg:   req.GetLabelArg(),
		CapAdd:     req.GetCapAdd(),
		CapDrop:    req.GetCapDrop(),
		Services:   req.GetServices(),
		Config:     cfg,
	})
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "build pod: %v", err)
	}

	s.mu.Lock()
	s.envs[envID] = &environment{
		id:  envID,
		pod: pod,
		cfg: cfg,
	}
	s.mu.Unlock()

	s.logger.Info("prepared job environment",
		"env_id", envID,
		"namespace", pod.Namespace,
		"pod", pod.Name,
		"image", pod.Spec.Containers[0].Image,
		"services", len(req.GetServices()),
	)

	return &pluginv1alpha.CreateResponse{
		EnvironmentId:              envID,
		RootPath:                   k8s.RootPath,
		ActPath:                    k8s.ActPath,
		ToolCachePath:              k8s.ToolCachePath,
		TempPath:                   k8s.TempPath,
		EnvironmentCaseInsensitive: false,
		Os:                         "Linux",
		Arch:                       runnerArch(),
	}, nil
}

// Start creates the Kubernetes Pod, waits until the job container is running,
// inspects the container's default environment variables, and signals StartComplete.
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

	sendLog("[kubernetes] creating pod %s/%s (image: %s)", env.pod.Namespace, env.pod.Name, env.pod.Spec.Containers[0].Image)

	if !env.created {
		createdPod, err := s.client.CoreV1().Pods(env.pod.Namespace).Create(ctx, env.pod, metav1.CreateOptions{})
		if err != nil {
			return status.Errorf(codes.Internal, "create pod %s/%s: %v", env.pod.Namespace, env.pod.Name, err)
		}
		env.pod = createdPod
		env.created = true
	}

	if err := s.waitForPodRunning(ctx, env.pod.Namespace, env.pod.Name, sendLog); err != nil {
		if errors.Is(err, context.Canceled) {
			return status.Error(codes.Canceled, "start canceled")
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return status.Errorf(codes.DeadlineExceeded, "timed out waiting for pod %s/%s to start", env.pod.Namespace, env.pod.Name)
		}
		return status.Errorf(codes.Internal, "wait for pod %s/%s: %v", env.pod.Namespace, env.pod.Name, err)
	}

	imageEnv, err := s.executor.ReadImageEnv(ctx, env.pod.Namespace, env.pod.Name, k8s.JobContainerName)
	if err != nil {
		s.logger.Warn("failed to read image env; continuing with defaults", "env_id", env.id, "err", err)
		imageEnv = map[string]string{
			"PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
		}
	}

	sendLog("[kubernetes] pod %s/%s is ready", env.pod.Namespace, env.pod.Name)

	return stream.Send(&pluginv1alpha.StartOutput{
		Output: &pluginv1alpha.StartOutput_StartComplete{
			StartComplete: &pluginv1alpha.StartComplete{
				ImageEnv: imageEnv,
			},
		},
	})
}

func (s *Server) waitForPodRunning(ctx context.Context, namespace, name string, sendLog func(string, ...any)) error {
	pod, err := s.client.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if ready, termErr := checkPodReady(pod); ready || termErr != nil {
		return termErr
	}

	watcher, err := s.client.CoreV1().Pods(namespace).Watch(ctx, metav1.ListOptions{
		FieldSelector:   fields.OneTermEqualSelector("metadata.name", name).String(),
		ResourceVersion: pod.ResourceVersion,
	})
	if err != nil {
		return err
	}
	defer watcher.Stop()

	lastReason := ""
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case evt, ok := <-watcher.ResultChan():
			if !ok {
				// Re-check current state if watch closed.
				cur, getErr := s.client.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
				if getErr != nil {
					return getErr
				}
				if ready, termErr := checkPodReady(cur); ready || termErr != nil {
					return termErr
				}
				return s.waitForPodRunning(ctx, namespace, name, sendLog)
			}
			if evt.Type == watch.Deleted {
				return fmt.Errorf("pod %s/%s was deleted while starting", namespace, name)
			}
			p, ok := evt.Object.(*corev1.Pod)
			if !ok {
				continue
			}
			if reason := waitingReason(p); reason != "" && reason != lastReason {
				lastReason = reason
				sendLog("[kubernetes] pod %s/%s: %s", namespace, name, reason)
			}
			if ready, termErr := checkPodReady(p); ready || termErr != nil {
				return termErr
			}
		}
	}
}

func checkPodReady(pod *corev1.Pod) (bool, error) {
	if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return false, fmt.Errorf("pod entered terminal phase %s (%s)", pod.Status.Phase, pod.Status.Message)
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Waiting != nil {
			switch cs.State.Waiting.Reason {
			case "ErrImagePull", "ImagePullBackOff", "InvalidImageName", "CreateContainerConfigError", "CreateContainerError":
				return false, fmt.Errorf("container %q failed to start: %s: %s", cs.Name, cs.State.Waiting.Reason, cs.State.Waiting.Message)
			}
		}
		if cs.Name == k8s.JobContainerName && cs.State.Terminated != nil {
			return false, fmt.Errorf("job container terminated early (exit %d: %s)", cs.State.Terminated.ExitCode, cs.State.Terminated.Reason)
		}
	}
	if pod.Status.Phase != corev1.PodRunning {
		return false, nil
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == k8s.JobContainerName && cs.State.Running != nil {
			return true, nil
		}
	}
	return false, nil
}

func waitingReason(pod *corev1.Pod) string {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Waiting != nil && cs.State.Waiting.Reason != "" {
			return fmt.Sprintf("%s: %s", cs.Name, cs.State.Waiting.Reason)
		}
	}
	return ""
}

// Exec runs a command inside the Pod's job container and streams stdout/stderr back.
func (s *Server) Exec(req *pluginv1alpha.ExecRequest, stream grpc.ServerStreamingServer[pluginv1alpha.ExecOutput]) error {
	env, err := s.getEnv(req.GetEnvironmentId())
	if err != nil {
		return err
	}

	env.mu.Lock()
	defer env.mu.Unlock()

	if env.removed || !env.created {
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

	exitCode, err := s.executor.Exec(stream.Context(), env.pod.Namespace, env.pod.Name, k8s.JobContainerName, k8s.ExecOptions{
		Command: req.GetCommand(),
		Env:     req.GetEnv(),
		Workdir: req.GetWorkdir(),
		Stdout:  stdout,
		Stderr:  stderr,
	})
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

// CopyIn streams a tar archive directly into the job container.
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

	if env.removed || !env.created {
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
			// Protocol invariant: subsequent chunks must not re-specify environment_id or dest_path.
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

	execErr := s.executor.CopyIn(stream.Context(), env.pod.Namespace, env.pod.Name, k8s.JobContainerName, first.GetDestPath(), pr)
	_ = pr.Close()
	recvErr := <-errCh

	if recvErr != nil {
		if _, ok := status.FromError(recvErr); ok {
			return recvErr
		}
		return status.Errorf(codes.Internal, "copyin stream: %v", recvErr)
	}
	if execErr != nil {
		return status.Errorf(codes.Internal, "copyin extract: %v", execErr)
	}

	return stream.SendAndClose(&pluginv1alpha.CopyInResponse{})
}

// CopyOut archives a file or directory from the job container and streams tar chunks back.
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

	if env.removed || !env.created {
		return status.Errorf(codes.FailedPrecondition, "environment %q is not running", env.id)
	}

	writer := &copyOutStreamWriter{stream: stream}
	found, err := s.executor.CopyOut(stream.Context(), env.pod.Namespace, env.pod.Name, k8s.JobContainerName, req.GetSrcPath(), writer)
	if !found {
		return status.Errorf(codes.NotFound, "path %q not found in environment %q", req.GetSrcPath(), env.id)
	}
	if err != nil {
		return status.Errorf(codes.Internal, "copyout: %v", err)
	}
	return nil
}

// Remove deletes the job Pod and forgets the environment handle.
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

	if !env.created {
		return &pluginv1alpha.RemoveResponse{}, nil
	}

	grace := int64(5)
	prop := metav1.DeletePropagationBackground
	err := s.client.CoreV1().Pods(env.pod.Namespace).Delete(ctx, env.pod.Name, metav1.DeleteOptions{
		GracePeriodSeconds: &grace,
		PropagationPolicy:  &prop,
	})
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, status.Errorf(codes.Internal, "delete pod %s/%s: %v", env.pod.Namespace, env.pod.Name, err)
	}

	s.logger.Info("removed job environment", "env_id", envID, "namespace", env.pod.Namespace, "pod", env.pod.Name)
	return &pluginv1alpha.RemoveResponse{}, nil
}

// Cleanup deletes all Pods tracked by this server instance (used during graceful shutdown).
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

func runnerArch() string {
	switch runtime.GOARCH {
	case "amd64":
		return "x86_64"
	case "arm64":
		return "aarch64"
	default:
		return runtime.GOARCH
	}
}

var _ pluginv1alpha.BackendPluginServer = (*Server)(nil)
