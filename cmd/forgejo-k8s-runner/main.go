package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/reonokiy/forgejo-k8s-runner/internal/config"
	"github.com/reonokiy/forgejo-k8s-runner/internal/k8s"
	"github.com/reonokiy/forgejo-k8s-runner/internal/server"
	"google.golang.org/grpc"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	defaults := config.NewDefaults()

	var (
		listenAddr = flag.String("listen", envOr("FJR_LISTEN", "unix:///run/forgejo-runner/k8s-plugin.sock"), "Listen address (unix:///path or tcp://host:port)")
		kubeconfig = flag.String("kubeconfig", envOr("KUBECONFIG", ""), "Path to kubeconfig (defaults to in-cluster config)")
		namespace  = flag.String("namespace", envOr("FJR_NAMESPACE", defaults.Namespace), "Default Kubernetes namespace for CI job pods")
		sa         = flag.String("service-account", envOr("FJR_SERVICE_ACCOUNT", ""), "Default ServiceAccount for CI job pods")
		defImage   = flag.String("default-image", envOr("FJR_DEFAULT_IMAGE", defaults.DefaultImage), "Fallback image when workflow specifies none")
		runtimeCls = flag.String("runtime-class", envOr("FJR_RUNTIME_CLASS", ""), "Optional RuntimeClassName for CI job pods")
		cpuReq     = flag.String("cpu-request", envOr("FJR_CPU_REQUEST", defaults.CPURequest), "Default CPU request")
		cpuLim     = flag.String("cpu-limit", envOr("FJR_CPU_LIMIT", defaults.CPULimit), "Default CPU limit")
		memReq     = flag.String("memory-request", envOr("FJR_MEMORY_REQUEST", defaults.MemoryRequest), "Default memory request")
		memLim     = flag.String("memory-limit", envOr("FJR_MEMORY_LIMIT", defaults.MemoryLimit), "Default memory limit")
		hostUsers     = flag.String("host-users", envOr("FJR_HOST_USERS", ""), "Optional PodSpec.hostUsers setting (true/false; empty leaves unset)")
		defaultCapAdd = flag.String("default-cap-add", envOr("FJR_DEFAULT_CAP_ADD", ""), "Comma-separated Linux capabilities to add to job containers after dropping ALL (e.g. CHOWN,DAC_OVERRIDE,FOWNER,SETGID,SETUID)")
		buildkitHost     = flag.String("buildkit-host", envOr("FJR_BUILDKIT_HOST", ""), "Default remote BuildKit endpoint injected into job pods (e.g. tcp://buildkitd.forgejo-ci-buildkit.svc.cluster.local:1234)")
		nixSubstituters  = flag.String("nix-substituters", envOr("FJR_NIX_SUBSTITUTERS", ""), "Comma-separated Nix binary cache substituters injected into job pods via NIX_USER_CONF_FILES")
		nixTrustedKeys   = flag.String("nix-trusted-public-keys", envOr("FJR_NIX_TRUSTED_PUBLIC_KEYS", ""), "Comma-separated Nix trusted public keys injected alongside --nix-substituters")
		instanceID       = flag.String("instance-id", envOr("HOSTNAME", "forgejo-k8s-runner"), "Instance identifier added as a pod label")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	defaults.Namespace = *namespace
	defaults.ServiceAccount = *sa
	defaults.DefaultImage = *defImage
	defaults.RuntimeClassName = *runtimeCls
	defaults.CPURequest = *cpuReq
	defaults.CPULimit = *cpuLim
	defaults.MemoryRequest = *memReq
	defaults.MemoryLimit = *memLim
	defaults.BuildKitHost = strings.TrimSpace(*buildkitHost)
	for _, part := range strings.Split(*nixSubstituters, ",") {
		if part = strings.TrimSpace(part); part != "" {
			defaults.NixSubstituters = append(defaults.NixSubstituters, part)
		}
	}
	for _, part := range strings.Split(*nixTrustedKeys, ",") {
		if part = strings.TrimSpace(part); part != "" {
			defaults.NixTrustedPublicKeys = append(defaults.NixTrustedPublicKeys, part)
		}
	}
	if raw := strings.TrimSpace(*defaultCapAdd); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			if part = strings.TrimSpace(part); part != "" {
				defaults.DefaultCapAdd = append(defaults.DefaultCapAdd, part)
			}
		}
	}
	if raw := strings.TrimSpace(*hostUsers); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			logger.Error("invalid --host-users value", "value", raw, "err", err)
			os.Exit(1)
		}
		defaults.HostUsers = &b
	}

	restCfg, err := buildRESTConfig(*kubeconfig)
	if err != nil {
		logger.Error("failed to build kubernetes config", "err", err)
		os.Exit(1)
	}
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		logger.Error("failed to create kubernetes client", "err", err)
		os.Exit(1)
	}

	lis, cleanupSocket, err := openListener(*listenAddr)
	if err != nil {
		logger.Error("failed to open listener", "addr", *listenAddr, "err", err)
		os.Exit(1)
	}
	defer cleanupSocket()

	grpcServer := grpc.NewServer()
	pluginSrv := server.New(server.Options{
		Client:     client,
		Executor:   k8s.NewSPDYExecutor(client, restCfg),
		Defaults:   defaults,
		InstanceID: *instanceID,
		Logger:     logger,
	})
	pluginSrv.Register(grpcServer)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		logger.Info("shutting down forgejo-k8s-runner")
		grpcServer.GracefulStop()
		cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		pluginSrv.Cleanup(cleanCtx)
	}()

	logger.Info("forgejo-k8s-runner listening", "addr", *listenAddr, "namespace", defaults.Namespace)
	if err := grpcServer.Serve(lis); err != nil {
		logger.Error("grpc server exited with error", "err", err)
		os.Exit(1)
	}
}

func buildRESTConfig(kubeconfigPath string) (*rest.Config, error) {
	if kubeconfigPath != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfigPath)
	}
	cfg, err := rest.InClusterConfig()
	if err == nil {
		return cfg, nil
	}
	// Fallback to default ~/.kube/config for local development.
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, &clientcmd.ConfigOverrides{}).ClientConfig()
}

func openListener(addr string) (net.Listener, func(), error) {
	if strings.HasPrefix(addr, "unix://") {
		sockPath := strings.TrimPrefix(addr, "unix://")
		if err := os.MkdirAll(filepath.Dir(sockPath), 0o750); err != nil {
			return nil, func() {}, fmt.Errorf("create socket dir: %w", err)
		}
		_ = os.Remove(sockPath)
		lis, err := net.Listen("unix", sockPath)
		if err != nil {
			return nil, func() {}, err
		}
		if err := os.Chmod(sockPath, 0o660); err != nil {
			_ = lis.Close()
			return nil, func() {}, err
		}
		return lis, func() { _ = os.Remove(sockPath) }, nil
	}

	tcpAddr := strings.TrimPrefix(addr, "tcp://")
	lis, err := net.Listen("tcp", tcpAddr)
	if err != nil {
		return nil, func() {}, err
	}
	return lis, func() {}, nil
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
