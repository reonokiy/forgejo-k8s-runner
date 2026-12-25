//go:build e2e

package e2e

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/reonokiy/forgejo-k8s-runner/internal/config"
	"github.com/reonokiy/forgejo-k8s-runner/internal/k8s"
	"github.com/reonokiy/forgejo-k8s-runner/internal/server"
	pluginv1alpha "github.com/reonokiy/forgejo-k8s-runner/proto/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

func TestKindEndToEnd(t *testing.T) {
	kubeconfigPath := os.Getenv("E2E_KUBECONFIG")
	if kubeconfigPath == "" {
		t.Fatal("E2E_KUBECONFIG must be set to a kind kubeconfig path")
	}

	restCfg, err := clientcmd.BuildConfigFromFlags("", kubeconfigPath)
	if err != nil {
		t.Fatalf("build rest config: %v", err)
	}
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		t.Fatalf("new k8s client: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	const ns = "forgejo-ci-jobs"
	_, err = client.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: ns},
	}, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create namespace %s: %v", ns, err)
	}

	// Start real gRPC server over a Unix domain socket, just like native sidecar mode.
	sockPath := filepath.Join(t.TempDir(), "k8s-plugin.sock")
	lis, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer lis.Close()

	defaults := config.NewDefaults()
	defaults.Namespace = ns
	defaults.StartupTimeout = 3 * time.Minute

	grpcSrv := grpc.NewServer()
	pluginSrv := server.New(server.Options{
		Client:     client,
		Executor:   k8s.NewSPDYExecutor(client, restCfg),
		Defaults:   defaults,
		InstanceID: "kind-e2e",
	})
	pluginSrv.Register(grpcSrv)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer func() {
		grpcSrv.Stop()
		pluginSrv.Cleanup(context.Background())
	}()

	conn, err := grpc.NewClient("unix://"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial unix socket: %v", err)
	}
	defer conn.Close()

	healthClient := grpc_health_v1.NewHealthClient(conn)
	pluginClient := pluginv1alpha.NewBackendPluginClient(conn)

	// 1. Health check
	hResp, err := healthClient.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil || hResp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("health check failed: resp=%v err=%v", hResp, err)
	}

	// 2. Capabilities
	caps, err := pluginClient.Capabilities(ctx, &pluginv1alpha.CapabilitiesRequest{})
	if err != nil || caps.GetName() != "kubernetes" {
		t.Fatalf("capabilities = %v, err = %v", caps, err)
	}

	// 3. Create environment with a real alpine job container + co-located nginx service container.
	createResp, err := pluginClient.Create(ctx, &pluginv1alpha.CreateRequest{
		Name:  "kind-e2e-job",
		Image: "docker.io/library/alpine:3.21",
		Services: []*pluginv1alpha.ServiceContainer{
			{
				Name:  "web",
				Image: "docker.io/library/nginx:alpine",
				Ports: []string{"80:80"},
			},
		},
		BackendOptions: map[string]string{
			"namespace":      ns,
			"cpu_request":    "50m",
			"memory_request": "64Mi",
			"memory_limit":   "512Mi",
		},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	envID := createResp.GetEnvironmentId()
	t.Logf("created env_id=%s root=%s", envID, createResp.GetRootPath())

	// Always attempt cleanup on failure.
	defer func() {
		rmCtx, rmCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer rmCancel()
		_, _ = pluginClient.Remove(rmCtx, &pluginv1alpha.RemoveRequest{EnvironmentId: envID})
	}()

	// 4. Start (creates Pod, waits for Running, reads image_env)
	startStream, err := pluginClient.Start(ctx, &pluginv1alpha.StartRequest{EnvironmentId: envID})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	var gotComplete bool
	for {
		msg, rErr := startStream.Recv()
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			t.Fatalf("Start recv: %v", rErr)
		}
		if d := msg.GetData(); d != nil {
			t.Logf("start log: %s", strings.TrimSpace(string(d.GetData())))
		}
		if sc := msg.GetStartComplete(); sc != nil {
			gotComplete = true
			if sc.GetImageEnv()["PATH"] == "" {
				t.Fatalf("expected non-empty PATH in image_env, got %#v", sc.GetImageEnv())
			}
			t.Logf("image_env PATH=%s", sc.GetImageEnv()["PATH"])
		}
	}
	if !gotComplete {
		t.Fatal("Start ended without StartComplete")
	}

	// 5. CopyIn a tar archive into /workspace/input
	var inTar bytes.Buffer
	tw := tar.NewWriter(&inTar)
	payload := []byte("hello from host tar\n")
	if err := tw.WriteHeader(&tar.Header{
		Name: "greeting.txt",
		Mode: 0o644,
		Size: int64(len(payload)),
	}); err != nil {
		t.Fatalf("tar header: %v", err)
	}
	if _, err := tw.Write(payload); err != nil {
		t.Fatalf("tar write: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}

	dest := "/workspace/input"
	ciStream, err := pluginClient.CopyIn(ctx)
	if err != nil {
		t.Fatalf("CopyIn: %v", err)
	}
	if err := ciStream.Send(&pluginv1alpha.CopyInChunk{EnvironmentId: &envID, DestPath: &dest}); err != nil {
		t.Fatalf("CopyIn header: %v", err)
	}
	if err := ciStream.Send(&pluginv1alpha.CopyInChunk{Data: inTar.Bytes()}); err != nil {
		t.Fatalf("CopyIn data: %v", err)
	}
	if _, err := ciStream.CloseAndRecv(); err != nil {
		t.Fatalf("CopyIn close: %v", err)
	}

	// 6. Exec: verify workdir, env escaping, copied file, stderr, localhost service container, and output creation.
	stdout, stderr, code := runExec(t, ctx, pluginClient, &pluginv1alpha.ExecRequest{
		EnvironmentId: envID,
		Workdir:       "/workspace/input",
		Env: map[string]string{
			"GREETING": "hi 'quoted' $literal",
		},
		Command: []string{
			"/bin/sh", "-ec",
			`pwd; cat greeting.txt; printf '%s\n' "$GREETING"; echo "stderr-msg" >&2; mkdir -p /workspace/out; printf 'result=%s\n' "$GREETING" > /workspace/out/result.txt; for i in 1 2 3 4 5 6 7 8 9 10; do wget -qO- http://127.0.0.1:80/ >/dev/null 2>&1 && echo "service-ok" && exit 0; sleep 1; done; echo "service-unreachable" >&2; exit 1`,
		},
	})
	if code != 0 {
		t.Fatalf("Exec failed (code=%d): stdout=%q stderr=%q", code, stdout, stderr)
	}
	for _, want := range []string{"/workspace/input", "hello from host tar", "hi 'quoted' $literal", "service-ok"} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout)
		}
	}
	if !strings.Contains(stderr, "stderr-msg") {
		t.Fatalf("stderr missing 'stderr-msg': %q", stderr)
	}

	// 7. Exec non-zero exit code propagation.
	_, _, exitCode := runExec(t, ctx, pluginClient, &pluginv1alpha.ExecRequest{
		EnvironmentId: envID,
		Command:       []string{"/bin/sh", "-c", "exit 42"},
	})
	if exitCode != 42 {
		t.Fatalf("expected exit code 42, got %d", exitCode)
	}

	// 8. CopyOut /workspace/out/result.txt and verify tar contents.
	coStream, err := pluginClient.CopyOut(ctx, &pluginv1alpha.CopyOutRequest{
		EnvironmentId: envID,
		SrcPath:       "/workspace/out/result.txt",
	})
	if err != nil {
		t.Fatalf("CopyOut: %v", err)
	}
	var outTar bytes.Buffer
	for {
		chunk, rErr := coStream.Recv()
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			t.Fatalf("CopyOut recv: %v", rErr)
		}
		outTar.Write(chunk.GetData())
	}
	tr := tar.NewReader(&outTar)
	hdr, err := tr.Next()
	if err != nil {
		t.Fatalf("CopyOut tar next: %v", err)
	}
	gotBytes, err := io.ReadAll(tr)
	if err != nil {
		t.Fatalf("CopyOut tar read: %v", err)
	}
	if hdr.Name != "result.txt" || string(gotBytes) != "result=hi 'quoted' $literal\n" {
		t.Fatalf("CopyOut got (%q, %q)", hdr.Name, string(gotBytes))
	}

	// 9. CopyOut missing path -> codes.NotFound.
	missStream, err := pluginClient.CopyOut(ctx, &pluginv1alpha.CopyOutRequest{
		EnvironmentId: envID,
		SrcPath:       "/workspace/does-not-exist",
	})
	if err != nil {
		t.Fatalf("CopyOut missing: %v", err)
	}
	_, missErr := missStream.Recv()
	if status.Code(missErr) != codes.NotFound {
		t.Fatalf("expected codes.NotFound for missing path, got %v", missErr)
	}

	// 10. Remove and verify Pod deletion.
	if _, err := pluginClient.Remove(ctx, &pluginv1alpha.RemoveRequest{EnvironmentId: envID}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		pods, listErr := client.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
			LabelSelector: k8s.EnvIDLabel + "=" + envID,
		})
		if listErr == nil && len(pods.Items) == 0 {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("pod for env %s was not deleted within timeout", envID)
}

func runExec(t *testing.T, ctx context.Context, client pluginv1alpha.BackendPluginClient, req *pluginv1alpha.ExecRequest) (string, string, int32) {
	t.Helper()
	stream, err := client.Exec(ctx, req)
	if err != nil {
		t.Fatalf("Exec call: %v", err)
	}
	var stdout, stderr bytes.Buffer
	var code int32 = -1
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Exec recv: %v", err)
		}
		if d := msg.GetData(); d != nil {
			if d.GetStream() == pluginv1alpha.DataChunk_STDOUT {
				stdout.Write(d.GetData())
			} else {
				stderr.Write(d.GetData())
			}
		}
		if f := msg.GetExecFailed(); f != nil {
			t.Fatalf("ExecFailed: %s", f.GetErrorMessage())
		}
		if c := msg.GetExecComplete(); c != nil {
			code = c.GetExitCode()
		}
	}
	return stdout.String(), stderr.String(), code
}
