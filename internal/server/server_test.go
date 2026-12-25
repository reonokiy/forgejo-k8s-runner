package server

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"

	"github.com/reonokiy/forgejo-k8s-runner/internal/config"
	"github.com/reonokiy/forgejo-k8s-runner/internal/k8s"
	pluginv1alpha "github.com/reonokiy/forgejo-k8s-runner/proto/v1alpha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

type fakeExecutor struct {
	copiedIn map[string][]byte
	filesOut map[string][]byte
	exitCode int32
}

func (f *fakeExecutor) Exec(_ context.Context, _, _, _ string, opts k8s.ExecOptions) (int32, error) {
	_, _ = opts.Stdout.Write([]byte("hello from pod\n"))
	_, _ = opts.Stderr.Write([]byte("warn line\n"))
	return f.exitCode, nil
}

func (f *fakeExecutor) CopyIn(_ context.Context, _, _, _, destPath string, tarStream io.Reader) error {
	data, err := io.ReadAll(tarStream)
	if err != nil {
		return err
	}
	if f.copiedIn == nil {
		f.copiedIn = make(map[string][]byte)
	}
	f.copiedIn[destPath] = data
	return nil
}

func (f *fakeExecutor) CopyOut(_ context.Context, _, _, _, srcPath string, tarWriter io.Writer) (bool, error) {
	data, ok := f.filesOut[srcPath]
	if !ok {
		return false, nil
	}
	_, err := tarWriter.Write(data)
	return true, err
}

func (f *fakeExecutor) ReadImageEnv(_ context.Context, _, _, _ string) (map[string]string, error) {
	return map[string]string{"PATH": "/usr/local/bin:/usr/bin:/bin"}, nil
}

func startTestServer(t *testing.T, exec k8s.Executor) (pluginv1alpha.BackendPluginClient, grpc_health_v1.HealthClient, *fake.Clientset) {
	t.Helper()
	cs := fake.NewSimpleClientset()
	// Mark newly created pods as immediately Running so Start completes deterministically.
	cs.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		pod := action.(k8stesting.CreateAction).GetObject().(*corev1.Pod).DeepCopy()
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name:  k8s.JobContainerName,
				Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			},
		}
		err := cs.Tracker().Add(pod)
		return true, pod, err
	})

	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := grpc.NewServer()
	srv := New(Options{
		Client:     cs,
		Executor:   exec,
		Defaults:   config.NewDefaults(),
		InstanceID: "test-instance",
	})
	srv.Register(grpcSrv)

	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(func() {
		grpcSrv.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return pluginv1alpha.NewBackendPluginClient(conn), grpc_health_v1.NewHealthClient(conn), cs
}

func TestFullLifecycle(t *testing.T) {
	exec := &fakeExecutor{
		filesOut: map[string][]byte{"/workspace/out.txt": []byte("tar-bytes")},
		exitCode: 0,
	}
	client, healthClient, cs := startTestServer(t, exec)
	ctx := context.Background()

	// Health check
	hResp, err := healthClient.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil || hResp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("health check failed: resp=%v err=%v", hResp, err)
	}

	// Capabilities
	caps, err := client.Capabilities(ctx, &pluginv1alpha.CapabilitiesRequest{})
	if err != nil || caps.GetName() != "kubernetes" {
		t.Fatalf("capabilities = %v, err = %v", caps, err)
	}

	// Create
	created, err := client.Create(ctx, &pluginv1alpha.CreateRequest{
		Image: "golang:1.27",
		Name:  "unit-test",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	envID := created.GetEnvironmentId()

	// Start
	startStream, err := client.Start(ctx, &pluginv1alpha.StartRequest{EnvironmentId: envID})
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
		if sc := msg.GetStartComplete(); sc != nil {
			gotComplete = true
			if sc.GetImageEnv()["PATH"] == "" {
				t.Fatalf("expected PATH in image_env")
			}
		}
	}
	if !gotComplete {
		t.Fatalf("missing StartComplete message")
	}

	// Exec
	execStream, err := client.Exec(ctx, &pluginv1alpha.ExecRequest{
		EnvironmentId: envID,
		Command:       []string{"echo", "hi"},
		Workdir:       "/workspace",
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	var stdout, stderr bytes.Buffer
	var exitCode int32 = -1
	for {
		msg, rErr := execStream.Recv()
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			t.Fatalf("Exec recv: %v", rErr)
		}
		if d := msg.GetData(); d != nil {
			if d.GetStream() == pluginv1alpha.DataChunk_STDOUT {
				stdout.Write(d.GetData())
			} else {
				stderr.Write(d.GetData())
			}
		}
		if c := msg.GetExecComplete(); c != nil {
			exitCode = c.GetExitCode()
		}
	}
	if exitCode != 0 || stdout.String() != "hello from pod\n" || stderr.String() != "warn line\n" {
		t.Fatalf("exec result: code=%d stdout=%q stderr=%q", exitCode, stdout.String(), stderr.String())
	}

	// CopyIn
	dest := "/workspace/.act"
	ciStream, err := client.CopyIn(ctx)
	if err != nil {
		t.Fatalf("CopyIn: %v", err)
	}
	if err := ciStream.Send(&pluginv1alpha.CopyInChunk{EnvironmentId: &envID, DestPath: &dest}); err != nil {
		t.Fatalf("CopyIn header: %v", err)
	}
	if err := ciStream.Send(&pluginv1alpha.CopyInChunk{Data: []byte("payload")}); err != nil {
		t.Fatalf("CopyIn data: %v", err)
	}
	if _, err := ciStream.CloseAndRecv(); err != nil {
		t.Fatalf("CopyIn close: %v", err)
	}
	if string(exec.copiedIn[dest]) != "payload" {
		t.Fatalf("copiedIn = %q, want payload", string(exec.copiedIn[dest]))
	}

	// CopyIn protocol violation: environment_id on second chunk must fail with InvalidArgument
	badStream, err := client.CopyIn(ctx)
	if err != nil {
		t.Fatalf("CopyIn bad: %v", err)
	}
	_ = badStream.Send(&pluginv1alpha.CopyInChunk{EnvironmentId: &envID, DestPath: &dest})
	_ = badStream.Send(&pluginv1alpha.CopyInChunk{EnvironmentId: &envID, Data: []byte("oops")})
	_, badErr := badStream.CloseAndRecv()
	if status.Code(badErr) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument on duplicate envID, got %v", badErr)
	}

	// CopyOut existing file
	coStream, err := client.CopyOut(ctx, &pluginv1alpha.CopyOutRequest{
		EnvironmentId: envID,
		SrcPath:       "/workspace/out.txt",
	})
	if err != nil {
		t.Fatalf("CopyOut: %v", err)
	}
	var outBuf bytes.Buffer
	for {
		chunk, rErr := coStream.Recv()
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			t.Fatalf("CopyOut recv: %v", rErr)
		}
		outBuf.Write(chunk.GetData())
	}
	if outBuf.String() != "tar-bytes" {
		t.Fatalf("copyout = %q, want tar-bytes", outBuf.String())
	}

	// CopyOut missing file -> NotFound
	missingStream, err := client.CopyOut(ctx, &pluginv1alpha.CopyOutRequest{
		EnvironmentId: envID,
		SrcPath:       "/workspace/does-not-exist",
	})
	if err != nil {
		t.Fatalf("CopyOut missing: %v", err)
	}
	_, missErr := missingStream.Recv()
	if status.Code(missErr) != codes.NotFound {
		t.Fatalf("expected NotFound, got %v", missErr)
	}

	// Remove
	if _, err := client.Remove(ctx, &pluginv1alpha.RemoveRequest{EnvironmentId: envID}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	pods, err := cs.CoreV1().Pods("forgejo-ci-jobs").List(ctx, metav1.ListOptions{})
	if err != nil || len(pods.Items) != 0 {
		t.Fatalf("expected 0 pods after Remove, got %d (err=%v)", len(pods.Items), err)
	}
}
