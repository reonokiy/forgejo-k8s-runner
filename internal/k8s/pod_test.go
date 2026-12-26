package k8s

import (
	"strings"
	"testing"
	"time"

	"github.com/reonokiy/forgejo-k8s-runner/internal/config"
	pluginv1alpha "github.com/reonokiy/forgejo-k8s-runner/proto/v1alpha"
	corev1 "k8s.io/api/core/v1"
)

func TestBuildPodWithServicesAndOptions(t *testing.T) {
	defaults := config.NewDefaults()
	cfg, err := defaults.Resolve(map[string]string{
		"namespace":      "ci-jobs",
		"cpu_limit":      "4",
		"memory_limit":   "8Gi",
		"runtime_class":  "openshell-worker",
		"node_selector":  "node.nokiy.net/name=worker-1",
		"run_as_non_root": "true",
		"run_as_user":    "1000",
		"host_users":     "false",
	}, 30*time.Minute)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}

	pod, err := BuildPod(PodBuildInput{
		EnvID:      "fjr-0123456789abcdef",
		InstanceID: "runner-1",
		JobName:    "Build & Test (Go 1.27)",
		Image:      "golang:1.27",
		Services: []*pluginv1alpha.ServiceContainer{
			{
				Name:  "postgres",
				Image: "postgres:18",
				Env:   map[string]string{"POSTGRES_DB": "test"},
				Ports: []string{"5432:5432"},
			},
		},
		Config: cfg,
	})
	if err != nil {
		t.Fatalf("BuildPod: %v", err)
	}

	if pod.Namespace != "ci-jobs" {
		t.Fatalf("namespace = %q, want ci-jobs", pod.Namespace)
	}
	if len(pod.Name) > 63 {
		t.Fatalf("pod name too long (%d): %q", len(pod.Name), pod.Name)
	}
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Fatalf("expected automountServiceAccountToken=false")
	}
	if pod.Spec.HostUsers == nil || *pod.Spec.HostUsers {
		t.Fatalf("expected hostUsers=false, got %v", pod.Spec.HostUsers)
	}
	if pod.Spec.RuntimeClassName == nil || *pod.Spec.RuntimeClassName != "openshell-worker" {
		t.Fatalf("unexpected runtimeClassName: %v", pod.Spec.RuntimeClassName)
	}
	if pod.Spec.ActiveDeadlineSeconds == nil || *pod.Spec.ActiveDeadlineSeconds != 1800 {
		t.Fatalf("activeDeadlineSeconds = %v, want 1800", pod.Spec.ActiveDeadlineSeconds)
	}
	if len(pod.Spec.Containers) != 2 {
		t.Fatalf("containers = %d, want 2", len(pod.Spec.Containers))
	}
	svc := pod.Spec.Containers[1]
	if svc.Name != "svc-postgres" || len(svc.Ports) != 1 || svc.Ports[0].ContainerPort != 5432 || svc.Ports[0].Protocol != corev1.ProtocolTCP {
		t.Fatalf("unexpected service container: %+v", svc)
	}
}

func TestBuildWrappedCommandAndParseEnv(t *testing.T) {
	argv := BuildWrappedCommand("/workspace/repo", map[string]string{
		"FOO":            "bar'baz",
		"EMPTY":          "",
		"INPUT_NO-CACHE": "false",
		"-BADFLAG":       "ignored",
		"BAD=NAME":       "ignored",
	}, []string{"go", "test", "./..."})

	if len(argv) != 7 || argv[0] != "/bin/sh" || argv[1] != "-c" || argv[3] != "_" {
		t.Fatalf("unexpected wrapped argv: %#v", argv)
	}
	if !strings.Contains(argv[2], "exec env ") || !strings.Contains(argv[2], "'INPUT_NO-CACHE=false'") {
		t.Fatalf("expected exec env with hyphenated INPUT_NO-CACHE, got: %s", argv[2])
	}
	if strings.Contains(argv[2], "-BADFLAG") || strings.Contains(argv[2], "BAD=NAME") {
		t.Fatalf("expected invalid env names to be filtered, got: %s", argv[2])
	}
	if argv[4] != "go" || argv[5] != "test" || argv[6] != "./..." {
		t.Fatalf("command args altered: %#v", argv[4:])
	}

	parsed := ParseEnvOutput([]byte("PATH=/usr/bin\x00HOME=/root\x00MULTI=line1\nline2\x00PWD=/workspace\x00"))
	if parsed["PATH"] != "/usr/bin" || parsed["MULTI"] != "line1\nline2" {
		t.Fatalf("unexpected parsed env: %#v", parsed)
	}
	if _, hasPWD := parsed["PWD"]; hasPWD {
		t.Fatalf("expected PWD to be stripped")
	}
}

func TestResolveWorkdirAndBuildWrappedCommandRelative(t *testing.T) {
	tests := []struct {
		name    string
		workdir string
		env     map[string]string
		want    string
	}{
		{
			name:    "relative against GITHUB_WORKSPACE",
			workdir: "web",
			env:     map[string]string{"GITHUB_WORKSPACE": "/workspace/reonokiy/skymov"},
			want:    "/workspace/reonokiy/skymov/web",
		},
		{
			name:    "dot-relative nested path",
			workdir: "./packages/web/",
			env:     map[string]string{"GITHUB_WORKSPACE": "/workspace/reonokiy/skymov"},
			want:    "/workspace/reonokiy/skymov/packages/web",
		},
		{
			name:    "dot workdir resolves to workspace",
			workdir: ".",
			env:     map[string]string{"GITHUB_WORKSPACE": "/workspace/reonokiy/skymov"},
			want:    "/workspace/reonokiy/skymov",
		},
		{
			name:    "fallback to FORGEJO_WORKSPACE",
			workdir: "web",
			env:     map[string]string{"FORGEJO_WORKSPACE": "/workspace/org/repo"},
			want:    "/workspace/org/repo/web",
		},
		{
			name:    "absolute workdir preserved",
			workdir: "/tmp/custom",
			env:     map[string]string{"GITHUB_WORKSPACE": "/workspace/reonokiy/skymov"},
			want:    "/tmp/custom",
		},
		{
			name:    "relative without workspace env unchanged",
			workdir: "web",
			env:     map[string]string{"FOO": "bar"},
			want:    "web",
		},
		{
			name:    "empty workdir stays empty",
			workdir: "",
			env:     map[string]string{"GITHUB_WORKSPACE": "/workspace/reonokiy/skymov"},
			want:    "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ResolveWorkdir(tc.workdir, tc.env); got != tc.want {
				t.Fatalf("ResolveWorkdir(%q) = %q, want %q", tc.workdir, got, tc.want)
			}
		})
	}

	argv := BuildWrappedCommand("web", map[string]string{
		"GITHUB_WORKSPACE": "/workspace/reonokiy/skymov",
	}, []string{"pnpm", "build"})
	wantPrefix := "mkdir -p '/workspace/reonokiy/skymov/web' && cd '/workspace/reonokiy/skymov/web' && "
	if !strings.HasPrefix(argv[2], wantPrefix) {
		t.Fatalf("wrapped script = %q, want prefix %q", argv[2], wantPrefix)
	}
}

func TestBuildPodWithBuildKitConnector(t *testing.T) {
	defaults := config.NewDefaults()
	cfg, err := defaults.Resolve(map[string]string{
		"buildkit_host": "tcp://buildkitd.forgejo-ci-buildkit.svc.cluster.local:1234",
	}, 0)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}

	pod, err := BuildPod(PodBuildInput{
		EnvID:   "fjr-buildkit01",
		JobName: "build-image",
		Image:   "docker:cli",
		Config:  cfg,
	})
	if err != nil {
		t.Fatalf("BuildPod: %v", err)
	}

	job := pod.Spec.Containers[0]
	envMap := make(map[string]string, len(job.Env))
	for _, e := range job.Env {
		envMap[e.Name] = e.Value
	}

	wantEnv := map[string]string{
		"BUILDKIT_HOST":   "tcp://buildkitd.forgejo-ci-buildkit.svc.cluster.local:1234",
		"DOCKER_BUILDKIT": "1",
		"DOCKER_CONFIG":   DockerConfigPath,
		"BUILDX_BUILDER":  "k8s-buildkit",
	}
	for k, want := range wantEnv {
		if got := envMap[k]; got != want {
			t.Errorf("env %s = %q, want %q", k, got, want)
		}
	}

	if len(job.Command) != 3 {
		t.Fatalf("unexpected job command: %#v", job.Command)
	}
	script := job.Command[2]
	for _, substr := range []string{
		"/workspace/.docker/buildx/instances",
		"/workspace/.docker/buildx/instances/k8s-buildkit",
		"/workspace/.docker/buildx/current",
		`"Driver":"remote"`,
		`"Endpoint":"tcp://buildkitd.forgejo-ci-buildkit.svc.cluster.local:1234"`,
	} {
		if !strings.Contains(script, substr) {
			t.Errorf("startup script missing %q:\n%s", substr, script)
		}
	}
}

func TestBuildPodWithoutBuildKitConnector(t *testing.T) {
	defaults := config.NewDefaults()
	cfg, err := defaults.Resolve(nil, 0)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}

	pod, err := BuildPod(PodBuildInput{
		EnvID:   "fjr-nobuildkit",
		JobName: "unit-test",
		Image:   "golang:1.27",
		Config:  cfg,
	})
	if err != nil {
		t.Fatalf("BuildPod: %v", err)
	}

	job := pod.Spec.Containers[0]
	if len(job.Env) != 0 {
		t.Fatalf("expected no default env vars without buildkit_host, got %+v", job.Env)
	}
	if strings.Contains(job.Command[2], "buildx") {
		t.Fatalf("unexpected buildx setup in startup script: %s", job.Command[2])
	}
}

func TestBuildPodWithDefaultCapAdd(t *testing.T) {
	defaults := config.NewDefaults()
	cfg, err := defaults.Resolve(map[string]string{
		"default_cap_add": "CHOWN,DAC_OVERRIDE,SETUID,CHOWN",
	}, 0)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}

	pod, err := BuildPod(PodBuildInput{
		EnvID:   "fjr-caps01",
		JobName: "apt-job",
		Image:   "ubuntu:24.04",
		Config:  cfg,
	})
	if err != nil {
		t.Fatalf("BuildPod: %v", err)
	}

	caps := pod.Spec.Containers[0].SecurityContext.Capabilities
	if len(caps.Drop) != 1 || caps.Drop[0] != "ALL" {
		t.Fatalf("drop = %v, want [ALL]", caps.Drop)
	}
	wantAdd := []corev1.Capability{"CHOWN", "DAC_OVERRIDE", "SETUID"}
	if len(caps.Add) != len(wantAdd) {
		t.Fatalf("add = %v, want %v", caps.Add, wantAdd)
	}
	for i, w := range wantAdd {
		if caps.Add[i] != w {
			t.Fatalf("add[%d] = %q, want %q", i, caps.Add[i], w)
		}
	}
}

func TestBuildPodWithNixCache(t *testing.T) {
	defaults := config.NewDefaults()
	cfg, err := defaults.Resolve(map[string]string{
		"nix_substituters":        "http://ncps.nix-cache.svc.cluster.local:8501, http://attic.nix-cache.svc.cluster.local:8080/main",
		"nix_trusted_public_keys": "cache.nixos.org-1:6NCHdD59X431o0gWypbMrAURkbJ16ZPMQFGspcDShjY=, nix-community.cachix.org-1:mB9FSh9qf2dCimDSUo8Zy7bkq5CX+/rkCWyvRCYg3Fs=",
	}, 0)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}

	pod, err := BuildPod(PodBuildInput{
		EnvID:   "fjr-nix01",
		JobName: "nix-build",
		Image:   "nixos/nix:latest",
		Config:  cfg,
	})
	if err != nil {
		t.Fatalf("BuildPod: %v", err)
	}

	job := pod.Spec.Containers[0]
	envMap := make(map[string]string, len(job.Env))
	for _, e := range job.Env {
		envMap[e.Name] = e.Value
	}
	if got := envMap["NIX_USER_CONF_FILES"]; got != "/workspace/.nix/nix.conf" {
		t.Fatalf("NIX_USER_CONF_FILES = %q, want /workspace/.nix/nix.conf", got)
	}

	script := job.Command[2]
	for _, substr := range []string{
		"/workspace/.nix",
		"/workspace/.nix/nix.conf",
		"extra-substituters = http://ncps.nix-cache.svc.cluster.local:8501 http://attic.nix-cache.svc.cluster.local:8080/main",
		"extra-trusted-public-keys = cache.nixos.org-1:6NCHdD59X431o0gWypbMrAURkbJ16ZPMQFGspcDShjY= nix-community.cachix.org-1:mB9FSh9qf2dCimDSUo8Zy7bkq5CX+/rkCWyvRCYg3Fs=",
	} {
		if !strings.Contains(script, substr) {
			t.Errorf("startup script missing %q:\n%s", substr, script)
		}
	}
}
