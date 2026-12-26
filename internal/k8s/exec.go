package k8s

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"
)

// Executor runs commands and tar streams inside a running Kubernetes container.
// Abstracted as an interface so server logic can be thoroughly unit-tested.
type Executor interface {
	Exec(ctx context.Context, namespace, pod, container string, req ExecOptions) (int32, error)
	CopyIn(ctx context.Context, namespace, pod, container, destPath string, tarStream io.Reader) error
	CopyOut(ctx context.Context, namespace, pod, container, srcPath string, tarWriter io.Writer) (found bool, err error)
	ReadImageEnv(ctx context.Context, namespace, pod, container string) (map[string]string, error)
}

// ExecOptions describes a single command execution inside a container.
type ExecOptions struct {
	Command []string
	Env     map[string]string
	Workdir string
	Stdout  io.Writer
	Stderr  io.Writer
}

// SPDYExecutor implements Executor using Kubernetes pods/exec SPDY streaming.
type SPDYExecutor struct {
	client     kubernetes.Interface
	restConfig *rest.Config
}

// NewSPDYExecutor constructs an SPDYExecutor backed by client-go.
func NewSPDYExecutor(client kubernetes.Interface, restConfig *rest.Config) *SPDYExecutor {
	return &SPDYExecutor{
		client:     client,
		restConfig: restConfig,
	}
}

func (e *SPDYExecutor) stream(ctx context.Context, namespace, pod, container string, command []string, stdin io.Reader, stdout, stderr io.Writer) error {
	req := e.client.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(pod).
		Namespace(namespace).
		SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: container,
			Command:   command,
			Stdin:     stdin != nil,
			Stdout:    stdout != nil,
			Stderr:    stderr != nil,
			TTY:       false,
		}, scheme.ParameterCodec)

	exec, err := remotecommand.NewSPDYExecutor(e.restConfig, http.MethodPost, req.URL())
	if err != nil {
		return fmt.Errorf("init spdy executor: %w", err)
	}

	return exec.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:  stdin,
		Stdout: stdout,
		Stderr: stderr,
		Tty:    false,
	})
}

// Exec runs a command inside the container, applying workdir and env safely via POSIX /bin/sh.
// Returns (exitCode, nil) when the command ran and exited (even with non-zero status),
// or (0, err) if the exec mechanism itself failed.
func (e *SPDYExecutor) Exec(ctx context.Context, namespace, pod, container string, opts ExecOptions) (int32, error) {
	if len(opts.Command) == 0 {
		return 0, fmt.Errorf("empty command")
	}

	wrapped := BuildWrappedCommand(opts.Workdir, opts.Env, opts.Command)

	stdout := opts.Stdout
	if stdout == nil {
		stdout = io.Discard
	}
	stderr := opts.Stderr
	if stderr == nil {
		stderr = io.Discard
	}

	err := e.stream(ctx, namespace, pod, container, wrapped, nil, stdout, stderr)
	if err == nil {
		return 0, nil
	}

	var exitErr utilexec.ExitError
	if errors.As(err, &exitErr) {
		return int32(exitErr.ExitStatus()), nil
	}
	return 0, err
}

// CopyIn streams a tar archive directly into destPath inside the container.
func (e *SPDYExecutor) CopyIn(ctx context.Context, namespace, pod, container, destPath string, tarStream io.Reader) error {
	if strings.TrimSpace(destPath) == "" {
		return fmt.Errorf("destPath must not be empty")
	}

	var stderr bytes.Buffer
	// Use -o (--no-same-owner on GNU tar / don't restore uid:gid on BusyBox tar)
	// so extracting archives created by a non-root runner succeeds even when
	// CAP_CHOWN is dropped in the job container.
	cmd := []string{
		"/bin/sh",
		"-ec",
		`mkdir -p "$1" && tar -xof - -C "$1"`,
		"_",
		destPath,
	}

	err := e.stream(ctx, namespace, pod, container, cmd, tarStream, io.Discard, &stderr)
	if err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return fmt.Errorf("tar extract into %q: %s (%w)", destPath, msg, err)
		}
		return fmt.Errorf("tar extract into %q: %w", destPath, err)
	}
	return nil
}

// CopyOut archives srcPath inside the container and streams the tar bytes to tarWriter.
// Returns (false, nil) if srcPath does not exist inside the container.
func (e *SPDYExecutor) CopyOut(ctx context.Context, namespace, pod, container, srcPath string, tarWriter io.Writer) (bool, error) {
	if strings.TrimSpace(srcPath) == "" {
		return false, fmt.Errorf("srcPath must not be empty")
	}

	var stderr bytes.Buffer
	// Exit code 44 is our sentinel for ENOENT so the gRPC layer can return codes.NotFound.
	script := `
p="$1"
if [ ! -e "$p" ] && [ ! -L "$p" ]; then
  exit 44
fi
if [ -d "$p" ]; then
  exec tar -cf - -C "$p" .
else
  exec tar -cf - -C "$(dirname "$p")" "$(basename "$p")"
fi
`
	cmd := []string{"/bin/sh", "-ec", script, "_", srcPath}
	err := e.stream(ctx, namespace, pod, container, cmd, nil, tarWriter, &stderr)
	if err == nil {
		return true, nil
	}

	var exitErr utilexec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitStatus() == 44 {
		return false, nil
	}

	msg := strings.TrimSpace(stderr.String())
	if msg != "" {
		return true, fmt.Errorf("tar archive %q: %s (%w)", srcPath, msg, err)
	}
	return true, fmt.Errorf("tar archive %q: %w", srcPath, err)
}

// ReadImageEnv reads the container's default environment variables via `env -0` (falling back to `env`).
func (e *SPDYExecutor) ReadImageEnv(ctx context.Context, namespace, pod, container string) (map[string]string, error) {
	var stdout, stderr bytes.Buffer
	err := e.stream(ctx, namespace, pod, container, []string{"/bin/sh", "-c", "env -0 2>/dev/null || env"}, nil, &stdout, &stderr)
	if err != nil {
		return nil, fmt.Errorf("read image env: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return ParseEnvOutput(stdout.Bytes()), nil
}

// ResolveWorkdir resolves a relative workdir (such as workflow `working-directory: web`)
// against GITHUB_WORKSPACE (or FORGEJO_WORKSPACE) when present. Upstream forgejo-runner's
// plugin adapter passes step/defaults relative working-directory values verbatim, whereas
// the container's default WorkingDir is RootPath (/workspace), not the checked-out repo dir.
func ResolveWorkdir(workdir string, env map[string]string) string {
	if workdir == "" || strings.HasPrefix(workdir, "/") {
		return workdir
	}
	for _, key := range []string{"GITHUB_WORKSPACE", "FORGEJO_WORKSPACE"} {
		if base := strings.TrimSpace(env[key]); base != "" {
			return path.Join(base, workdir)
		}
	}
	return workdir
}

// BuildWrappedCommand constructs a POSIX /bin/sh invocation that sets working directory,
// exports environment variables safely, and execs the target argv with zero shell expansion.
func BuildWrappedCommand(workdir string, env map[string]string, command []string) []string {
	var script strings.Builder

	workdir = ResolveWorkdir(workdir, env)
	if workdir != "" {
		script.WriteString("mkdir -p ")
		script.WriteString(ShellQuote(workdir))
		script.WriteString(" && cd ")
		script.WriteString(ShellQuote(workdir))
		script.WriteString(" && ")
	}

	if len(env) > 0 {
		keys := make([]string, 0, len(env))
		for k := range env {
			if isValidEnvName(k) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		if len(keys) > 0 {
			script.WriteString("exec env ")
			for _, k := range keys {
				script.WriteString(ShellQuote(k + "=" + env[k]))
				script.WriteByte(' ')
			}
			script.WriteString(`"$@"`)
		} else {
			script.WriteString(`exec "$@"`)
		}
	} else {
		script.WriteString(`exec "$@"`)
	}

	argv := make([]string, 0, 4+len(command))
	argv = append(argv, "/bin/sh", "-c", script.String(), "_")
	argv = append(argv, command...)
	return argv
}

// ShellQuote wraps s in POSIX single quotes, escaping embedded single quotes.
func ShellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// ParseEnvOutput parses NUL-delimited (`env -0`) or newline-delimited (`env`) output.
func ParseEnvOutput(raw []byte) map[string]string {
	out := make(map[string]string)
	if len(raw) == 0 {
		return out
	}
	var entries [][]byte
	if bytes.IndexByte(raw, 0) >= 0 {
		entries = bytes.Split(raw, []byte{0})
	} else {
		entries = bytes.Split(raw, []byte{'\n'})
	}
	for _, entry := range entries {
		if len(entry) == 0 {
			continue
		}
		k, v, ok := strings.Cut(string(entry), "=")
		if !ok || k == "" {
			continue
		}
		// Skip ephemeral shell vars that shouldn't pollute image_env.
		if k == "PWD" || k == "SHLVL" || k == "_" {
			continue
		}
		out[k] = v
	}
	return out
}

func isValidEnvName(name string) bool {
	if name == "" || name[0] == '-' {
		return false
	}
	for i := 0; i < len(name); i++ {
		if name[i] == '=' || name[i] == 0 {
			return false
		}
	}
	return true
}
