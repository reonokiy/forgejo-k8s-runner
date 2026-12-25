# forgejo-k8s-runner

A Kubernetes-native execution backend plugin (`plugin.v1alpha`) for **Forgejo Runner v13.1+**.

Instead of running privileged Docker-in-Docker (DinD) sidecars, `forgejo-k8s-runner` listens on a local Unix socket (or TCP) as a gRPC plugin server and translates each Forgejo Actions job into an isolated, ephemeral Kubernetes Pod with co-located service containers.

## Architecture

```text
Forgejo Server  <──poll──>  forgejo-runner (v13.3+)
                                │  gRPC plugin.v1alpha (Unix socket)
                                ▼
                         forgejo-k8s-runner (native sidecar)
                                │  Kubernetes API (Pods + pods/exec)
                                ▼
                    forgejo-ci-jobs namespace
                    └── ephemeral Pod per job
                        ├── container: job (workspace + tmp emptyDirs)
                        └── containers: svc-* (workflow services: on localhost)
```

### Key Properties
- **No DinD / No privileged containers**: Job Pods run with `automountServiceAccountToken: false`, `enableServiceLinks: false`, `seccompProfile: RuntimeDefault`, `allowPrivilegeEscalation: false`, and `capabilities.drop: [ALL]` by default.
- **Namespace-scoped least privilege**: The plugin ServiceAccount only needs `pods` (`create/delete/get/list/watch`) and `pods/exec`, `pods/log` (`create/get`) inside the dedicated job namespace (`forgejo-ci-jobs`).
- **True Pod-per-Job isolation**: Every workflow job gets its own Pod, cgroup CPU/memory/ephemeral-storage limits, `activeDeadlineSeconds`, and NetworkPolicy isolation.
- **Service containers on `localhost`**: Workflow `services:` blocks are scheduled as co-located containers in the same Pod so they are reachable on `127.0.0.1:<port>`.
- **Streaming `Exec`, `CopyIn`, and `CopyOut`**: Uses Kubernetes SPDY `pods/exec` with POSIX `/bin/sh` wrappers and direct `io.Pipe` tar streaming (no buffering entire archives in RAM).

## Configuration (`backend_options`)

Server-wide defaults can be set via CLI flags (`--namespace`, `--cpu-limit`, etc.) or `FJR_*` environment variables, and overridden per label in `forgejo-runner`'s `config.yaml` under `container.plugins.<name>.options`:

| Option | Default | Description |
| --- | --- | --- |
| `namespace` | `forgejo-ci-jobs` | Target namespace for ephemeral job Pods |
| `service_account` | `""` | Optional ServiceAccount for job Pods |
| `default_image` | `docker.io/library/ubuntu:24.04` | Fallback image when a workflow specifies none |
| `image_pull_policy` | `IfNotPresent` | `Always`, `IfNotPresent`, or `Never` |
| `image_pull_secrets` | `""` | Comma-separated imagePullSecret names |
| `runtime_class` | `""` | Optional `runtimeClassName` (e.g. Kata / gVisor / `openshell-worker`) |
| `node_selector` | `""` | Comma-separated `key=value` node selector pairs |
| `cpu_request` / `cpu_limit` | `250m` / `2` | Job container CPU request & limit |
| `memory_request` / `memory_limit` | `512Mi` / `4Gi` | Job container memory request & limit |
| `ephemeral_storage_limit` | `10Gi` | Job container ephemeral-storage limit |
| `workspace_size_limit` | `8Gi` | `emptyDir` sizeLimit for `/workspace` |
| `tmp_size_limit` | `2Gi` | `emptyDir` sizeLimit for `/tmp` |
| `startup_timeout` | `5m` | Max time to wait for Pod scheduling & image pull |
| `run_as_non_root` | unset | Optional Pod `runAsNonRoot` (`true`/`false`) |
| `run_as_user` / `run_as_group` / `fs_group` | unset | Optional numeric UID/GID/FSGroup |
| `allow_privilege_escalation` | `false` | Job container `allowPrivilegeEscalation` |
| `automount_service_account_token` | `false` | Whether to mount a Kubernetes SA token in job Pods |
| `allow_cap_add` | `false` | Whether to honor `cap_add` from `CreateRequest` |

## Development

```bash
go test -race ./...
go build ./cmd/forgejo-k8s-runner
```

Example Kubernetes deployment manifests live under [`deploy/kubernetes/`](deploy/kubernetes/runner.yaml).
