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
| `buildkit_host` | `""` | Remote BuildKit endpoint (e.g. `tcp://buildkitd.forgejo-ci-buildkit.svc.cluster.local:1234`); automatically configures `BUILDKIT_HOST`, `DOCKER_BUILDKIT=1`, writable `DOCKER_CONFIG=/workspace/.docker`, and a default `remote` Docker Buildx builder in every job Pod |
| `buildx_builder_name` | `k8s-buildkit` | Name of the pre-configured remote Docker Buildx builder when `buildkit_host` is set |

### Building Docker / OCI Images (Remote Rootless BuildKit)

[`deploy/kubernetes/buildkit.yaml`](deploy/kubernetes/buildkit.yaml) deploys a standalone rootless `moby/buildkit:rootless` service in an isolated `forgejo-ci-buildkit` namespace (keeping `forgejo-ci` at `restricted` PSS and `forgejo-ci-jobs` at `baseline` PSS, with NetworkPolicies allowing only CI job Pods to reach TCP `1234`).

When `--buildkit-host` / `buildkit_host` is configured, every job Pod starts with `BUILDKIT_HOST`, `DOCKER_BUILDKIT=1`, `DOCKER_CONFIG=/workspace/.docker`, `BUILDX_BUILDER=k8s-buildkit`, and a pre-populated `remote` Buildx builder in `/workspace/.docker/buildx/`. Workflows can immediately run `docker buildx build --push ...` or `buildctl build ...` (and `docker login` writes to the writable `/workspace/.docker/config.json`) without DinD or privileged job Pods.

## AWS EC2 Bare-VM Plugin (`forgejo-aws-runner` + `forgejo-vm-agent`)

In addition to the Kubernetes Pod backend, this repository ships a standalone AWS EC2 bare-VM plugin (`cmd/forgejo-aws-runner`) and an ephemeral VM agent (`cmd/forgejo-vm-agent`):

```text
Forgejo Runner ──(Unix socket / plugin.v1alpha)──▶ forgejo-aws-runner
                                                       ▲
                                                       │ mTLS + reverse yamux tunnel
                                                       │ (EC2 dials back; zero inbound SG rules)
                                                       │
                                                 Ephemeral AWS EC2 VM
                                                 ├── forgejo-vm-agent (direct bare-VM exec, no Docker wrapper)
                                                 └── systemd WatchdogSec + FailureAction=poweroff-force
                                                       └── EC2 InstanceInitiatedShutdownBehavior=terminate
```

### Fail-Closed Lease Watchdog (Anti-Leak / Anti-Billing)
- **Renewable Lease Lock**: Every EC2 VM boots with an ephemeral mTLS client certificate and dials back to `forgejo-aws-runner`. The controller renews the VM's lease periodically (default every `20s`, TTL `90s`). `forgejo-vm-agent` only feeds `systemd` (`WATCHDOG=1`) while renewals succeed.
- **Automatic Self-Destruct**: If the controller crashes, loses connectivity, or `forgejo-vm-agent` itself crashes/OOMs, `systemd` triggers `FailureAction=poweroff-force` after `WatchdogSec`, and EC2 (`InstanceInitiatedShutdownBehavior=terminate`) automatically terminates the instance.
- **Hard Upper Bound + Reaper**: An independent OS-level `systemd-run` timer enforces `max_lifetime`, and `forgejo-aws-runner` periodically reaps any tagged orphan instances past `ForgejoExpiresAt`.
- **Bare-VM Execution**: Jobs execute directly on the VM (no nested Docker); workflow `services:` blocks are explicitly rejected (`InvalidArgument`).

### AWS Configuration (`backend_options` / `FJR_AWS_*`)

| Option | Default | Description |
| --- | --- | --- |
| `region` | AWS SDK default | AWS region |
| `ami` / `default_ami` | `""` | Target AMI ID (workflow `image` starting with `ami-` or matching `ami_map` is also resolved) |
| `ami_map` | `""` | Comma-separated `alias=ami-id` mappings |
| `instance_type` | `t3.medium` | EC2 instance type (Graviton families auto-infer `aarch64`) |
| `subnet_id` | `""` | Target VPC subnet ID |
| `security_group_ids` | `""` | Comma-separated security group IDs (outbound only) |
| `iam_instance_profile` | `""` | Optional IAM instance profile name |
| `spot` | `false` | Use one-time Spot instances |
| `root_volume_size_gb` / `root_volume_type` | AMI default / `gp3` | Optional root EBS volume override |
| `agent_url` / `agent_sha256` | `""` | Optional URL (+ SHA256) to fetch `forgejo-vm-agent` at boot if not pre-baked into the AMI |
| `startup_timeout` | `5m` | Max wait time for EC2 boot & agent dial-back |
| `lease_ttl` / `lease_renew_interval` | `90s` / `20s` | Fail-closed watchdog lease TTL and renewal heartbeat interval |
| `max_lifetime` | `6h` | Hard upper limit on VM lifetime regardless of renewals |
| `os` / `arch` | `Linux` / inferred | Target VM OS (`Linux` or `Windows`) and arch (`x86_64` / `aarch64`); Windows uses `<powershell>` user-data, `shutdown.exe /s /t 0 /f` fail-closed watchdog, and `C:\forgejo-runner\*` paths |
| `tags` | `""` | Comma-separated `key=value` extra EC2 tags |

## Development

```bash
go test -race ./...
go build ./cmd/forgejo-k8s-runner
go build ./cmd/forgejo-aws-runner
go build ./cmd/forgejo-vm-agent
GOOS=windows GOARCH=amd64 go build -o forgejo-vm-agent.exe ./cmd/forgejo-vm-agent
```

Example Kubernetes deployment manifests live under [`deploy/kubernetes/`](deploy/kubernetes/runner.yaml).
