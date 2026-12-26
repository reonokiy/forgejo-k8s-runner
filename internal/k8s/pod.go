package k8s

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/reonokiy/forgejo-k8s-runner/internal/config"
	pluginv1alpha "github.com/reonokiy/forgejo-k8s-runner/proto/v1alpha"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	ManagedByLabel  = "app.kubernetes.io/managed-by"
	ManagedByValue  = "forgejo-k8s-runner"
	EnvIDLabel      = "forgejo-k8s-runner/env-id"
	InstanceIDLabel = "forgejo-k8s-runner/instance-id"

	JobContainerName = "job"
	RootPath         = "/workspace"
	ActPath          = "/workspace/.act"
	ToolCachePath    = "/workspace/.toolcache"
	DockerConfigPath = "/workspace/.docker"
	NixConfigPath    = "/workspace/.nix"
	TempPath         = "/tmp"
)

// PodBuildInput captures all inputs required to construct a job Pod.
type PodBuildInput struct {
	EnvID      string
	InstanceID string
	JobName    string
	Image      string
	LabelArg   string
	CapAdd     []string
	CapDrop    []string
	Services   []*pluginv1alpha.ServiceContainer
	Config     config.PodConfig
}

// BuildPod constructs a Kubernetes-native Pod for a single Forgejo Actions job.
// Service containers are attached as co-located containers in the same Pod so
// they are reachable via localhost on their declared ports without DinD.
func BuildPod(in PodBuildInput) (*corev1.Pod, error) {
	image := strings.TrimSpace(in.Image)
	if image == "" {
		image = strings.TrimSpace(in.LabelArg)
	}
	if image == "" {
		image = in.Config.DefaultImage
	}
	if image == "" {
		return nil, fmt.Errorf("no job image specified and no default_image configured")
	}

	podName := MakePodName(in.JobName, in.EnvID)

	automount := in.Config.AutomountSAToken
	enableServiceLinks := false

	podSec := &corev1.PodSecurityContext{
		RunAsNonRoot: in.Config.RunAsNonRoot,
		RunAsUser:    in.Config.RunAsUser,
		RunAsGroup:   in.Config.RunAsGroup,
		FSGroup:      in.Config.FSGroup,
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}

	allowPrivEsc := in.Config.AllowPrivEscalation
	jobCaps := buildCapabilities(in.CapAdd, in.CapDrop, in.Config.AllowCapAdd, in.Config.DefaultCapAdd)
	jobEnv, buildkitInitCmd, err := buildKitContainerSetup(in.Config.BuildKitHost, in.Config.BuildxBuilderName)
	if err != nil {
		return nil, err
	}
	nixEnv, nixInitCmd := nixCacheContainerSetup(in.Config.NixSubstituters, in.Config.NixTrustedPublicKeys)
	jobEnv = append(jobEnv, nixEnv...)

	startupScript := fmt.Sprintf("mkdir -p %s %s %s", RootPath, ActPath, ToolCachePath)
	if buildkitInitCmd != "" {
		startupScript += " && " + buildkitInitCmd
	}
	if nixInitCmd != "" {
		startupScript += " && " + nixInitCmd
	}
	startupScript += " && trap 'exit 0' TERM INT; while :; do sleep 3600 & wait $!; done"

	jobContainer := corev1.Container{
		Name:            JobContainerName,
		Image:           image,
		ImagePullPolicy: in.Config.ImagePullPolicy,
		Env:             jobEnv,
		// POSIX /bin/sh keep-alive that exits immediately on SIGTERM/SIGINT and
		// works identically on BusyBox, Alpine, Debian, and Ubuntu images.
		Command: []string{
			"/bin/sh",
			"-c",
			startupScript,
		},
		WorkingDir: RootPath,
		Resources:  in.Config.Resources,
		VolumeMounts: []corev1.VolumeMount{
			{Name: "workspace", MountPath: RootPath},
			{Name: "tmp", MountPath: TempPath},
		},
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: &allowPrivEsc,
			Capabilities:             jobCaps,
		},
	}

	containers := make([]corev1.Container, 0, 1+len(in.Services))
	containers = append(containers, jobContainer)

	for i, svc := range in.Services {
		c, err := buildServiceContainer(i, svc, in.Config)
		if err != nil {
			return nil, fmt.Errorf("service %q: %w", svc.GetName(), err)
		}
		containers = append(containers, c)
	}

	var pullSecrets []corev1.LocalObjectReference
	for _, s := range in.Config.ImagePullSecrets {
		pullSecrets = append(pullSecrets, corev1.LocalObjectReference{Name: s})
	}

	labels := map[string]string{
		ManagedByLabel: ManagedByValue,
		EnvIDLabel:     in.EnvID,
	}
	if in.InstanceID != "" {
		labels[InstanceIDLabel] = sanitizeLabelValue(in.InstanceID)
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: in.Config.Namespace,
			Labels:    labels,
			Annotations: map[string]string{
				"forgejo-k8s-runner/job-name": in.JobName,
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                corev1.RestartPolicyNever,
			ServiceAccountName:           in.Config.ServiceAccount,
			AutomountServiceAccountToken: &automount,
			EnableServiceLinks:           &enableServiceLinks,
			HostUsers:                    in.Config.HostUsers,
			ImagePullSecrets:             pullSecrets,
			NodeSelector:                 in.Config.NodeSelector,
			SecurityContext:              podSec,
			Containers:                   containers,
			Volumes: []corev1.Volume{
				{
					Name: "workspace",
					VolumeSource: corev1.VolumeSource{
						EmptyDir: &corev1.EmptyDirVolumeSource{
							SizeLimit: in.Config.WorkspaceSizeLimit,
						},
					},
				},
				{
					Name: "tmp",
					VolumeSource: corev1.VolumeSource{
						EmptyDir: &corev1.EmptyDirVolumeSource{
							SizeLimit: in.Config.TmpSizeLimit,
						},
					},
				},
			},
		},
	}

	if in.Config.RuntimeClassName != "" {
		rc := in.Config.RuntimeClassName
		pod.Spec.RuntimeClassName = &rc
	}
	if in.Config.ActiveDeadlineSeconds > 0 {
		d := in.Config.ActiveDeadlineSeconds
		pod.Spec.ActiveDeadlineSeconds = &d
	}

	return pod, nil
}

func buildServiceContainer(idx int, svc *pluginv1alpha.ServiceContainer, cfg config.PodConfig) (corev1.Container, error) {
	if strings.TrimSpace(svc.GetImage()) == "" {
		return corev1.Container{}, fmt.Errorf("empty service image")
	}

	name := sanitizeDNS1123("svc-" + svc.GetName())
	if name == "svc" || name == "" {
		name = fmt.Sprintf("svc-%d", idx)
	}
	if len(name) > 63 {
		name = strings.TrimRight(name[:63], "-")
	}

	envKeys := make([]string, 0, len(svc.GetEnv()))
	for k := range svc.GetEnv() {
		envKeys = append(envKeys, k)
	}
	sort.Strings(envKeys)

	envVars := make([]corev1.EnvVar, 0, len(envKeys))
	for _, k := range envKeys {
		envVars = append(envVars, corev1.EnvVar{Name: k, Value: svc.GetEnv()[k]})
	}

	var ports []corev1.ContainerPort
	for _, spec := range svc.GetPorts() {
		p, err := parseServicePort(spec)
		if err != nil {
			return corev1.Container{}, err
		}
		ports = append(ports, p)
	}

	allowPrivEsc := cfg.AllowPrivEscalation
	return corev1.Container{
		Name:            name,
		Image:           svc.GetImage(),
		ImagePullPolicy: cfg.ImagePullPolicy,
		Env:             envVars,
		Ports:           ports,
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: &allowPrivEsc,
		},
	}, nil
}

// parseServicePort parses Docker-style port specs ("5432", "5432:5432", "6379/tcp").
func parseServicePort(raw string) (corev1.ContainerPort, error) {
	raw = strings.TrimSpace(raw)
	proto := corev1.ProtocolTCP
	if base, p, ok := strings.Cut(raw, "/"); ok {
		raw = base
		switch strings.ToUpper(p) {
		case "TCP":
			proto = corev1.ProtocolTCP
		case "UDP":
			proto = corev1.ProtocolUDP
		default:
			return corev1.ContainerPort{}, fmt.Errorf("unsupported port protocol %q", p)
		}
	}
	// If host:container is given, take container port (all pod containers share localhost).
	if _, containerPart, ok := strings.Cut(raw, ":"); ok {
		raw = containerPart
	}
	num, err := strconv.Atoi(raw)
	if err != nil || num <= 0 || num > 65535 {
		return corev1.ContainerPort{}, fmt.Errorf("invalid port %q", raw)
	}
	return corev1.ContainerPort{
		ContainerPort: int32(num),
		Protocol:      proto,
	}, nil
}

func buildCapabilities(capAdd, capDrop []string, allowCapAdd bool, defaultCapAdd []string) *corev1.Capabilities {
	caps := &corev1.Capabilities{}
	if len(capDrop) > 0 {
		for _, c := range capDrop {
			caps.Drop = append(caps.Drop, corev1.Capability(c))
		}
	} else {
		caps.Drop = []corev1.Capability{"ALL"}
	}
	seen := make(map[string]struct{})
	addCap := func(c string) {
		c = strings.TrimSpace(c)
		if c == "" {
			return
		}
		if _, ok := seen[c]; ok {
			return
		}
		seen[c] = struct{}{}
		caps.Add = append(caps.Add, corev1.Capability(c))
	}
	for _, c := range defaultCapAdd {
		addCap(c)
	}
	if allowCapAdd {
		for _, c := range capAdd {
			addCap(c)
		}
	}
	return caps
}

// NewEnvID generates a DNS-1123-safe unique environment identifier.
func NewEnvID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "fjr-" + hex.EncodeToString(b[:])
}

// MakePodName produces a valid DNS-1123 pod name (<= 63 chars).
func MakePodName(jobName, envID string) string {
	cleanJob := sanitizeDNS1123(jobName)
	suffix := sanitizeDNS1123(envID)
	if suffix == "" {
		suffix = NewEnvID()
	}
	if cleanJob == "" {
		if len(suffix) > 63 {
			return strings.TrimRight(suffix[:63], "-")
		}
		return suffix
	}
	maxPrefix := 63 - len(suffix) - 1
	if maxPrefix < 4 {
		return suffix[:min(63, len(suffix))]
	}
	if len(cleanJob) > maxPrefix {
		cleanJob = strings.TrimRight(cleanJob[:maxPrefix], "-")
	}
	return cleanJob + "-" + suffix
}

func sanitizeDNS1123(s string) string {
	s = strings.ToLower(s)
	var b strings.Builder
	prevDash := false
	for _, r := range s {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			prevDash = false
		case !prevDash && b.Len() > 0:
			b.WriteByte('-')
			prevDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

func sanitizeLabelValue(s string) string {
	out := sanitizeDNS1123(s)
	if len(out) > 63 {
		out = strings.TrimRight(out[:63], "-")
	}
	return out
}

type buildxNodeGroup struct {
	Name    string       `json:"Name"`
	Driver  string       `json:"Driver"`
	Nodes   []buildxNode `json:"Nodes"`
	Dynamic bool         `json:"Dynamic"`
}

type buildxNode struct {
	Name       string            `json:"Name"`
	Endpoint   string            `json:"Endpoint"`
	Platforms  []string          `json:"Platforms"`
	Flags      []string          `json:"Flags"`
	ConfigFile string            `json:"ConfigFile"`
	DriverOpts map[string]string `json:"DriverOpts"`
}

type buildxCurrent struct {
	Key    string `json:"Key"`
	Name   string `json:"Name"`
	Global bool   `json:"Global"`
}

// buildKitContainerSetup returns default env vars and a POSIX /bin/sh snippet that
// pre-populates a writable Docker Buildx remote builder pointing to buildkitHost.
// Both `buildctl` (via BUILDKIT_HOST) and `docker buildx` (via DOCKER_CONFIG +
// BUILDX_BUILDER) work out of the box without a local Docker daemon or privileges.
func buildKitContainerSetup(buildkitHost, builderName string) ([]corev1.EnvVar, string, error) {
	host := strings.TrimSpace(buildkitHost)
	if host == "" {
		return nil, "", nil
	}
	name := sanitizeDNS1123(builderName)
	if name == "" {
		name = "k8s-buildkit"
	}

	instanceBytes, err := json.Marshal(buildxNodeGroup{
		Name:   name,
		Driver: "remote",
		Nodes: []buildxNode{
			{
				Name:     name + "0",
				Endpoint: host,
			},
		},
		Dynamic: false,
	})
	if err != nil {
		return nil, "", fmt.Errorf("marshal buildx instance config: %w", err)
	}

	currentBytes, err := json.Marshal(buildxCurrent{
		Key:    "",
		Name:   name,
		Global: true,
	})
	if err != nil {
		return nil, "", fmt.Errorf("marshal buildx current config: %w", err)
	}

	env := []corev1.EnvVar{
		{Name: "BUILDKIT_HOST", Value: host},
		{Name: "DOCKER_BUILDKIT", Value: "1"},
		{Name: "DOCKER_CONFIG", Value: DockerConfigPath},
		{Name: "BUILDX_BUILDER", Value: name},
	}

	instancesDir := DockerConfigPath + "/buildx/instances"
	instanceFile := instancesDir + "/" + name
	currentFile := DockerConfigPath + "/buildx/current"

	initCmd := fmt.Sprintf(
		"mkdir -p %s && printf '%%s\\n' %s > %s && printf '%%s\\n' %s > %s",
		ShellQuote(instancesDir),
		ShellQuote(string(instanceBytes)),
		ShellQuote(instanceFile),
		ShellQuote(string(currentBytes)),
		ShellQuote(currentFile),
	)
	return env, initCmd, nil
}

// nixCacheContainerSetup returns env vars and a POSIX /bin/sh snippet that
// writes a writable Nix user config file containing extra-substituters and
// extra-trusted-public-keys and points NIX_USER_CONF_FILES to it.
// Using NIX_USER_CONF_FILES avoids clobbering workflow-defined NIX_CONFIG vars
// while automatically accelerating any Nix invocation inside the job pod.
func nixCacheContainerSetup(substituters, trustedKeys []string) ([]corev1.EnvVar, string) {
	subs := compactTrimmed(substituters)
	keys := compactTrimmed(trustedKeys)
	if len(subs) == 0 && len(keys) == 0 {
		return nil, ""
	}

	var lines []string
	if len(subs) > 0 {
		lines = append(lines, "extra-substituters = "+strings.Join(subs, " "))
	}
	if len(keys) > 0 {
		lines = append(lines, "extra-trusted-public-keys = "+strings.Join(keys, " "))
	}
	confContent := strings.Join(lines, "\n")
	confFile := NixConfigPath + "/nix.conf"

	env := []corev1.EnvVar{
		{Name: "NIX_USER_CONF_FILES", Value: confFile},
	}
	initCmd := fmt.Sprintf(
		"mkdir -p %s && printf '%%s\\n' %s > %s",
		ShellQuote(NixConfigPath),
		ShellQuote(confContent),
		ShellQuote(confFile),
	)
	return env, initCmd
}

func compactTrimmed(items []string) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}
