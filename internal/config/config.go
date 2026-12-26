package config

import (
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// Defaults holds server-wide defaults for spawned CI job pods.
// Individual fields can be overridden per runner label via CreateRequest.backend_options.
type Defaults struct {
	Namespace             string
	ServiceAccount        string
	DefaultImage          string
	ImagePullPolicy       corev1.PullPolicy
	ImagePullSecrets      []string
	RuntimeClassName      string
	NodeSelector          map[string]string
	CPURequest            string
	CPULimit              string
	MemoryRequest         string
	MemoryLimit           string
	EphemeralStorageLimit string
	WorkspaceSizeLimit    string
	TmpSizeLimit          string
	StartupTimeout        time.Duration
	MaxActiveDeadline     time.Duration
	RunAsNonRoot          *bool
	RunAsUser             *int64
	RunAsGroup            *int64
	FSGroup               *int64
	HostUsers             *bool
	AllowPrivEscalation   bool
	AutomountSAToken      bool
	AllowCapAdd           bool
	DefaultCapAdd         []string
	BuildKitHost          string
	BuildxBuilderName     string
	NixSubstituters       []string
	NixTrustedPublicKeys  []string
}

// NewDefaults returns opinionated, Kubernetes-native defaults suitable for restricted clusters.
func NewDefaults() Defaults {
	return Defaults{
		Namespace:             "forgejo-ci-jobs",
		DefaultImage:          "docker.io/library/ubuntu:24.04",
		ImagePullPolicy:       corev1.PullIfNotPresent,
		CPURequest:            "250m",
		CPULimit:              "2",
		MemoryRequest:         "512Mi",
		MemoryLimit:           "4Gi",
		EphemeralStorageLimit: "10Gi",
		WorkspaceSizeLimit:    "8Gi",
		TmpSizeLimit:          "2Gi",
		StartupTimeout:        5 * time.Minute,
		MaxActiveDeadline:     6 * time.Hour,
		AllowPrivEscalation:   false,
		AutomountSAToken:      false,
		AllowCapAdd:           false,
		BuildxBuilderName:     "k8s-buildkit",
	}
}

// PodConfig is the resolved configuration for a single job environment.
type PodConfig struct {
	Namespace             string
	ServiceAccount        string
	DefaultImage          string
	ImagePullPolicy       corev1.PullPolicy
	ImagePullSecrets      []string
	RuntimeClassName      string
	NodeSelector          map[string]string
	Resources             corev1.ResourceRequirements
	WorkspaceSizeLimit    *resource.Quantity
	TmpSizeLimit          *resource.Quantity
	StartupTimeout        time.Duration
	ActiveDeadlineSeconds int64
	RunAsNonRoot          *bool
	RunAsUser             *int64
	RunAsGroup            *int64
	FSGroup               *int64
	HostUsers             *bool
	AllowPrivEscalation   bool
	AutomountSAToken      bool
	AllowCapAdd           bool
	DefaultCapAdd         []string
	BuildKitHost          string
	BuildxBuilderName     string
	NixSubstituters       []string
	NixTrustedPublicKeys  []string
}

// Resolve merges Defaults with per-label backend_options and an optional environment timeout.
func (d Defaults) Resolve(opts map[string]string, envTimeout time.Duration) (PodConfig, error) {
	merged := d
	merged.NodeSelector = maps.Clone(d.NodeSelector)
	if len(d.ImagePullSecrets) > 0 {
		merged.ImagePullSecrets = append([]string(nil), d.ImagePullSecrets...)
	}
	if len(d.DefaultCapAdd) > 0 {
		merged.DefaultCapAdd = append([]string(nil), d.DefaultCapAdd...)
	}
	if len(d.NixSubstituters) > 0 {
		merged.NixSubstituters = append([]string(nil), d.NixSubstituters...)
	}
	if len(d.NixTrustedPublicKeys) > 0 {
		merged.NixTrustedPublicKeys = append([]string(nil), d.NixTrustedPublicKeys...)
	}

	for k, v := range opts {
		v = strings.TrimSpace(v)
		switch k {
		case "namespace":
			if v != "" {
				merged.Namespace = v
			}
		case "service_account":
			merged.ServiceAccount = v
		case "default_image":
			if v != "" {
				merged.DefaultImage = v
			}
		case "image_pull_policy":
			switch corev1.PullPolicy(v) {
			case corev1.PullAlways, corev1.PullIfNotPresent, corev1.PullNever:
				merged.ImagePullPolicy = corev1.PullPolicy(v)
			default:
				return PodConfig{}, fmt.Errorf("invalid image_pull_policy %q", v)
			}
		case "image_pull_secrets":
			merged.ImagePullSecrets = splitCSV(v)
		case "runtime_class":
			merged.RuntimeClassName = v
		case "node_selector":
			sel, err := parseKeyValueCSV(v)
			if err != nil {
				return PodConfig{}, fmt.Errorf("invalid node_selector: %w", err)
			}
			merged.NodeSelector = sel
		case "cpu_request":
			merged.CPURequest = v
		case "cpu_limit":
			merged.CPULimit = v
		case "memory_request":
			merged.MemoryRequest = v
		case "memory_limit":
			merged.MemoryLimit = v
		case "ephemeral_storage_limit":
			merged.EphemeralStorageLimit = v
		case "workspace_size_limit":
			merged.WorkspaceSizeLimit = v
		case "tmp_size_limit":
			merged.TmpSizeLimit = v
		case "startup_timeout":
			dur, err := time.ParseDuration(v)
			if err != nil || dur <= 0 {
				return PodConfig{}, fmt.Errorf("invalid startup_timeout %q", v)
			}
			merged.StartupTimeout = dur
		case "run_as_non_root":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return PodConfig{}, fmt.Errorf("invalid run_as_non_root %q", v)
			}
			merged.RunAsNonRoot = &b
		case "run_as_user":
			id, err := strconv.ParseInt(v, 10, 64)
			if err != nil || id < 0 {
				return PodConfig{}, fmt.Errorf("invalid run_as_user %q", v)
			}
			merged.RunAsUser = &id
		case "run_as_group":
			id, err := strconv.ParseInt(v, 10, 64)
			if err != nil || id < 0 {
				return PodConfig{}, fmt.Errorf("invalid run_as_group %q", v)
			}
			merged.RunAsGroup = &id
		case "fs_group":
			id, err := strconv.ParseInt(v, 10, 64)
			if err != nil || id < 0 {
				return PodConfig{}, fmt.Errorf("invalid fs_group %q", v)
			}
			merged.FSGroup = &id
		case "allow_privilege_escalation":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return PodConfig{}, fmt.Errorf("invalid allow_privilege_escalation %q", v)
			}
			merged.AllowPrivEscalation = b
		case "automount_service_account_token":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return PodConfig{}, fmt.Errorf("invalid automount_service_account_token %q", v)
			}
			merged.AutomountSAToken = b
		case "allow_cap_add":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return PodConfig{}, fmt.Errorf("invalid allow_cap_add %q", v)
			}
			merged.AllowCapAdd = b
		case "default_cap_add":
			merged.DefaultCapAdd = splitCSV(v)
		case "host_users":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return PodConfig{}, fmt.Errorf("invalid host_users %q", v)
			}
			merged.HostUsers = &b
		case "buildkit_host":
			merged.BuildKitHost = v
		case "buildx_builder_name":
			if v != "" {
				merged.BuildxBuilderName = v
			}
		case "nix_substituters":
			merged.NixSubstituters = splitCSV(v)
		case "nix_trusted_public_keys":
			merged.NixTrustedPublicKeys = splitCSV(v)
		}
	}

	if merged.Namespace == "" {
		return PodConfig{}, fmt.Errorf("namespace must not be empty")
	}

	reqs := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{},
		Limits:   corev1.ResourceList{},
	}
	if err := setQuantity(reqs.Requests, corev1.ResourceCPU, merged.CPURequest); err != nil {
		return PodConfig{}, fmt.Errorf("cpu_request: %w", err)
	}
	if err := setQuantity(reqs.Limits, corev1.ResourceCPU, merged.CPULimit); err != nil {
		return PodConfig{}, fmt.Errorf("cpu_limit: %w", err)
	}
	if err := setQuantity(reqs.Requests, corev1.ResourceMemory, merged.MemoryRequest); err != nil {
		return PodConfig{}, fmt.Errorf("memory_request: %w", err)
	}
	if err := setQuantity(reqs.Limits, corev1.ResourceMemory, merged.MemoryLimit); err != nil {
		return PodConfig{}, fmt.Errorf("memory_limit: %w", err)
	}
	if err := setQuantity(reqs.Limits, corev1.ResourceEphemeralStorage, merged.EphemeralStorageLimit); err != nil {
		return PodConfig{}, fmt.Errorf("ephemeral_storage_limit: %w", err)
	}

	wsLimit, err := parseOptionalQuantity(merged.WorkspaceSizeLimit)
	if err != nil {
		return PodConfig{}, fmt.Errorf("workspace_size_limit: %w", err)
	}
	tmpLimit, err := parseOptionalQuantity(merged.TmpSizeLimit)
	if err != nil {
		return PodConfig{}, fmt.Errorf("tmp_size_limit: %w", err)
	}

	deadline := merged.MaxActiveDeadline
	if envTimeout > 0 && (deadline <= 0 || envTimeout < deadline) {
		deadline = envTimeout
	}
	var deadlineSec int64
	if deadline > 0 {
		deadlineSec = max(int64(deadline.Seconds()), 60)
	}

	return PodConfig{
		Namespace:             merged.Namespace,
		ServiceAccount:        merged.ServiceAccount,
		DefaultImage:          merged.DefaultImage,
		ImagePullPolicy:       merged.ImagePullPolicy,
		ImagePullSecrets:      merged.ImagePullSecrets,
		RuntimeClassName:      merged.RuntimeClassName,
		NodeSelector:          merged.NodeSelector,
		Resources:             reqs,
		WorkspaceSizeLimit:    wsLimit,
		TmpSizeLimit:          tmpLimit,
		StartupTimeout:        merged.StartupTimeout,
		ActiveDeadlineSeconds: deadlineSec,
		RunAsNonRoot:          merged.RunAsNonRoot,
		RunAsUser:             merged.RunAsUser,
		RunAsGroup:            merged.RunAsGroup,
		FSGroup:               merged.FSGroup,
		HostUsers:             merged.HostUsers,
		AllowPrivEscalation:   merged.AllowPrivEscalation,
		AutomountSAToken:      merged.AutomountSAToken,
		AllowCapAdd:           merged.AllowCapAdd,
		DefaultCapAdd:         merged.DefaultCapAdd,
		BuildKitHost:          merged.BuildKitHost,
		BuildxBuilderName:     merged.BuildxBuilderName,
		NixSubstituters:       merged.NixSubstituters,
		NixTrustedPublicKeys:  merged.NixTrustedPublicKeys,
	}, nil
}

func setQuantity(list corev1.ResourceList, name corev1.ResourceName, raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	q, err := resource.ParseQuantity(raw)
	if err != nil {
		return err
	}
	list[name] = q
	return nil
}

func parseOptionalQuantity(raw string) (*resource.Quantity, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	q, err := resource.ParseQuantity(raw)
	if err != nil {
		return nil, err
	}
	return &q, nil
}

func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func parseKeyValueCSV(s string) (map[string]string, error) {
	if s == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, pair := range strings.Split(s, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		k, v, ok := strings.Cut(pair, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("expected key=value pair, got %q", pair)
		}
		out[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return out, nil
}
