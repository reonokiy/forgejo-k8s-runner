package awsbackend

import (
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"
)

const (
	RootPath      = "/var/lib/forgejo-runner/workspace"
	ActPath       = "/var/lib/forgejo-runner/act"
	ToolCachePath = "/var/lib/forgejo-runner/toolcache"
	TempPath      = "/tmp/forgejo-runner"

	WindowsRootPath      = `C:\forgejo-runner\workspace`
	WindowsActPath       = `C:\forgejo-runner\act`
	WindowsToolCachePath = `C:\forgejo-runner\toolcache`
	WindowsTempPath      = `C:\Windows\Temp\forgejo-runner`
	WindowsAgentBinPath  = `C:\ProgramData\forgejo-vm-agent\forgejo-vm-agent.exe`
	LinuxAgentBinPath    = "/usr/local/bin/forgejo-vm-agent"
)

// Defaults holds server-wide defaults for ephemeral AWS EC2 job VMs.
// Individual fields can be overridden per runner label via CreateRequest.backend_options.
type Defaults struct {
	Region             string
	DefaultAMI         string
	AMIMap             map[string]string
	InstanceType       string
	SubnetID           string
	SecurityGroupIDs   []string
	IAMInstanceProfile string
	KeyName            string
	Spot               bool
	RootVolumeSizeGB   int32
	RootVolumeType     string
	AgentURL           string
	AgentSHA256        string
	AgentBinPath       string
	StartupTimeout     time.Duration
	LeaseTTL           time.Duration
	LeaseRenewInterval time.Duration
	MaxLifetime        time.Duration
	Tags               map[string]string
	OS                 string
	Arch               string
}

// NewDefaults returns safe, fail-closed defaults for ephemeral EC2 runners.
func NewDefaults() Defaults {
	return Defaults{
		InstanceType:       "t3.medium",
		RootVolumeType:     "gp3",
		AgentBinPath:       LinuxAgentBinPath,
		StartupTimeout:     5 * time.Minute,
		LeaseTTL:           90 * time.Second,
		LeaseRenewInterval: 20 * time.Second,
		MaxLifetime:        6 * time.Hour,
		OS:                 "Linux",
	}
}

// VMConfig is the resolved configuration for a single job VM.
type VMConfig struct {
	Region             string
	AMI                string
	InstanceType       string
	SubnetID           string
	SecurityGroupIDs   []string
	IAMInstanceProfile string
	KeyName            string
	Spot               bool
	RootVolumeSizeGB   int32
	RootVolumeType     string
	AgentURL           string
	AgentSHA256        string
	AgentBinPath       string
	StartupTimeout     time.Duration
	LeaseTTL           time.Duration
	LeaseRenewInterval time.Duration
	MaxLifetime        time.Duration
	Tags               map[string]string
	OS                 string
	Arch               string
}

// Resolve merges Defaults with per-label backend_options, the workflow image, and environment_timeout.
func (d Defaults) Resolve(image string, opts map[string]string, envTimeout time.Duration) (VMConfig, error) {
	merged := d
	merged.AMIMap = maps.Clone(d.AMIMap)
	merged.Tags = maps.Clone(d.Tags)
	if len(d.SecurityGroupIDs) > 0 {
		merged.SecurityGroupIDs = append([]string(nil), d.SecurityGroupIDs...)
	}

	var explicitAMI string
	for k, v := range opts {
		v = strings.TrimSpace(v)
		switch k {
		case "region":
			if v != "" {
				merged.Region = v
			}
		case "ami":
			explicitAMI = v
		case "default_ami":
			if v != "" {
				merged.DefaultAMI = v
			}
		case "ami_map":
			m, err := parseKeyValueCSV(v)
			if err != nil {
				return VMConfig{}, fmt.Errorf("invalid ami_map: %w", err)
			}
			if merged.AMIMap == nil {
				merged.AMIMap = m
			} else {
				maps.Copy(merged.AMIMap, m)
			}
		case "instance_type":
			if v != "" {
				merged.InstanceType = v
			}
		case "subnet_id":
			merged.SubnetID = v
		case "security_group_ids":
			merged.SecurityGroupIDs = splitCSV(v)
		case "iam_instance_profile":
			merged.IAMInstanceProfile = v
		case "key_name":
			merged.KeyName = v
		case "spot":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return VMConfig{}, fmt.Errorf("invalid spot %q", v)
			}
			merged.Spot = b
		case "root_volume_size_gb":
			if v != "" {
				n, err := strconv.ParseInt(v, 10, 32)
				if err != nil || n <= 0 {
					return VMConfig{}, fmt.Errorf("invalid root_volume_size_gb %q", v)
				}
				merged.RootVolumeSizeGB = int32(n)
			}
		case "root_volume_type":
			if v != "" {
				merged.RootVolumeType = v
			}
		case "agent_url":
			merged.AgentURL = v
		case "agent_sha256":
			merged.AgentSHA256 = v
		case "agent_bin_path":
			if v != "" {
				merged.AgentBinPath = v
			}
		case "startup_timeout":
			dur, err := time.ParseDuration(v)
			if err != nil || dur <= 0 {
				return VMConfig{}, fmt.Errorf("invalid startup_timeout %q", v)
			}
			merged.StartupTimeout = dur
		case "lease_ttl":
			dur, err := time.ParseDuration(v)
			if err != nil || dur < 30*time.Second {
				return VMConfig{}, fmt.Errorf("invalid lease_ttl %q (minimum 30s)", v)
			}
			merged.LeaseTTL = dur
		case "lease_renew_interval":
			dur, err := time.ParseDuration(v)
			if err != nil || dur < 5*time.Second {
				return VMConfig{}, fmt.Errorf("invalid lease_renew_interval %q (minimum 5s)", v)
			}
			merged.LeaseRenewInterval = dur
		case "max_lifetime":
			dur, err := time.ParseDuration(v)
			if err != nil || dur < 1*time.Minute {
				return VMConfig{}, fmt.Errorf("invalid max_lifetime %q (minimum 1m)", v)
			}
			merged.MaxLifetime = dur
		case "tags":
			t, err := parseKeyValueCSV(v)
			if err != nil {
				return VMConfig{}, fmt.Errorf("invalid tags: %w", err)
			}
			if merged.Tags == nil {
				merged.Tags = t
			} else {
				maps.Copy(merged.Tags, t)
			}
		case "os":
			if v != "" {
				merged.OS = v
			}
		case "arch":
			if v != "" {
				merged.Arch = v
			}
		}
	}

	ami := resolveAMI(explicitAMI, image, merged.AMIMap, merged.DefaultAMI)
	if ami == "" {
		return VMConfig{}, fmt.Errorf("no AMI resolved: set default_ami, backend_options.ami, or a workflow image matching ami_map / ami-*")
	}
	if merged.InstanceType == "" {
		return VMConfig{}, fmt.Errorf("instance_type must not be empty")
	}

	if merged.LeaseTTL < 30*time.Second {
		merged.LeaseTTL = 30 * time.Second
	}
	if merged.LeaseRenewInterval <= 0 || merged.LeaseRenewInterval >= merged.LeaseTTL/2 {
		merged.LeaseRenewInterval = max(merged.LeaseTTL/3, 5*time.Second)
	}

	maxLife := merged.MaxLifetime
	if envTimeout > 0 && (maxLife <= 0 || envTimeout < maxLife) {
		maxLife = envTimeout
	}
	if maxLife < 2*time.Minute {
		maxLife = 2 * time.Minute
	}

	arch := merged.Arch
	if arch == "" {
		arch = inferArchFromInstanceType(merged.InstanceType)
	}
	osName, err := normalizeOS(merged.OS)
	if err != nil {
		return VMConfig{}, err
	}
	agentBinPath := merged.AgentBinPath
	if osName == "Windows" && (agentBinPath == "" || agentBinPath == LinuxAgentBinPath) {
		agentBinPath = WindowsAgentBinPath
	}

	return VMConfig{
		Region:             merged.Region,
		AMI:                ami,
		InstanceType:       merged.InstanceType,
		SubnetID:           merged.SubnetID,
		SecurityGroupIDs:   merged.SecurityGroupIDs,
		IAMInstanceProfile: merged.IAMInstanceProfile,
		KeyName:            merged.KeyName,
		Spot:               merged.Spot,
		RootVolumeSizeGB:   merged.RootVolumeSizeGB,
		RootVolumeType:     merged.RootVolumeType,
		AgentURL:           merged.AgentURL,
		AgentSHA256:        merged.AgentSHA256,
		AgentBinPath:       agentBinPath,
		StartupTimeout:     merged.StartupTimeout,
		LeaseTTL:           merged.LeaseTTL,
		LeaseRenewInterval: merged.LeaseRenewInterval,
		MaxLifetime:        maxLife,
		Tags:               merged.Tags,
		OS:                 osName,
		Arch:               arch,
	}, nil
}

// IsWindows reports whether this VM is configured as a Windows instance.
func (c VMConfig) IsWindows() bool {
	return strings.EqualFold(c.OS, "Windows")
}

// Paths returns the runner filesystem layout for this VM's target OS.
func (c VMConfig) Paths() (root, act, toolCache, temp string) {
	if c.IsWindows() {
		return WindowsRootPath, WindowsActPath, WindowsToolCachePath, WindowsTempPath
	}
	return RootPath, ActPath, ToolCachePath, TempPath
}

func normalizeOS(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "linux":
		return "Linux", nil
	case "windows":
		return "Windows", nil
	default:
		return "", fmt.Errorf("unsupported os %q (supported: Linux, Windows)", raw)
	}
}

func resolveAMI(explicitAMI, image string, amiMap map[string]string, defaultAMI string) string {
	if explicitAMI != "" {
		return explicitAMI
	}
	image = strings.TrimSpace(image)
	if strings.HasPrefix(image, "ami-") {
		return image
	}
	if image != "" && len(amiMap) > 0 {
		if mapped, ok := amiMap[image]; ok && mapped != "" {
			return mapped
		}
	}
	return defaultAMI
}

func inferArchFromInstanceType(instanceType string) string {
	family, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(instanceType)), ".")
	// AWS Graviton families end with 'g' or contain 'g' before size modifiers (e.g. t4g, c7g, m7gd, r8g, c6gn).
	if len(family) >= 3 {
		for i := 1; i < len(family); i++ {
			if family[i] == 'g' && family[i-1] >= '0' && family[i-1] <= '9' {
				return "aarch64"
			}
		}
	}
	return "x86_64"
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
