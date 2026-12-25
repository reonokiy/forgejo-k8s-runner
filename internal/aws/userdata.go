package awsbackend

import (
	"encoding/base64"
	"fmt"
	"strings"
	"time"

	"github.com/reonokiy/forgejo-k8s-runner/internal/vmagent"
)

// UserDataInput contains all parameters needed to render an EC2 bootstrap script.
type UserDataInput struct {
	ControllerAddr string
	Certs          vmagent.AgentCertBundle
	Config         VMConfig
}

// RenderUserData generates a fail-closed EC2 bootstrap script for Linux (cloud-init bash)
// or Windows (EC2Launch <powershell>).
func RenderUserData(in UserDataInput) string {
	if in.Config.IsWindows() {
		return renderWindowsUserData(in)
	}
	return renderLinuxUserData(in)
}

func renderLinuxUserData(in UserDataInput) string {
	caB64 := base64.StdEncoding.EncodeToString(in.Certs.CACertPEM)
	certB64 := base64.StdEncoding.EncodeToString(in.Certs.CertPEM)
	keyB64 := base64.StdEncoding.EncodeToString(in.Certs.KeyPEM)

	hardTimerSecs := int64((in.Config.MaxLifetime + 2*time.Minute).Seconds())
	watchdogSecs := max(int64(in.Config.LeaseTTL.Seconds()), 30)

	var b strings.Builder
	b.WriteString("#!/usr/bin/env bash\n")
	b.WriteString("set -euo pipefail\n\n")
	b.WriteString("# Fail-closed: if bootstrap fails for any reason, power off immediately\n")
	b.WriteString("# so EC2 InstanceInitiatedShutdownBehavior=terminate destroys the instance.\n")
	b.WriteString("trap 'systemctl poweroff -i || poweroff -f' ERR\n\n")

	fmt.Fprintf(&b, "# Independent hard-lifetime OS failsafe (%ds)\n", hardTimerSecs)
	fmt.Fprintf(&b, "systemd-run --on-active=%ds --unit=forgejo-hard-poweroff systemctl poweroff -i || true\n\n", hardTimerSecs)

	fmt.Fprintf(&b, "mkdir -p %s %s %s %s /run/forgejo-vm-agent\n",
		shellQuote(RootPath),
		shellQuote(ActPath),
		shellQuote(ToolCachePath),
		shellQuote(TempPath),
	)
	b.WriteString("chmod 0700 /run/forgejo-vm-agent\n\n")

	fmt.Fprintf(&b, "printf '%%s' %s | base64 -d > /run/forgejo-vm-agent/ca.crt\n", shellQuote(caB64))
	fmt.Fprintf(&b, "printf '%%s' %s | base64 -d > /run/forgejo-vm-agent/agent.crt\n", shellQuote(certB64))
	fmt.Fprintf(&b, "printf '%%s' %s | base64 -d > /run/forgejo-vm-agent/agent.key\n", shellQuote(keyB64))
	b.WriteString("chmod 0600 /run/forgejo-vm-agent/agent.key /run/forgejo-vm-agent/agent.crt /run/forgejo-vm-agent/ca.crt\n\n")

	agentBin := in.Config.AgentBinPath
	if agentBin == "" {
		agentBin = LinuxAgentBinPath
	}
	if in.Config.AgentURL != "" {
		fmt.Fprintf(&b, "if [ ! -x %s ]; then\n", shellQuote(agentBin))
		fmt.Fprintf(&b, "  mkdir -p \"$(dirname %s)\"\n", shellQuote(agentBin))
		fmt.Fprintf(&b, "  curl -fsSL %s -o %s\n", shellQuote(in.Config.AgentURL), shellQuote(agentBin))
		if in.Config.AgentSHA256 != "" {
			fmt.Fprintf(&b, "  echo %s | sha256sum -c -\n", shellQuote(in.Config.AgentSHA256+"  "+agentBin))
		}
		fmt.Fprintf(&b, "  chmod 0755 %s\n", shellQuote(agentBin))
		b.WriteString("fi\n\n")
	}

	execLine := fmt.Sprintf("%s --controller=%s --ca-cert=/run/forgejo-vm-agent/ca.crt --client-cert=/run/forgejo-vm-agent/agent.crt --client-key=/run/forgejo-vm-agent/agent.key --bootstrap-grace=%s --max-lifetime=%s",
		agentBin,
		in.ControllerAddr,
		in.Config.StartupTimeout.String(),
		in.Config.MaxLifetime.String(),
	)
	if in.Certs.ServerName != "" {
		execLine += " --server-name=" + in.Certs.ServerName
	}

	b.WriteString("cat <<'EOF' > /etc/systemd/system/forgejo-vm-agent.service\n")
	b.WriteString("[Unit]\n")
	b.WriteString("Description=Forgejo Ephemeral VM Agent\n")
	b.WriteString("After=network-online.target\n")
	b.WriteString("Wants=network-online.target\n\n")
	b.WriteString("[Service]\n")
	b.WriteString("Type=notify\n")
	fmt.Fprintf(&b, "ExecStart=%s\n", execLine)
	fmt.Fprintf(&b, "WatchdogSec=%ds\n", watchdogSecs)
	b.WriteString("FailureAction=poweroff-force\n")
	b.WriteString("Restart=no\n\n")
	b.WriteString("[Install]\n")
	b.WriteString("WantedBy=multi-user.target\n")
	b.WriteString("EOF\n\n")

	b.WriteString("systemctl daemon-reload\n")
	b.WriteString("systemctl start --no-block forgejo-vm-agent.service\n")
	return b.String()
}

func renderWindowsUserData(in UserDataInput) string {
	caB64 := base64.StdEncoding.EncodeToString(in.Certs.CACertPEM)
	certB64 := base64.StdEncoding.EncodeToString(in.Certs.CertPEM)
	keyB64 := base64.StdEncoding.EncodeToString(in.Certs.KeyPEM)

	hardTimerSecs := int64((in.Config.MaxLifetime + 2*time.Minute).Seconds())
	agentBin := in.Config.AgentBinPath
	if agentBin == "" {
		agentBin = WindowsAgentBinPath
	}

	agentArgs := []string{
		"--controller=" + in.ControllerAddr,
		`--ca-cert=C:\ProgramData\forgejo-vm-agent\ca.crt`,
		`--client-cert=C:\ProgramData\forgejo-vm-agent\agent.crt`,
		`--client-key=C:\ProgramData\forgejo-vm-agent\agent.key`,
		"--bootstrap-grace=" + in.Config.StartupTimeout.String(),
		"--max-lifetime=" + in.Config.MaxLifetime.String(),
		"--poweroff-cmd=shutdown.exe /s /t 0 /f",
	}
	if in.Certs.ServerName != "" {
		agentArgs = append(agentArgs, "--server-name="+in.Certs.ServerName)
	}

	quotedArgs := make([]string, len(agentArgs))
	for i, a := range agentArgs {
		quotedArgs[i] = psQuote(a)
	}

	var b strings.Builder
	b.WriteString("<powershell>\n")
	b.WriteString("$ErrorActionPreference = 'Stop'\n")
	b.WriteString("$ProgressPreference = 'SilentlyContinue'\n\n")
	fmt.Fprintf(&b, "# Independent hard-lifetime OS failsafe (%ds)\n", hardTimerSecs)
	fmt.Fprintf(&b, "shutdown.exe /s /t %d /f /c 'forgejo hard max_lifetime'\n\n", hardTimerSecs)

	b.WriteString("try {\n")
	fmt.Fprintf(&b, "  $dirs = @(%s, %s, %s, %s, 'C:\\ProgramData\\forgejo-vm-agent')\n",
		psQuote(WindowsRootPath),
		psQuote(WindowsActPath),
		psQuote(WindowsToolCachePath),
		psQuote(WindowsTempPath),
	)
	b.WriteString("  foreach ($d in $dirs) { New-Item -ItemType Directory -Force -Path $d | Out-Null }\n\n")

	fmt.Fprintf(&b, "  [IO.File]::WriteAllBytes('C:\\ProgramData\\forgejo-vm-agent\\ca.crt', [Convert]::FromBase64String(%s))\n", psQuote(caB64))
	fmt.Fprintf(&b, "  [IO.File]::WriteAllBytes('C:\\ProgramData\\forgejo-vm-agent\\agent.crt', [Convert]::FromBase64String(%s))\n", psQuote(certB64))
	fmt.Fprintf(&b, "  [IO.File]::WriteAllBytes('C:\\ProgramData\\forgejo-vm-agent\\agent.key', [Convert]::FromBase64String(%s))\n\n", psQuote(keyB64))

	if in.Config.AgentURL != "" {
		fmt.Fprintf(&b, "  $agentBin = %s\n", psQuote(agentBin))
		b.WriteString("  if (-not (Test-Path $agentBin)) {\n")
		b.WriteString("    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $agentBin) | Out-Null\n")
		fmt.Fprintf(&b, "    Invoke-WebRequest -UseBasicParsing -Uri %s -OutFile $agentBin\n", psQuote(in.Config.AgentURL))
		if in.Config.AgentSHA256 != "" {
			fmt.Fprintf(&b, "    $actual = (Get-FileHash -Algorithm SHA256 -Path $agentBin).Hash.ToLowerInvariant()\n")
			fmt.Fprintf(&b, "    if ($actual -ne %s) { throw \"agent sha256 mismatch: $actual\" }\n", psQuote(strings.ToLower(in.Config.AgentSHA256)))
		}
		b.WriteString("  }\n\n")
	}

	b.WriteString("  # Run the agent in a fail-closed supervisor wrapper: if it exits for any reason, power off immediately.\n")
	b.WriteString("  $runnerScript = @'\n")
	fmt.Fprintf(&b, "$p = Start-Process -FilePath %s -ArgumentList @(%s) -NoNewWindow -PassThru -Wait\n",
		psQuote(agentBin),
		strings.Join(quotedArgs, ", "),
	)
	b.WriteString("shutdown.exe /a 2>$null\n")
	b.WriteString("shutdown.exe /s /t 0 /f\n")
	b.WriteString("'@\n")
	b.WriteString("  Set-Content -Path 'C:\\ProgramData\\forgejo-vm-agent\\run-agent.ps1' -Value $runnerScript -Encoding UTF8\n")
	b.WriteString("  Start-Process -FilePath 'powershell.exe' -ArgumentList @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', 'C:\\ProgramData\\forgejo-vm-agent\\run-agent.ps1') -WindowStyle Hidden\n")
	b.WriteString("} catch {\n")
	b.WriteString("  # Fail-closed: terminate immediately on any bootstrap failure.\n")
	b.WriteString("  shutdown.exe /a 2>$null\n")
	b.WriteString("  shutdown.exe /s /t 0 /f\n")
	b.WriteString("  exit 1\n")
	b.WriteString("}\n")
	b.WriteString("</powershell>\n")
	return b.String()
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func psQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
