package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/reonokiy/forgejo-k8s-runner/internal/vmagent"
)

func main() {
	var (
		controllerAddr = flag.String("controller", envOr("FJR_CONTROLLER_ADDR", ""), "Controller mTLS address (host:port) to dial")
		caCertPath     = flag.String("ca-cert", envOr("FJR_CA_CERT", "/run/forgejo-vm-agent/ca.crt"), "Path to controller CA certificate PEM")
		clientCertPath = flag.String("client-cert", envOr("FJR_CLIENT_CERT", "/run/forgejo-vm-agent/agent.crt"), "Path to agent client certificate PEM")
		clientKeyPath  = flag.String("client-key", envOr("FJR_CLIENT_KEY", "/run/forgejo-vm-agent/agent.key"), "Path to agent client private key PEM")
		serverName     = flag.String("server-name", envOr("FJR_SERVER_NAME", ""), "TLS ServerName to verify on the controller certificate")
		bootstrapGrace = flag.Duration("bootstrap-grace", envDurationOr("FJR_BOOTSTRAP_GRACE", 5*time.Minute), "Initial grace period before first lease renewal")
		maxLifetime    = flag.Duration("max-lifetime", envDurationOr("FJR_MAX_LIFETIME", 6*time.Hour), "Hard upper limit on VM lifetime regardless of renewals")
		poweroffCmd    = flag.String("poweroff-cmd", envOr("FJR_POWEROFF_CMD", defaultPoweroffCmd()), "Command executed when lease expires or shutdown is requested (empty disables OS poweroff)")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if *controllerAddr == "" {
		logger.Error("--controller address is required")
		os.Exit(1)
	}

	caPEM, err := os.ReadFile(*caCertPath)
	if err != nil {
		logger.Error("read ca cert", "path", *caCertPath, "err", err)
		os.Exit(1)
	}
	certPEM, err := os.ReadFile(*clientCertPath)
	if err != nil {
		logger.Error("read client cert", "path", *clientCertPath, "err", err)
		os.Exit(1)
	}
	keyPEM, err := os.ReadFile(*clientKeyPath)
	if err != nil {
		logger.Error("read client key", "path", *clientKeyPath, "err", err)
		os.Exit(1)
	}

	tlsCfg, err := vmagent.ClientTLSConfig(caPEM, certPEM, keyPEM, *serverName)
	if err != nil {
		logger.Error("build client tls config", "err", err)
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	wd := vmagent.NewWatchdog(vmagent.WatchdogOptions{
		BootstrapGrace: *bootstrapGrace,
		MaxLifetime:    *maxLifetime,
		Logger:         logger,
		OnExpire: func(reason string) {
			logger.Warn("shutting down VM due to lease/watchdog trigger", "reason", reason)
			if cmdStr := strings.TrimSpace(*poweroffCmd); cmdStr != "" {
				if runtime.GOOS == "windows" {
					// Clear any scheduled hard-lifetime shutdown so Windows does not reject
					// an immediate shutdown with ERROR_SHUTDOWN_IS_SCHEDULED (1190).
					_ = exec.Command("shutdown.exe", "/a").Run()
				}
				parts := strings.Fields(cmdStr)
				if err := exec.Command(parts[0], parts[1:]...).Run(); err != nil {
					logger.Error("poweroff command failed; running fallback", "cmd", cmdStr, "err", err)
					runFallbackPoweroff()
				}
				// Exit non-zero so systemd FailureAction=poweroff-force (or Windows wrapper) also triggers.
				os.Exit(1)
			}
			cancel()
		},
	})

	agent := vmagent.NewAgent(wd, logger)
	wd.NotifyReady()
	go wd.Run(ctx)

	logger.Info("forgejo-vm-agent starting",
		"controller", *controllerAddr,
		"bootstrap_grace", bootstrapGrace.String(),
		"max_lifetime", maxLifetime.String(),
	)

	backoff := 500 * time.Millisecond
	for {
		if ctx.Err() != nil {
			break
		}
		err := vmagent.DialAndServe(ctx, *controllerAddr, tlsCfg, agent)
		if ctx.Err() != nil {
			break
		}
		logger.Warn("controller connection ended; retrying", "err", err, "backoff", backoff.String())
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
	logger.Info("forgejo-vm-agent exiting")
}

func defaultPoweroffCmd() string {
	if runtime.GOOS == "windows" {
		return "shutdown.exe /s /t 0 /f"
	}
	return "systemctl poweroff -i"
}

func runFallbackPoweroff() {
	if runtime.GOOS == "windows" {
		_ = exec.Command("shutdown.exe", "/s", "/t", "0", "/f").Run()
		return
	}
	_ = exec.Command("poweroff", "-f").Run()
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envDurationOr(key string, fallback time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}
