package vmagent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"
)

var (
	// ErrLeaseExpired is returned when renewing a lease after the hard deadline or shutdown.
	ErrLeaseExpired = errors.New("vm lease hard deadline reached or shutting down")
)

// Watchdog enforces fail-closed VM lifetime via a renewable lease, a hard max lifetime,
// and systemd sd_notify watchdog heartbeats.
type Watchdog struct {
	mu             sync.Mutex
	leaseDeadline  time.Time
	hardDeadline   time.Time
	leaseActive    bool
	expired        bool
	expireReason   string
	notifySocket   string
	notifyInterval time.Duration
	lastNotify     time.Time
	onExpire       func(reason string)
	expireOnce     sync.Once
	logger         *slog.Logger
	nowFn          func() time.Time
}

// WatchdogOptions configures a Watchdog.
type WatchdogOptions struct {
	// BootstrapGrace is the initial lease duration before the controller must connect and renew.
	BootstrapGrace time.Duration
	// MaxLifetime is the absolute upper bound on VM lifetime regardless of lease renewals.
	MaxLifetime time.Duration
	// NotifyInterval controls how frequently WATCHDOG=1 is sent to systemd while the lease is valid.
	NotifyInterval time.Duration
	// NotifySocket defaults to os.Getenv("NOTIFY_SOCKET").
	NotifySocket string
	// OnExpire is invoked exactly once when the lease expires, hard deadline hits, or Shutdown is called.
	OnExpire func(reason string)
	Logger   *slog.Logger
}

// NewWatchdog creates a fail-closed lease watchdog.
func NewWatchdog(opts WatchdogOptions) *Watchdog {
	if opts.BootstrapGrace <= 0 {
		opts.BootstrapGrace = 5 * time.Minute
	}
	if opts.MaxLifetime <= 0 {
		opts.MaxLifetime = 6 * time.Hour
	}
	if opts.BootstrapGrace > opts.MaxLifetime {
		opts.BootstrapGrace = opts.MaxLifetime
	}
	if opts.NotifyInterval <= 0 {
		opts.NotifyInterval = 15 * time.Second
	}
	if opts.NotifySocket == "" {
		opts.NotifySocket = os.Getenv("NOTIFY_SOCKET")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	now := time.Now().UTC()
	return &Watchdog{
		leaseDeadline:  now.Add(opts.BootstrapGrace),
		hardDeadline:   now.Add(opts.MaxLifetime),
		notifySocket:   opts.NotifySocket,
		notifyInterval: opts.NotifyInterval,
		onExpire:       opts.OnExpire,
		logger:         opts.Logger,
		nowFn:          func() time.Time { return time.Now().UTC() },
	}
}

// NotifyReady tells systemd the service has initialized.
func (w *Watchdog) NotifyReady() bool {
	return sdNotify(w.notifySocket, "READY=1")
}

// Renew extends the lease by ttl (clamped to hardDeadline) and feeds the systemd watchdog.
func (w *Watchdog) Renew(ttl time.Duration) (LeaseRenewResponse, error) {
	if ttl <= 0 {
		ttl = 90 * time.Second
	}

	w.mu.Lock()
	now := w.nowFn()
	if w.expired || !now.Before(w.hardDeadline) {
		w.mu.Unlock()
		return LeaseRenewResponse{}, ErrLeaseExpired
	}
	next := now.Add(ttl)
	if next.After(w.hardDeadline) {
		next = w.hardDeadline
	}
	w.leaseActive = true
	w.leaseDeadline = next
	w.lastNotify = now
	hard := w.hardDeadline
	sock := w.notifySocket
	w.mu.Unlock()

	notified := sdNotify(sock, "WATCHDOG=1")
	rem := max(int64(hard.Sub(now).Seconds()), 0)
	return LeaseRenewResponse{
		ExpiresAt:         next,
		HardDeadline:      hard,
		RemainingHardSecs: rem,
		WatchdogNotified:  notified,
	}, nil
}

// TriggerShutdown marks the lease expired immediately and invokes OnExpire.
func (w *Watchdog) TriggerShutdown(reason string) {
	w.mu.Lock()
	if !w.expired {
		w.expired = true
		w.expireReason = reason
	}
	w.mu.Unlock()

	w.fireExpire(reason)
}

// Run monitors the lease and hard deadline until ctx is canceled or the lease expires.
func (w *Watchdog) Run(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reason, shouldNotify, sock := w.check()
			if reason != "" {
				w.logger.Warn("watchdog lease expired; terminating VM", "reason", reason)
				w.fireExpire(reason)
				return
			}
			if shouldNotify {
				_ = sdNotify(sock, "WATCHDOG=1")
			}
		}
	}
}

func (w *Watchdog) check() (expireReason string, shouldNotify bool, sock string) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.expired {
		return w.expireReason, false, ""
	}
	now := w.nowFn()
	if !now.Before(w.hardDeadline) {
		w.expired = true
		w.expireReason = "hard max_lifetime exceeded"
		return w.expireReason, false, ""
	}
	if !now.Before(w.leaseDeadline) {
		w.expired = true
		w.expireReason = "lease renewal timeout"
		return w.expireReason, false, ""
	}
	// Only auto-feed systemd watchdog during the initial bootstrap grace period.
	// Once the controller has taken over via Renew(), only explicit controller
	// Renew() calls feed systemd WATCHDOG=1.
	if !w.leaseActive && w.notifySocket != "" && (w.lastNotify.IsZero() || now.Sub(w.lastNotify) >= w.notifyInterval) {
		w.lastNotify = now
		return "", true, w.notifySocket
	}
	return "", false, ""
}

func (w *Watchdog) fireExpire(reason string) {
	w.expireOnce.Do(func() {
		if w.onExpire != nil {
			w.onExpire(reason)
		}
	})
}

// sdNotify sends a systemd notification datagram without external dependencies.
func sdNotify(socketPath, state string) bool {
	if socketPath == "" {
		return false
	}
	addr := &net.UnixAddr{
		Name: socketPath,
		Net:  "unixgram",
	}
	conn, err := net.DialUnix("unixgram", nil, addr)
	if err != nil {
		return false
	}
	defer conn.Close()
	_, err = conn.Write([]byte(state))
	return err == nil
}

// FormatStatus returns a concise human-readable lease status string (for diagnostics).
func (w *Watchdog) FormatStatus() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.nowFn()
	return fmt.Sprintf("expired=%v lease_rem=%s hard_rem=%s",
		w.expired,
		w.leaseDeadline.Sub(now).Round(time.Second),
		w.hardDeadline.Sub(now).Round(time.Second),
	)
}
