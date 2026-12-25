package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	awsbackend "github.com/reonokiy/forgejo-k8s-runner/internal/aws"
	"github.com/reonokiy/forgejo-k8s-runner/internal/vmagent"
	"google.golang.org/grpc"
)

func main() {
	defaults := awsbackend.NewDefaults()

	var (
		listenAddr      = flag.String("listen", envOr("FJR_AWS_LISTEN", "unix:///run/forgejo-runner/aws-plugin.sock"), "Plugin gRPC listen address (unix:///path or tcp://host:port)")
		agentListen     = flag.String("agent-listen", envOr("FJR_AWS_AGENT_LISTEN", ":9443"), "TCP listen address for reverse mTLS connections from EC2 agents")
		agentAdvertise  = flag.String("agent-advertise", envOr("FJR_AWS_AGENT_ADVERTISE", ""), "Reachable host:port that EC2 agents dial back to (required)")
		region          = flag.String("region", envOr("AWS_REGION", ""), "AWS region for EC2 instances")
		defaultAMI      = flag.String("default-ami", envOr("FJR_AWS_DEFAULT_AMI", ""), "Default AMI ID for EC2 job VMs")
		instanceType    = flag.String("instance-type", envOr("FJR_AWS_INSTANCE_TYPE", defaults.InstanceType), "Default EC2 instance type")
		subnetID        = flag.String("subnet-id", envOr("FJR_AWS_SUBNET_ID", ""), "Default VPC subnet ID")
		securityGroups  = flag.String("security-group-ids", envOr("FJR_AWS_SECURITY_GROUP_IDS", ""), "Comma-separated EC2 security group IDs")
		instanceProfile = flag.String("iam-instance-profile", envOr("FJR_AWS_IAM_INSTANCE_PROFILE", ""), "Optional IAM instance profile name")
		spot            = flag.Bool("spot", envBoolOr("FJR_AWS_SPOT", false), "Request Spot EC2 instances by default")
		agentURL        = flag.String("agent-url", envOr("FJR_AWS_AGENT_URL", ""), "Optional URL to download forgejo-vm-agent if not baked into AMI")
		agentSHA256     = flag.String("agent-sha256", envOr("FJR_AWS_AGENT_SHA256", ""), "Optional SHA256 checksum for downloaded forgejo-vm-agent")
		leaseTTL        = flag.Duration("lease-ttl", envDurationOr("FJR_AWS_LEASE_TTL", defaults.LeaseTTL), "Fail-closed VM watchdog lease TTL")
		leaseInterval   = flag.Duration("lease-renew-interval", envDurationOr("FJR_AWS_LEASE_RENEW_INTERVAL", defaults.LeaseRenewInterval), "Lease renewal heartbeat interval")
		maxLifetime     = flag.Duration("max-lifetime", envDurationOr("FJR_AWS_MAX_LIFETIME", defaults.MaxLifetime), "Hard upper limit on VM lifetime")
		reaperInterval  = flag.Duration("reaper-interval", envDurationOr("FJR_AWS_REAPER_INTERVAL", 5*time.Minute), "Orphan EC2 reaper scan interval")
		controllerID    = flag.String("controller-id", envOr("HOSTNAME", "forgejo-aws-runner"), "Controller identifier tagged on launched EC2 instances")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if strings.TrimSpace(*agentAdvertise) == "" {
		logger.Error("--agent-advertise (FJR_AWS_AGENT_ADVERTISE) is required so EC2 instances know where to dial back")
		os.Exit(1)
	}

	defaults.Region = *region
	defaults.DefaultAMI = *defaultAMI
	defaults.InstanceType = *instanceType
	defaults.SubnetID = *subnetID
	if *securityGroups != "" {
		for _, sg := range strings.Split(*securityGroups, ",") {
			if sg = strings.TrimSpace(sg); sg != "" {
				defaults.SecurityGroupIDs = append(defaults.SecurityGroupIDs, sg)
			}
		}
	}
	defaults.IAMInstanceProfile = *instanceProfile
	defaults.Spot = *spot
	defaults.AgentURL = *agentURL
	defaults.AgentSHA256 = *agentSHA256
	defaults.LeaseTTL = *leaseTTL
	defaults.LeaseRenewInterval = *leaseInterval
	defaults.MaxLifetime = *maxLifetime

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var awsOpts []func(*awsconfig.LoadOptions) error
	if defaults.Region != "" {
		awsOpts = append(awsOpts, awsconfig.WithRegion(defaults.Region))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsOpts...)
	if err != nil {
		logger.Error("failed to load AWS config", "err", err)
		os.Exit(1)
	}
	ec2Client := awsbackend.NewSDKClient(ec2.NewFromConfig(awsCfg))

	ca, err := vmagent.NewCA()
	if err != nil {
		logger.Error("failed to initialize ephemeral mTLS CA", "err", err)
		os.Exit(1)
	}
	hub, err := vmagent.NewHub(*agentListen, ca, []string{*agentAdvertise}, logger)
	if err != nil {
		logger.Error("failed to start reverse mTLS agent hub", "addr", *agentListen, "err", err)
		os.Exit(1)
	}
	defer hub.Close()

	lis, cleanupSocket, err := openListener(*listenAddr)
	if err != nil {
		logger.Error("failed to open plugin listener", "addr", *listenAddr, "err", err)
		os.Exit(1)
	}
	defer cleanupSocket()

	grpcServer := grpc.NewServer()
	pluginSrv := awsbackend.New(awsbackend.Options{
		EC2:           ec2Client,
		CA:            ca,
		Hub:           hub,
		Defaults:      defaults,
		AdvertiseAddr: *agentAdvertise,
		ControllerID:  *controllerID,
		Logger:        logger,
	})
	pluginSrv.Register(grpcServer)

	go pluginSrv.RunReaper(ctx, *reaperInterval)

	go func() {
		<-ctx.Done()
		logger.Info("shutting down forgejo-aws-runner")
		grpcServer.GracefulStop()
		cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		pluginSrv.Cleanup(cleanCtx)
		_ = hub.Close()
	}()

	logger.Info("forgejo-aws-runner listening",
		"plugin_addr", *listenAddr,
		"agent_listen", hub.Addr().String(),
		"agent_advertise", *agentAdvertise,
		"region", awsCfg.Region,
	)
	if err := grpcServer.Serve(lis); err != nil {
		logger.Error("grpc server exited with error", "err", err)
		os.Exit(1)
	}
}

func openListener(addr string) (net.Listener, func(), error) {
	if strings.HasPrefix(addr, "unix://") {
		sockPath := strings.TrimPrefix(addr, "unix://")
		if err := os.MkdirAll(filepath.Dir(sockPath), 0o750); err != nil {
			return nil, func() {}, fmt.Errorf("create socket dir: %w", err)
		}
		_ = os.Remove(sockPath)
		lis, err := net.Listen("unix", sockPath)
		if err != nil {
			return nil, func() {}, err
		}
		if err := os.Chmod(sockPath, 0o660); err != nil {
			_ = lis.Close()
			return nil, func() {}, err
		}
		return lis, func() { _ = os.Remove(sockPath) }, nil
	}

	tcpAddr := strings.TrimPrefix(addr, "tcp://")
	lis, err := net.Listen("tcp", tcpAddr)
	if err != nil {
		return nil, func() {}, err
	}
	return lis, func() {}, nil
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envBoolOr(key string, fallback bool) bool {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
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
