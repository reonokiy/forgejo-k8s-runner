package awsbackend

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
)

const (
	TagManagedBy     = "ManagedBy"
	TagManagedByVal  = "forgejo-aws-runner"
	TagControllerID  = "ForgejoController"
	TagEnvID         = "ForgejoEnvID"
	TagExpiresAt     = "ForgejoExpiresAt"
)

// LaunchInput describes an EC2 instance to provision for a single job.
type LaunchInput struct {
	EnvID        string
	ControllerID string
	JobName      string
	Config       VMConfig
	UserData     string
	ExpiresAt    time.Time
}

// EC2Client abstracts EC2 instance provisioning, teardown, and reaper cleanup for unit testing.
type EC2Client interface {
	LaunchInstance(ctx context.Context, in LaunchInput) (instanceID string, err error)
	TerminateInstance(ctx context.Context, instanceID string) error
	ReapExpired(ctx context.Context, controllerID string, now time.Time) ([]string, error)
}

// SDKClient implements EC2Client backed by aws-sdk-go-v2/service/ec2.
type SDKClient struct {
	api *ec2.Client
}

// NewSDKClient wraps an AWS SDK v2 EC2 client.
func NewSDKClient(api *ec2.Client) *SDKClient {
	return &SDKClient{api: api}
}

// LaunchInstance provisions a single ephemeral EC2 instance with
// InstanceInitiatedShutdownBehavior=terminate so OS poweroff destroys the instance.
func (c *SDKClient) LaunchInstance(ctx context.Context, in LaunchInput) (string, error) {
	tags := make([]types.Tag, 0, len(in.Config.Tags)+5)
	for k, v := range in.Config.Tags {
		tags = append(tags, types.Tag{Key: aws.String(k), Value: aws.String(v)})
	}
	tags = append(tags,
		types.Tag{Key: aws.String("Name"), Value: aws.String("forgejo-job-" + in.EnvID)},
		types.Tag{Key: aws.String(TagManagedBy), Value: aws.String(TagManagedByVal)},
		types.Tag{Key: aws.String(TagControllerID), Value: aws.String(in.ControllerID)},
		types.Tag{Key: aws.String(TagEnvID), Value: aws.String(in.EnvID)},
		types.Tag{Key: aws.String(TagExpiresAt), Value: aws.String(strconv.FormatInt(in.ExpiresAt.Unix(), 10))},
	)

	runInput := &ec2.RunInstancesInput{
		ImageId:                           aws.String(in.Config.AMI),
		InstanceType:                      types.InstanceType(in.Config.InstanceType),
		MinCount:                          aws.Int32(1),
		MaxCount:                          aws.Int32(1),
		InstanceInitiatedShutdownBehavior: types.ShutdownBehaviorTerminate,
		UserData:                          aws.String(base64.StdEncoding.EncodeToString([]byte(in.UserData))),
		TagSpecifications: []types.TagSpecification{
			{
				ResourceType: types.ResourceTypeInstance,
				Tags:         tags,
			},
			{
				ResourceType: types.ResourceTypeVolume,
				Tags:         tags,
			},
		},
	}

	if in.Config.SubnetID != "" {
		runInput.SubnetId = aws.String(in.Config.SubnetID)
	}
	if len(in.Config.SecurityGroupIDs) > 0 {
		runInput.SecurityGroupIds = in.Config.SecurityGroupIDs
	}
	if in.Config.IAMInstanceProfile != "" {
		runInput.IamInstanceProfile = &types.IamInstanceProfileSpecification{
			Name: aws.String(in.Config.IAMInstanceProfile),
		}
	}
	if in.Config.KeyName != "" {
		runInput.KeyName = aws.String(in.Config.KeyName)
	}
	if in.Config.Spot {
		runInput.InstanceMarketOptions = &types.InstanceMarketOptionsRequest{
			MarketType: types.MarketTypeSpot,
			SpotOptions: &types.SpotMarketOptions{
				SpotInstanceType:             types.SpotInstanceTypeOneTime,
				InstanceInterruptionBehavior: types.InstanceInterruptionBehaviorTerminate,
			},
		}
	}
	if in.Config.RootVolumeSizeGB > 0 {
		volType := types.VolumeType(in.Config.RootVolumeType)
		if volType == "" {
			volType = types.VolumeTypeGp3
		}
		deviceName := "/dev/xvda"
		if in.Config.IsWindows() {
			deviceName = "/dev/sda1"
		}
		runInput.BlockDeviceMappings = []types.BlockDeviceMapping{
			{
				DeviceName: aws.String(deviceName),
				Ebs: &types.EbsBlockDevice{
					VolumeSize:          aws.Int32(in.Config.RootVolumeSizeGB),
					VolumeType:          volType,
					DeleteOnTermination: aws.Bool(true),
				},
			},
		}
	}

	out, err := c.api.RunInstances(ctx, runInput)
	if err != nil {
		return "", fmt.Errorf("ec2 RunInstances: %w", err)
	}
	if len(out.Instances) == 0 || out.Instances[0].InstanceId == nil {
		return "", fmt.Errorf("ec2 RunInstances returned no instance id")
	}
	return aws.ToString(out.Instances[0].InstanceId), nil
}

// TerminateInstance terminates a single EC2 instance.
func (c *SDKClient) TerminateInstance(ctx context.Context, instanceID string) error {
	if instanceID == "" {
		return nil
	}
	_, err := c.api.TerminateInstances(ctx, &ec2.TerminateInstancesInput{
		InstanceIds: []string{instanceID},
	})
	if err != nil {
		return fmt.Errorf("ec2 TerminateInstances %s: %w", instanceID, err)
	}
	return nil
}

// ReapExpired finds any running/pending instances managed by this controller whose
// ForgejoExpiresAt tag is in the past and terminates them.
func (c *SDKClient) ReapExpired(ctx context.Context, controllerID string, now time.Time) ([]string, error) {
	filters := []types.Filter{
		{
			Name:   aws.String("tag:" + TagManagedBy),
			Values: []string{TagManagedByVal},
		},
		{
			Name:   aws.String("instance-state-name"),
			Values: []string{"pending", "running"},
		},
	}
	if controllerID != "" {
		filters = append(filters, types.Filter{
			Name:   aws.String("tag:" + TagControllerID),
			Values: []string{controllerID},
		})
	}

	var expiredIDs []string
	paginator := ec2.NewDescribeInstancesPaginator(c.api, &ec2.DescribeInstancesInput{
		Filters: filters,
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("describe instances for reaper: %w", err)
		}
		for _, res := range page.Reservations {
			for _, inst := range res.Instances {
				if inst.InstanceId == nil {
					continue
				}
				if isExpired(inst.Tags, now) {
					expiredIDs = append(expiredIDs, aws.ToString(inst.InstanceId))
				}
			}
		}
	}

	if len(expiredIDs) == 0 {
		return nil, nil
	}
	if _, err := c.api.TerminateInstances(ctx, &ec2.TerminateInstancesInput{
		InstanceIds: expiredIDs,
	}); err != nil {
		return nil, fmt.Errorf("terminate expired instances %v: %w", expiredIDs, err)
	}
	return expiredIDs, nil
}

func isExpired(tags []types.Tag, now time.Time) bool {
	for _, t := range tags {
		if aws.ToString(t.Key) == TagExpiresAt {
			ts, err := strconv.ParseInt(aws.ToString(t.Value), 10, 64)
			if err != nil {
				return false
			}
			return now.Unix() > ts
		}
	}
	return false
}
