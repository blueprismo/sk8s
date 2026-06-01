package aws

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
)

// LoadConfig returns the standard AWS SDK v2 configuration for this process.
//
// It uses the default credential chain (same order as the AWS CLI and most
// official tooling): environment variables (AWS_ACCESS_KEY_ID,
// AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN), shared config/credentials files,
// web identity (IRSA / OIDC), container/ECS credentials, then EC2 instance
// profile / IMDS. Region resolution follows AWS_REGION / AWS_DEFAULT_REGION,
// config files, then callers can override with LoadConfigOptions.
//
func LoadConfig(ctx context.Context, opts ...func(*awscfg.LoadOptions) error) (aws.Config, error) {
	return awscfg.LoadDefaultConfig(ctx, opts...)
}
