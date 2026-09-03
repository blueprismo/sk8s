package aws

import (
	"context"
	"fmt"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eks"
	"github.com/aws/aws-sdk-go-v2/service/eks/types"
)

// EKSClient wraps the AWS EKS API with a small, opinionated surface for sk8s.
type EKSClient struct {
	api *eks.Client
}

// NewEKSClient builds an EKS API client from an SDK config (from LoadConfig or a custom aws.Config).
func NewEKSClient(cfg aws.Config) *EKSClient {
	return &EKSClient{api: eks.NewFromConfig(cfg)}
}

// ClusterSummary is a minimal, stable view of an EKS cluster for callers that do not need the full API shape.
type ClusterSummary struct {
	Name       string
	ARN        string
	Status     types.ClusterStatus
	Version    string
	Endpoint   string
	RegionHint string

	// CertificateAuthorityData is the base64-encoded PEM certificate authority data for the
	// cluster's API server, exactly as returned by the EKS API. Used by RESTConfig/KubeConfig
	// (see kubeconfig.go) to build a TLS-trusted client without shelling out to the AWS CLI.
	CertificateAuthorityData string
}

// DescribeCluster returns core cluster metadata. It exercises the credential chain
// and validates that the principal can call eks:DescribeCluster.
func (c *EKSClient) DescribeCluster(ctx context.Context, name string) (*ClusterSummary, error) {
	out, err := c.api.DescribeCluster(ctx, &eks.DescribeClusterInput{Name: aws.String(name)})
	if err != nil {
		return nil, fmt.Errorf("describe cluster %q: %w", name, err)
	}

	cl := out.Cluster
	if cl == nil {
		return nil, fmt.Errorf("describe cluster %q: empty response", name)
	}

	var caData string
	if cl.CertificateAuthority != nil {
		caData = aws.ToString(cl.CertificateAuthority.Data)
	}

	return &ClusterSummary{
		Name:                     aws.ToString(cl.Name),
		ARN:                      aws.ToString(cl.Arn),
		Status:                   cl.Status,
		Version:                  aws.ToString(cl.Version),
		Endpoint:                 aws.ToString(cl.Endpoint),
		RegionHint:               c.api.Options().Region,
		CertificateAuthorityData: caData,
	}, nil
}

// ListClusters returns all cluster names in the client's configured region (sorted).
// It follows EKS ListClusters pagination until complete.
func (c *EKSClient) ListClusters(ctx context.Context) ([]string, error) {
	var names []string
	var next *string
	for {
		out, err := c.api.ListClusters(ctx, &eks.ListClustersInput{NextToken: next})
		if err != nil {
			return nil, fmt.Errorf("list clusters: %w", err)
		}
		names = append(names, out.Clusters...)
		if out.NextToken == nil || aws.ToString(out.NextToken) == "" {
			break
		}
		next = out.NextToken
	}
	slices.Sort(names)
	return names, nil
}
