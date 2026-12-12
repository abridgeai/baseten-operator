package truss

import (
	"context"
	"fmt"
	"net/http"
	"os"

	"github.com/abridgeai/baseten-operator/internal/auth"
	truss "github.com/basetenlabs/truss-go"
)

// PushResult contains the result of a truss push operation.
type PushResult struct {
	ModelID      string
	DeploymentID string
}

// PusherInterface abstracts the push operation for testing.
// A non-empty environment deploys straight into that Baseten environment
// (truss push --environment), so Baseten builds it there and promotes it itself.
type PusherInterface interface {
	Push(ctx context.Context, trussDir, modelName, team, deploymentName, environment string) (*PushResult, error)
	PushFromConfig(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*PushResult, error)
}

// wifPlaceholderKey satisfies truss-go's non-empty key check; the bearer transport replaces the header.
const wifPlaceholderKey = "workload-identity"

// Pusher wraps the truss-go SDK for pushing deployments to Baseten.
type Pusher struct {
	apiKey    string
	auth      *auth.Auth
	remoteURL string
}

var _ PusherInterface = (*Pusher)(nil)

// NewPusher creates a Pusher that authenticates with the given Baseten auth.
func NewPusher(a *auth.Auth) *Pusher {
	return &Pusher{apiKey: a.APIKey, auth: a, remoteURL: truss.DefaultBaseURL}
}

func (p *Pusher) clientOptions() ([]truss.ClientOption, error) {
	if p.auth.WorkloadIdentity() {
		rt, err := p.auth.Transport(http.DefaultTransport, p.remoteURL)
		if err != nil {
			return nil, err
		}
		return []truss.ClientOption{
			truss.WithAPIKey(wifPlaceholderKey),
			truss.WithBaseURL(p.remoteURL),
			truss.WithHTTPClient(&http.Client{Timeout: truss.DefaultTimeout, Transport: rt}),
		}, nil
	}
	return []truss.ClientOption{truss.WithAPIKey(p.apiKey)}, nil
}

// Push creates a deployment by pushing a truss directory to Baseten.
// The truss directory must contain a config.yaml and optionally a data/ directory.
func (p *Pusher) Push(ctx context.Context, trussDir, modelName, team, deploymentName, environment string) (*PushResult, error) {
	opts, err := p.clientOptions()
	if err != nil {
		return nil, err
	}
	client := truss.NewClient(opts...)

	result, err := client.Push(ctx, trussDir, modelName, pushOptions(deploymentName, team, environment)...)
	if err != nil {
		return nil, fmt.Errorf("truss push failed: %w", err)
	}

	return &PushResult{
		ModelID:      result.ModelID,
		DeploymentID: result.VersionID,
	}, nil
}

// pushOptions always publishes under the deterministic deployment name; the team
// and the target environment are only sent when set.
func pushOptions(deploymentName, team, environment string) []truss.PushOption {
	opts := []truss.PushOption{truss.Publish(), truss.WithDeploymentName(deploymentName)}
	if team != "" {
		opts = append(opts, truss.WithTeam(team))
	}
	if environment != "" {
		opts = append(opts, truss.WithEnvironment(environment))
	}
	return opts
}

// PushFromConfig is a convenience that generates config.yaml, writes a temp directory,
// pushes to Baseten, and cleans up. Returns the push result.
func (p *Pusher) PushFromConfig(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*PushResult, error) {
	// Create temp directory
	tmpDir, err := os.MkdirTemp("", "truss-push-*")
	if err != nil {
		return nil, fmt.Errorf("creating temp directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	// Write truss directory contents
	if err := WriteTrussDirectory(tmpDir, configYAML, setupScript); err != nil {
		return nil, fmt.Errorf("writing truss directory: %w", err)
	}

	return p.Push(ctx, tmpDir, modelName, team, deploymentName, environment)
}

// MockPusher is a test double for PusherInterface.
type MockPusher struct {
	PushFunc           func(ctx context.Context, trussDir, modelName, team, deploymentName, environment string) (*PushResult, error)
	PushFromConfigFunc func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*PushResult, error)
}

var _ PusherInterface = (*MockPusher)(nil)

func (m *MockPusher) Push(ctx context.Context, trussDir, modelName, team, deploymentName, environment string) (*PushResult, error) {
	return m.PushFunc(ctx, trussDir, modelName, team, deploymentName, environment)
}

func (m *MockPusher) PushFromConfig(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*PushResult, error) {
	return m.PushFromConfigFunc(ctx, configYAML, setupScript, modelName, team, deploymentName, environment)
}
