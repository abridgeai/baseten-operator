package auth

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"

	"github.com/basetenlabs/baseten-go/client"
)

const (
	APIKeyEnvVar       = "BASETEN_API_KEY"
	TrustRuleIDEnvVar  = "BASETEN_WORKLOAD_IDENTITY_TRUST_RULE_ID"
	TokenFileEnvVar    = "BASETEN_WORKLOAD_IDENTITY_TOKEN_FILE"
	DefaultBaseURL     = "https://api.baseten.co"
	baseURLOverrideEnv = "BASETEN_API_BASE_URL"
)

// Auth is the Baseten authentication mode chosen from the environment.
type Auth struct {
	APIKey      string
	Credentials client.Credentials
}

// FromEnv selects workload identity or API key auth; exactly one must be configured.
func FromEnv() (*Auth, error) {
	apiKey := os.Getenv(APIKeyEnvVar)
	trustRuleID := os.Getenv(TrustRuleIDEnvVar)
	tokenFile := os.Getenv(TokenFileEnvVar)
	wif := trustRuleID != "" || tokenFile != ""

	switch {
	case apiKey != "" && wif:
		return nil, fmt.Errorf("%s and %s/%s are both set; configure exactly one auth mode", APIKeyEnvVar, TrustRuleIDEnvVar, TokenFileEnvVar)
	case apiKey != "":
		return &Auth{APIKey: apiKey}, nil
	case wif:
		if trustRuleID == "" || tokenFile == "" {
			return nil, fmt.Errorf("workload identity needs both %s and %s", TrustRuleIDEnvVar, TokenFileEnvVar)
		}
		baseURL := os.Getenv(baseURLOverrideEnv)
		if baseURL == "" {
			baseURL = DefaultBaseURL
		}
		creds, err := client.NewWorkloadIdentityCredentials(client.WorkloadIdentityCredentialsOptions{
			TrustRuleID:       trustRuleID,
			IdentityTokenFile: tokenFile,
			BaseURL:           baseURL,
		})
		if err != nil {
			return nil, fmt.Errorf("creating workload identity credentials: %w", err)
		}
		return &Auth{Credentials: creds}, nil
	default:
		return nil, errors.New("no Baseten credentials: set " + APIKeyEnvVar + " or " + TrustRuleIDEnvVar + " and " + TokenFileEnvVar)
	}
}

// WorkloadIdentity reports whether bearer tokens are used instead of an API key.
func (a *Auth) WorkloadIdentity() bool { return a.Credentials != nil }

// Transport wraps next so requests to the allowed base URLs carry a fresh bearer token in WIF mode; API key mode returns next.
func (a *Auth) Transport(next http.RoundTripper, baseURLs ...string) (http.RoundTripper, error) {
	if a.Credentials == nil {
		return next, nil
	}
	if next == nil {
		next = http.DefaultTransport
	}
	hosts := make(map[string]struct{}, len(baseURLs))
	for _, raw := range baseURLs {
		u, err := url.Parse(raw)
		if err != nil || u.Scheme != "https" || u.Host == "" {
			return nil, fmt.Errorf("token host %q must be an https URL", raw)
		}
		hosts[u.Host] = struct{}{}
	}
	return &bearerTransport{next: next, creds: a.Credentials, hosts: hosts}, nil
}

type bearerTransport struct {
	next  http.RoundTripper
	creds client.Credentials
	hosts map[string]struct{}
}

func (t *bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if _, ok := t.hosts[req.URL.Host]; !ok || req.URL.Scheme != "https" {
		if req.Header.Get("Authorization") != "" {
			req = req.Clone(req.Context())
			req.Header.Del("Authorization")
		}
		return t.next.RoundTrip(req)
	}
	token, err := t.creds.AccessToken(req.Context(), client.AccessTokenOptions{})
	if err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+token.Token)
	return t.next.RoundTrip(req)
}
