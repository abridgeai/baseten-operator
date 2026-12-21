package auth

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"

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
		host, err := TokenHost(raw)
		if err != nil {
			return nil, err
		}
		hosts[host] = struct{}{}
	}
	return &bearerTransport{next: next, creds: a.Credentials, hosts: hosts}, nil
}

// TokenHost returns the host of raw, which must be an https URL to receive bearer tokens.
func TokenHost(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return "", fmt.Errorf("token host %q must be an https URL", raw)
	}
	return u.Host, nil
}

type bearerTransport struct {
	next    http.RoundTripper
	creds   client.Credentials
	hosts   map[string]struct{}
	refused atomic.Pointer[string]
}

func (t *bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if _, ok := t.hosts[req.URL.Host]; !ok || req.URL.Scheme != "https" {
		if req.Header.Get("Authorization") != "" {
			req = req.Clone(req.Context())
			req.Header.Del("Authorization")
		}
		return t.next.RoundTrip(req)
	}
	var opts client.AccessTokenOptions
	if refused := t.refused.Swap(nil); refused != nil {
		opts.RefusedToken = *refused
	}
	token, err := t.creds.AccessToken(req.Context(), opts)
	if err == nil && token.Token == "" {
		err = errors.New("the credentials returned an empty access token")
	}
	if err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+token.Token)
	resp, err := t.next.RoundTrip(req)
	// The refused request is not resent, since it may have side effects; the next request gets a new token.
	if err == nil && refusedByBaseten(resp) {
		t.refused.Store(&token.Token)
	}
	return resp, err
}

func refusedByBaseten(resp *http.Response) bool {
	if resp.StatusCode != http.StatusUnauthorized {
		return false
	}
	for _, challenge := range resp.Header.Values("WWW-Authenticate") {
		if strings.HasPrefix(challenge, "Bearer ") &&
			strings.Contains(challenge, `realm="baseten"`) &&
			strings.Contains(challenge, `error="invalid_token"`) {
			return true
		}
	}
	return false
}
