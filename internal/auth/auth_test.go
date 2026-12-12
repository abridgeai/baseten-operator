package auth

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/basetenlabs/baseten-go/client"
)

func setEnv(t *testing.T, apiKey, rule, file string) {
	t.Helper()
	t.Setenv(APIKeyEnvVar, apiKey)
	t.Setenv(TrustRuleIDEnvVar, rule)
	t.Setenv(TokenFileEnvVar, file)
}

func TestFromEnv(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("jwt"), 0o600); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name         string
		apiKey, rule string
		file         string
		wantErr      bool
		wantWIF      bool
	}{
		{name: "api key", apiKey: "k"},
		{name: "workload identity", rule: "rule", file: tokenFile, wantWIF: true},
		{name: "both", apiKey: "k", rule: "rule", file: tokenFile, wantErr: true},
		{name: "api key with partial wif", apiKey: "k", rule: "rule", wantErr: true},
		{name: "neither", wantErr: true},
		{name: "rule without file", rule: "rule", wantErr: true},
		{name: "file without rule", file: tokenFile, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setEnv(t, tt.apiKey, tt.rule, tt.file)
			a, err := FromEnv()
			if (err != nil) != tt.wantErr {
				t.Fatalf("FromEnv() error = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil {
				return
			}
			if a.WorkloadIdentity() != tt.wantWIF {
				t.Errorf("WorkloadIdentity() = %v, want %v", a.WorkloadIdentity(), tt.wantWIF)
			}
			if !tt.wantWIF && a.APIKey != tt.apiKey {
				t.Errorf("APIKey mismatch")
			}
		})
	}
}

type fakeCreds struct {
	token string
	err   error
}

func (f fakeCreds) AccessToken(context.Context, client.AccessTokenOptions) (client.AccessToken, error) {
	return client.AccessToken{Token: f.token}, f.err
}

func TestBearerTransport(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
	}))
	defer srv.Close()

	t.Run("overrides existing authorization", func(t *testing.T) {
		a := &Auth{Credentials: fakeCreds{token: "tok"}}
		c := &http.Client{Transport: a.Transport(http.DefaultTransport)}
		req, _ := http.NewRequest(http.MethodPost, srv.URL, nil)
		req.Header.Set("Authorization", "Api-Key placeholder")
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if got != "Bearer tok" {
			t.Errorf("Authorization = %q, want %q", got, "Bearer tok")
		}
		if req.Header.Get("Authorization") != "Api-Key placeholder" {
			t.Error("caller request was mutated")
		}
	})

	t.Run("token error fails the request", func(t *testing.T) {
		wantErr := errors.New("exchange refused")
		a := &Auth{Credentials: fakeCreds{err: wantErr}}
		c := &http.Client{Transport: a.Transport(http.DefaultTransport)}
		_, err := c.Get(srv.URL)
		if !errors.Is(err, wantErr) {
			t.Errorf("error = %v, want %v", err, wantErr)
		}
	})

	t.Run("api key mode passes transport through", func(t *testing.T) {
		a := &Auth{APIKey: "k"}
		if a.Transport(http.DefaultTransport) != http.DefaultTransport {
			t.Error("transport was wrapped in api key mode")
		}
	})
}
