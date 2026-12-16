package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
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
	var seen []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Get("Authorization"))
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "https://127.0.0.2:"+r.URL.Port()+"/final", http.StatusFound)
		}
	}))
	defer srv.Close()
	base := srv.Client().Transport
	allowed := srv.URL

	newClient := func(t *testing.T, baseURLs ...string) *http.Client {
		t.Helper()
		a := &Auth{Credentials: fakeCreds{token: "tok"}}
		rt, err := a.Transport(base, baseURLs...)
		if err != nil {
			t.Fatal(err)
		}
		return &http.Client{Transport: rt}
	}

	t.Run("allowed host gets bearer and overrides existing header", func(t *testing.T) {
		seen = nil
		req, _ := http.NewRequest(http.MethodPost, allowed, nil)
		req.Header.Set("Authorization", "Api-Key placeholder")
		resp, err := newClient(t, allowed).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if len(seen) != 1 || seen[0] != "Bearer tok" {
			t.Errorf("Authorization = %q, want Bearer tok", seen)
		}
		if req.Header.Get("Authorization") != "Api-Key placeholder" {
			t.Error("caller request was mutated")
		}
	})

	t.Run("other host gets no authorization", func(t *testing.T) {
		seen = nil
		req, _ := http.NewRequest(http.MethodGet, allowed, nil)
		req.Header.Set("Authorization", "Api-Key placeholder")
		resp, err := newClient(t, "https://api.baseten.co").Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if len(seen) != 1 || seen[0] != "" {
			t.Errorf("Authorization = %q, want empty", seen)
		}
	})

	t.Run("http url gets no authorization", func(t *testing.T) {
		var got string
		plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = r.Header.Get("Authorization")
		}))
		defer plain.Close()
		a := &Auth{Credentials: fakeCreds{token: "tok"}}
		rt, err := a.Transport(http.DefaultTransport, "https://"+plain.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		resp, err := (&http.Client{Transport: rt}).Get(plain.URL)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if got != "" {
			t.Errorf("Authorization = %q, want empty", got)
		}
	})

	t.Run("redirect to another host drops authorization", func(t *testing.T) {
		seen = nil
		c := newClient(t, allowed)
		c.CheckRedirect = func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }
		resp, err := c.Get(allowed + "/redirect")
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		loc, _ := resp.Location()
		follow, _ := http.NewRequest(http.MethodGet, loc.String(), nil)
		follow.Header.Set("Authorization", "Bearer leaked")
		rec := &recordingTransport{}
		a := &Auth{Credentials: fakeCreds{token: "tok"}}
		rt, _ := a.Transport(rec, allowed)
		_, _ = rt.RoundTrip(follow)
		if rec.got != "" {
			t.Errorf("redirect hop Authorization = %q, want empty", rec.got)
		}
		if len(seen) != 1 || seen[0] != "Bearer tok" {
			t.Errorf("first hop Authorization = %q, want Bearer tok", seen)
		}
	})

	t.Run("token error fails the request", func(t *testing.T) {
		wantErr := errors.New("exchange refused")
		a := &Auth{Credentials: fakeCreds{err: wantErr}}
		rt, _ := a.Transport(base, allowed)
		_, err := (&http.Client{Transport: rt}).Get(allowed)
		if !errors.Is(err, wantErr) {
			t.Errorf("error = %v, want %v", err, wantErr)
		}
	})

	t.Run("api key mode passes transport through", func(t *testing.T) {
		a := &Auth{APIKey: "k"}
		rt, _ := a.Transport(http.DefaultTransport)
		if rt != http.DefaultTransport {
			t.Error("transport was wrapped in api key mode")
		}
	})

	t.Run("non-https base url is rejected", func(t *testing.T) {
		a := &Auth{Credentials: fakeCreds{token: "tok"}}
		if _, err := a.Transport(http.DefaultTransport, "http://api.baseten.co"); err == nil {
			t.Error("expected error")
		}
	})
}

type recordingTransport struct{ got string }

func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r.got = req.Header.Get("Authorization")
	return &http.Response{StatusCode: 200, Body: http.NoBody, Request: req}, nil
}

type rotatingCreds struct {
	mu      sync.Mutex
	issued  int
	refused []string
}

func (r *rotatingCreds) AccessToken(_ context.Context, opts client.AccessTokenOptions) (client.AccessToken, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.issued++
	r.refused = append(r.refused, opts.RefusedToken)
	return client.AccessToken{Token: fmt.Sprintf("tok-%d", r.issued)}, nil
}

func TestBearerTransportRefusedToken(t *testing.T) {
	for _, tc := range []struct {
		name        string
		challenge   string
		wantRefused string
	}{
		{"baseten refusal", `Bearer realm="baseten", error="invalid_token"`, "tok-1"},
		{"other realm", `Bearer error="invalid_token"`, ""},
		{"no challenge", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits int
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits++
				if hits == 1 {
					if tc.challenge != "" {
						w.Header().Set("WWW-Authenticate", tc.challenge)
					}
					w.WriteHeader(http.StatusUnauthorized)
				}
			}))
			defer srv.Close()
			creds := &rotatingCreds{}
			rt, err := (&Auth{Credentials: creds}).Transport(srv.Client().Transport, srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			c := &http.Client{Transport: rt}
			for range 2 {
				resp, err := c.Post(srv.URL, "text/plain", strings.NewReader("x"))
				if err != nil {
					t.Fatal(err)
				}
				_ = resp.Body.Close()
			}
			if hits != 2 {
				t.Errorf("server saw %d requests, want 2 (no resend)", hits)
			}
			if got := creds.refused; len(got) != 2 || got[0] != "" || got[1] != tc.wantRefused {
				t.Errorf("RefusedToken per call = %q, want [\"\" %q]", got, tc.wantRefused)
			}
		})
	}
}

func TestBearerTransportRejectsEmptyToken(t *testing.T) {
	rt, _ := (&Auth{Credentials: fakeCreds{}}).Transport(&recordingTransport{}, "https://api.baseten.co")
	req, _ := http.NewRequest(http.MethodGet, "https://api.baseten.co/v1/models", nil)
	if _, err := rt.RoundTrip(req); err == nil {
		t.Error("expected error for an empty access token")
	}
}
