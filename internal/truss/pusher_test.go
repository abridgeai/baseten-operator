package truss

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"testing"

	"github.com/abridgeai/baseten-operator/internal/auth"
	bclient "github.com/basetenlabs/baseten-go/client"
	truss "github.com/basetenlabs/truss-go"
)

// applyPushOptions runs the SDK option closures against a fresh truss-go
// pushOptions struct (unexported there, hence reflection) and returns its
// string and bool fields by name.
func applyPushOptions(t *testing.T, opts []truss.PushOption) map[string]string {
	t.Helper()
	if len(opts) == 0 {
		t.Fatal("no push options")
	}
	target := reflect.New(reflect.TypeOf(opts[0]).In(0).Elem())
	for _, opt := range opts {
		reflect.ValueOf(opt).Call([]reflect.Value{target})
	}
	fields := map[string]string{}
	s := target.Elem()
	for i := 0; i < s.NumField(); i++ {
		switch f := s.Field(i); f.Kind() {
		case reflect.String:
			fields[s.Type().Field(i).Name] = f.String()
		case reflect.Bool:
			fields[s.Type().Field(i).Name] = strconv.FormatBool(f.Bool())
		}
	}
	return fields
}

func TestPushOptions(t *testing.T) {
	tests := []struct {
		name        string
		team        string
		environment string
		want        map[string]string
	}{
		{
			name: "standalone push",
			want: map[string]string{"publish": "true", "promote": "false", "deploymentName": "depl-vllm-0.16.0-a3f7c2b1", "teamName": "", "environment": ""},
		},
		{
			name: "team-scoped push",
			team: "Single Tenant (Evals)",
			want: map[string]string{"publish": "true", "teamName": "Single Tenant (Evals)", "environment": ""},
		},
		{
			name:        "push into an environment",
			environment: "staging-ori-dfw",
			want:        map[string]string{"publish": "true", "promote": "false", "deploymentName": "depl-vllm-0.16.0-a3f7c2b1", "teamName": "", "environment": "staging-ori-dfw"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := applyPushOptions(t, pushOptions("depl-vllm-0.16.0-a3f7c2b1", tc.team, tc.environment))
			for field, want := range tc.want {
				if got[field] != want {
					t.Errorf("%s = %q, want %q (all: %v)", field, got[field], want, got)
				}
			}
		})
	}
}

func TestPusherAuthHeader(t *testing.T) {
	var got string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	t.Run("workload identity", func(t *testing.T) {
		orig := http.DefaultTransport
		http.DefaultTransport = srv.Client().Transport
		defer func() { http.DefaultTransport = orig }()
		got = ""
		p := NewPusher(&auth.Auth{Credentials: staticCreds("wif-token")})
		p.remoteURL = srv.URL
		opts, err := p.clientOptions()
		if err != nil {
			t.Fatal(err)
		}
		_, _ = truss.NewClient(opts...).WhoAmI(context.Background())
		if got != "Bearer wif-token" {
			t.Errorf("Authorization = %q, want %q", got, "Bearer wif-token")
		}
	})

	t.Run("workload identity other host", func(t *testing.T) {
		orig := http.DefaultTransport
		http.DefaultTransport = srv.Client().Transport
		defer func() { http.DefaultTransport = orig }()
		got = "unset"
		p := NewPusher(&auth.Auth{Credentials: staticCreds("wif-token")})
		p.remoteURL = "https://app.baseten.co"
		opts, err := p.clientOptions()
		if err != nil {
			t.Fatal(err)
		}
		opts = append(opts, truss.WithBaseURL(srv.URL))
		_, _ = truss.NewClient(opts...).WhoAmI(context.Background())
		if got != "" {
			t.Errorf("Authorization = %q, want empty", got)
		}
	})

	t.Run("api key", func(t *testing.T) {
		p := NewPusher(&auth.Auth{APIKey: "key"})
		opts, err := p.clientOptions()
		if err != nil {
			t.Fatal(err)
		}
		plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = r.Header.Get("Authorization")
			_, _ = w.Write([]byte(`{}`))
		}))
		defer plain.Close()
		opts = append(opts, truss.WithBaseURL(plain.URL))
		_, _ = truss.NewClient(opts...).WhoAmI(context.Background())
		if got != "Api-Key key" {
			t.Errorf("Authorization = %q, want %q", got, "Api-Key key")
		}
	})
}

type staticCreds string

func (s staticCreds) AccessToken(context.Context, bclient.AccessTokenOptions) (bclient.AccessToken, error) {
	return bclient.AccessToken{Token: string(s)}, nil
}
