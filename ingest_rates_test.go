package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"
)

func TestParseIndexerBaseURLSchemeCaseInsensitive(t *testing.T) {
	u, err := parseIndexerBaseURL("HTTPS://indexer.example.com:3001")
	if err != nil {
		t.Fatalf("parseIndexerBaseURL: %v", err)
	}
	if u.Scheme != "https" || u.Host != "indexer.example.com:3001" || u.Path != telemetryPath {
		t.Fatalf("unexpected parsed URL: %s", u.String())
	}
}

func TestGetOneIndexerTelemetryErrorStatusNotDuplicated(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("url.Parse: %v", err)
	}
	pid, err := peer.Decode("12D3KooWKTMKoNRJUwdGjuoY3FdtXzARas9UczGsPLw2MgPaLCnh")
	if err != nil {
		t.Fatalf("peer.Decode: %v", err)
	}
	_, _, err = getOneIndexerTelemetry(context.Background(), u, pid)
	if err == nil {
		t.Fatal("expected error for 500 response")
	}
	if strings.Contains(err.Error(), "500 500") {
		t.Fatalf("status code duplicated in error message: %q", err.Error())
	}
}
