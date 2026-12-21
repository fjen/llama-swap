package router

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mostlygeek/llama-swap/internal/event"
	"github.com/mostlygeek/llama-swap/internal/swaputil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type radiancePeerFixture struct {
	*httptest.Server
	payload      atomic.Value
	fetches      atomic.Int32
	eventFetches atomic.Int32
	failAfter    atomic.Int32
	apiKey       atomic.Value
}

const radianceStatusCatalog = `{"object":"list","data":[
	{"id":"qwen","object":"model","owned_by":"radiance","state":"resident"},
	{"id":"loading","object":"model","owned_by":"radiance","state":"loading","load_progress":{"phase":"reading","read_bytes":40,"total_bytes":100}},
	{"id":"preparing","object":"model","owned_by":"radiance","state":"loading","load_progress":{"phase":"preparing"}},
	{"id":"parked","object":"model","owned_by":"radiance","state":"parked"}
]}`

// newRadiancePeer serves the model list at /v1/models. failAfter > 0 makes
// model-list fetches after the first failAfter return 403.
func newRadiancePeer(t *testing.T, initial string, failAfter int32) *radiancePeerFixture {
	t.Helper()
	f := &radiancePeerFixture{}
	f.payload.Store(initial)
	f.failAfter.Store(failAfter)
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			n := f.fetches.Add(1)
			f.apiKey.Store(r.Header.Get("Authorization"))
			if fail := f.failAfter.Load(); fail > 0 && n > fail {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, f.payload.Load().(string))
		case "/api/events":
			f.eventFetches.Add(1)
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func TestPeer_RadianceStatusPollsModelState(t *testing.T) {
	peer := newRadiancePeer(t, radianceStatusCatalog, 0)
	cfg := statusPeerConfig(t, peer.URL, "qwen", "loading", "preparing", "parked")

	statusEvents := make(chan string, 8)
	cancel := event.On(func(e swaputil.PeerStatusChangedEvent) {
		if e.PeerID == "kitchen" {
			statusEvents <- e.PeerID
		}
	})
	defer cancel()

	pr := startPeer(t, cfg, nil, nil)

	require.Eventually(t, func() bool {
		qwen, okQwen := pr.ModelStatus("kitchen", "qwen")
		loading, okLoading := pr.ModelStatus("kitchen", "loading")
		preparing, okPreparing := pr.ModelStatus("kitchen", "preparing")
		parked, okParked := pr.ModelStatus("kitchen", "parked")
		if !(okQwen && okLoading && okPreparing && okParked) {
			return false
		}
		if qwen.State != "ready" || qwen.ReadySince.IsZero() {
			return false
		}
		if loading.State != "starting" || loading.LoadingProgress == nil || loading.LoadingMessage != "reading" {
			return false
		}
		return preparing.State == "starting" && preparing.LoadingProgress == nil &&
			preparing.LoadingMessage == "preparing" && parked.State == "stopped"
	}, 5*time.Second, 10*time.Millisecond)

	select {
	case <-statusEvents:
	case <-time.After(5 * time.Second):
		t.Fatal("no peer status event")
	}
	assert.Equal(t, "Bearer secret", peer.apiKey.Load())
	assert.Zero(t, peer.eventFetches.Load(), "Radiance peers are polled, not read over /api/events")

	qwen, _ := pr.ModelStatus("kitchen", "qwen")
	qwenReadySince := qwen.ReadySince
	loading, _ := pr.ModelStatus("kitchen", "loading")
	assert.InDelta(t, 0.4, *loading.LoadingProgress, 0.0001)
	parked, _ := pr.ModelStatus("kitchen", "parked")
	assert.Equal(t, "stopped", parked.State)

	peer.payload.Store(`{"object":"list","data":[
		{"id":"qwen","object":"model","owned_by":"radiance","state":"resident"},
		{"id":"loading","object":"model","owned_by":"radiance","state":"resident"},
		{"id":"preparing","object":"model","owned_by":"radiance","state":"loading","load_progress":{"phase":"starting"}},
		{"id":"parked","object":"model","owned_by":"radiance","state":"failed"}
	]}`)
	require.Eventually(t, func() bool {
		qwen, okQwen := pr.ModelStatus("kitchen", "qwen")
		loading, okLoading := pr.ModelStatus("kitchen", "loading")
		preparing, okPreparing := pr.ModelStatus("kitchen", "preparing")
		return okQwen && okLoading && okPreparing &&
			qwen.ReadySince.Equal(qwenReadySince) &&
			loading.State == "ready" && !loading.ReadySince.IsZero() &&
			preparing.State == "starting" && preparing.LoadingProgress == nil &&
			preparing.LoadingMessage == "starting"
	}, 5*time.Second, 10*time.Millisecond)

	loading, _ = pr.ModelStatus("kitchen", "loading")
	loadingReadySince := loading.ReadySince

	peer.payload.Store(`{"object":"list","data":[
		{"id":"qwen","object":"model","owned_by":"radiance","state":"loading","load_progress":{"phase":"reading","read_bytes":10,"total_bytes":50}},
		{"id":"loading","object":"model","owned_by":"radiance","state":"resident"}
	]}`)
	require.Eventually(t, func() bool {
		qwen, okQwen := pr.ModelStatus("kitchen", "qwen")
		loading, okLoading := pr.ModelStatus("kitchen", "loading")
		_, okParked := pr.ModelStatus("kitchen", "parked")
		_, okPreparing := pr.ModelStatus("kitchen", "preparing")
		if !okQwen || !okLoading || okParked || okPreparing {
			return false
		}
		if qwen.State != "starting" || qwen.LoadingProgress == nil ||
			*qwen.LoadingProgress < 0.1999 || *qwen.LoadingProgress > 0.2001 ||
			qwen.LoadingMessage != "reading" {
			return false
		}
		return loading.ReadySince.Equal(loadingReadySince)
	}, 5*time.Second, 10*time.Millisecond)

	qwen, _ = pr.ModelStatus("kitchen", "qwen")
	assert.True(t, qwen.ReadySince.IsZero(), "a loading model is not ready")
	assert.InDelta(t, 0.2, *qwen.LoadingProgress, 0.0001)
	assert.Equal(t, "reading", qwen.LoadingMessage)
}

func TestPeer_RadianceStatusSkipsModelsWithoutState(t *testing.T) {
	peer := newRadiancePeer(t, `{"object":"list","data":[
		{"id":"qwen","object":"model","owned_by":"radiance"}
	]}`, 0)
	cfg := statusPeerConfig(t, peer.URL, "qwen")
	pr := startPeer(t, cfg, nil, nil)

	require.Eventually(t, func() bool {
		return peer.fetches.Load() >= 1
	}, 5*time.Second, 10*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	assert.EqualValues(t, 1, peer.fetches.Load(), "peers without state are not polled")
	_, ok := pr.ModelStatus("kitchen", "qwen")
	assert.False(t, ok)
}

func TestPeer_RadianceStatusRetries4xx(t *testing.T) {
	peer := newRadiancePeer(t, radianceStatusCatalog, 1)
	cfg := statusPeerConfig(t, peer.URL, "qwen")
	pr := startPeer(t, cfg, nil, nil)

	require.Eventually(t, func() bool {
		return peer.fetches.Load() >= 2
	}, 5*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		_, ok := pr.ModelStatus("kitchen", "qwen")
		return !ok
	}, 5*time.Second, 10*time.Millisecond)

	// Restore access after the 403 and wait for the next scheduled poll.
	peer.failAfter.Store(0)
	require.Eventually(t, func() bool {
		st, ok := pr.ModelStatus("kitchen", "qwen")
		return ok && st.State == "ready"
	}, 10*time.Second, 10*time.Millisecond)
	assert.GreaterOrEqual(t, peer.fetches.Load(), int32(3))
	assert.Zero(t, peer.eventFetches.Load())
}

func TestPeer_RadianceStateMapping(t *testing.T) {
	tests := []struct {
		radiance string
		want     string
	}{
		{"resident", "ready"},
		{"loading", "starting"},
		{"waiting", "starting"},
		{"closing", "stopping"},
		{"cold", "stopped"},
		{"failed", "stopped"},
		{"parked", "stopped"},
		{"", ""},
		{"unknown", ""},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, radianceState(tt.radiance), "state %q", tt.radiance)
	}
	assert.Nil(t, radianceLoadingProgress(nil))
	assert.Nil(t, radianceLoadingProgress(&radianceLoadProgress{ReadBytes: 10}))
	progress := radianceLoadingProgress(&radianceLoadProgress{ReadBytes: 25, TotalBytes: 100})
	require.NotNil(t, progress)
	assert.InDelta(t, 0.25, *progress, 0.0001)
	assert.Equal(t, "reading", radianceLoadingMessage(&radianceLoadProgress{Phase: "reading"}))
	assert.Empty(t, radianceLoadingMessage(nil))
}
