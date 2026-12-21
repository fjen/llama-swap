package router

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mostlygeek/llama-swap/internal/config"
	"github.com/mostlygeek/llama-swap/internal/event"
	"github.com/mostlygeek/llama-swap/internal/swaputil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sseModelStatus encodes one modelStatus event in the wire format
// /api/events uses.
func sseModelStatus(models []map[string]any) string {
	data, err := json.Marshal(models)
	if err != nil {
		panic(err)
	}
	message, err := json.Marshal(map[string]string{"type": "modelStatus", "data": string(data)})
	if err != nil {
		panic(err)
	}
	return "event:message\ndata:" + string(message) + "\n\n"
}

type statusPeerFixture struct {
	*httptest.Server
	catalogFetches atomic.Int32
	eventFetches   atomic.Int32
	apiKey         atomic.Value
}

const llamaSwapCatalog = `{"object":"list","data":[
	{"id":"qwen","owned_by":"llama-swap","meta":{"llamaswap":{"type":"model"}}},
	{"id":"loading","owned_by":"llama-swap","meta":{"llamaswap":{"type":"model"}}}
]}`

// newStatusPeer serves catalog at /v1/models and SSE status events at
// /api/events. eventsStatus overrides /api/events with an error status when
// non-zero; a nil events channel returns 404.
func newStatusPeer(t *testing.T, catalog string, events <-chan string, eventsStatus int) *statusPeerFixture {
	t.Helper()
	f := &statusPeerFixture{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			f.catalogFetches.Add(1)
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, catalog)
		case "/api/events":
			f.eventFetches.Add(1)
			f.apiKey.Store(r.Header.Get("Authorization"))
			if eventsStatus != 0 {
				w.WriteHeader(eventsStatus)
				return
			}
			if events == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher, ok := w.(http.Flusher)
			if !ok {
				t.Error("response writer does not support flushing")
				return
			}
			flusher.Flush()
			for {
				select {
				case payload, open := <-events:
					if !open {
						return
					}
					io.WriteString(w, payload)
					flusher.Flush()
				case <-r.Context().Done():
					return
				}
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func statusPeerConfig(t *testing.T, proxy string, models ...string) config.Config {
	t.Helper()
	yaml := "peers:\n  kitchen:\n    proxy: " + proxy + "\n    apiKey: secret\n    models:\n"
	for _, model := range models {
		yaml += "      - " + model + "\n"
	}
	return loadPeerConfig(t, yaml)
}

func TestPeer_StatusStreamReportsModelState(t *testing.T) {
	events := make(chan string, 4)
	events <- sseModelStatus([]map[string]any{
		{"id": "qwen", "state": "ready", "readySince": "2026-12-21T00:00:00Z", "uptimeMs": int64(5000)},
		{"id": "loading", "state": "starting", "loadingProgress": 0.4, "loadingMessage": "loading tensors"},
	})
	peer := newStatusPeer(t, llamaSwapCatalog, events, 0)
	cfg := statusPeerConfig(t, peer.URL, "qwen", "loading")

	statusEvents := make(chan string, 8)
	cancel := event.On(func(e swaputil.PeerStatusChangedEvent) {
		if e.PeerID == "kitchen" {
			statusEvents <- e.PeerID
		}
	})
	defer cancel()

	pr := startPeer(t, cfg, nil, nil)
	select {
	case id := <-statusEvents:
		assert.Equal(t, "kitchen", id)
	case <-time.After(5 * time.Second):
		t.Fatal("no peer status event")
	}

	require.Eventually(t, func() bool {
		st, ok := pr.ModelStatus("kitchen", "qwen")
		return ok && st.State == "ready"
	}, 5*time.Second, 10*time.Millisecond)

	qwen, ok := pr.ModelStatus("kitchen", "qwen")
	require.True(t, ok)
	assert.Equal(t, "ready", qwen.State)
	assert.WithinDuration(t, time.Now().Add(-5*time.Second), qwen.ReadySince, 2*time.Second)
	assert.Nil(t, qwen.LoadingProgress)

	loading, ok := pr.ModelStatus("kitchen", "loading")
	require.True(t, ok)
	assert.Equal(t, "starting", loading.State)
	require.NotNil(t, loading.LoadingProgress)
	assert.InDelta(t, 0.4, *loading.LoadingProgress, 0.0001)
	assert.Equal(t, "loading tensors", loading.LoadingMessage)
	assert.Equal(t, "Bearer secret", peer.apiKey.Load())

	events <- sseModelStatus([]map[string]any{
		{"id": "qwen", "state": "stopped"},
		{"id": "loading", "state": "ready", "uptimeMs": int64(1000)},
	})
	require.Eventually(t, func() bool {
		qwen, okQwen := pr.ModelStatus("kitchen", "qwen")
		loading, okLoading := pr.ModelStatus("kitchen", "loading")
		return okQwen && qwen.State == "stopped" &&
			okLoading && loading.State == "ready" && loading.LoadingProgress == nil
	}, 5*time.Second, 10*time.Millisecond)

	loading, _ = pr.ModelStatus("kitchen", "loading")
	assert.Equal(t, "ready", loading.State)
	assert.Nil(t, loading.LoadingProgress, "progress is cleared when the model is ready")
	assert.Empty(t, loading.LoadingMessage)
	assert.WithinDuration(t, time.Now().Add(-time.Second), loading.ReadySince, 2*time.Second)

	close(events)
	require.Eventually(t, func() bool {
		_, ok := pr.ModelStatus("kitchen", "qwen")
		return !ok
	}, 5*time.Second, 10*time.Millisecond)
}

func TestPeer_StatusRetainsStateAcrossStreamDrop(t *testing.T) {
	events := make(chan string, 1)
	events <- sseModelStatus([]map[string]any{
		{"id": "qwen", "state": "ready", "uptimeMs": int64(1000)},
	})
	close(events)
	peer := newStatusPeer(t, llamaSwapCatalog, events, 0)
	cfg := statusPeerConfig(t, peer.URL, "qwen")
	pr := startPeer(t, cfg, nil, nil)

	require.Eventually(t, func() bool {
		st, ok := pr.ModelStatus("kitchen", "qwen")
		return ok && st.State == "ready"
	}, 5*time.Second, 10*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	st, ok := pr.ModelStatus("kitchen", "qwen")
	require.True(t, ok, "a working stream's state survives the reconnect window")
	assert.Equal(t, "ready", st.State)
}

func TestPeer_StatusSkipsNonLlamaSwapPeer(t *testing.T) {
	peer := newStatusPeer(t, `{"object":"list","data":[{"id":"qwen","name":"Qwen"}]}`, nil, 0)
	cfg := statusPeerConfig(t, peer.URL, "qwen")
	pr := startPeer(t, cfg, nil, nil)

	require.Eventually(t, func() bool {
		return peer.catalogFetches.Load() > 0
	}, 5*time.Second, 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	assert.Zero(t, peer.eventFetches.Load(), "non-llama-swap peers have no status stream")
	_, ok := pr.ModelStatus("kitchen", "qwen")
	assert.False(t, ok)
}

func TestPeer_StatusRetriesUnavailableStream(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusNotFound} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			peer := newStatusPeer(t, llamaSwapCatalog, nil, status)
			cfg := statusPeerConfig(t, peer.URL, "qwen")
			pr := startPeer(t, cfg, nil, nil)

			require.Eventually(t, func() bool {
				return peer.eventFetches.Load() >= 2
			}, 5*time.Second, 10*time.Millisecond)
			_, ok := pr.ModelStatus("kitchen", "qwen")
			assert.False(t, ok)
		})
	}
}

func TestPeer_StatusStreamMapsAliasesAndIgnoresUnknownStates(t *testing.T) {
	events := make(chan string, 4)
	events <- sseModelStatus([]map[string]any{
		{"id": "qwen", "state": "ready", "uptimeMs": int64(5000), "aliases": []string{"qwen-alias", "other"}},
		{"id": "other", "state": "stopped"},
		{"id": "bogus", "state": "surprise"},
	})
	peer := newStatusPeer(t, llamaSwapCatalog, events, 0)
	cfg := statusPeerConfig(t, peer.URL, "qwen", "qwen-alias", "other", "bogus")
	pr := startPeer(t, cfg, nil, nil)

	require.Eventually(t, func() bool {
		qwen, okQwen := pr.ModelStatus("kitchen", "qwen")
		alias, okAlias := pr.ModelStatus("kitchen", "qwen-alias")
		other, okOther := pr.ModelStatus("kitchen", "other")
		return okQwen && okAlias && okOther &&
			qwen.State == "ready" && alias.State == "ready" && other.State == "stopped"
	}, 5*time.Second, 10*time.Millisecond)

	qwen, _ := pr.ModelStatus("kitchen", "qwen")
	alias, _ := pr.ModelStatus("kitchen", "qwen-alias")
	assert.True(t, alias.ReadySince.Equal(qwen.ReadySince), "alias shares the model's ready time")
	_, ok := pr.ModelStatus("kitchen", "bogus")
	assert.False(t, ok, "unknown states are ignored")
	_, ok = pr.ModelStatus("kitchen", "other")
	assert.True(t, ok, "canonical IDs win over another model's alias")
}

const selectorCatalog = `{"object":"list","data":[
	{"id":"qwen","owned_by":"llama-swap","meta":{"llamaswap":{"type":"model"}}},
	{"id":"other","owned_by":"llama-swap","meta":{"llamaswap":{"type":"model"}}},
	{"id":"pick","owned_by":"llama-swap","meta":{"llamaswap":{"type":"selector","strategy":"spillover","targets":["qwen","other"]}}},
	{"id":"pinned","owned_by":"llama-swap","meta":{"llamaswap":{"type":"selector","strategy":"pin","targets":["other","qwen"]}}}
]}`

func TestPeer_StatusStreamDerivesSelectorStatus(t *testing.T) {
	events := make(chan string, 4)
	events <- sseModelStatus([]map[string]any{
		{"id": "qwen", "state": "ready", "uptimeMs": int64(5000)},
		{"id": "other", "state": "stopped"},
	})
	peer := newStatusPeer(t, selectorCatalog, events, 0)
	cfg := statusPeerConfig(t, peer.URL, "qwen", "other", "pick", "pinned")
	pr := startPeer(t, cfg, nil, nil)

	require.Eventually(t, func() bool {
		pick, okPick := pr.ModelStatus("kitchen", "pick")
		pinned, okPinned := pr.ModelStatus("kitchen", "pinned")
		return okPick && okPinned && pick.State == "ready" && pinned.State == "stopped"
	}, 5*time.Second, 10*time.Millisecond)

	events <- sseModelStatus([]map[string]any{
		{"id": "qwen", "state": "starting", "loadingProgress": 0.5, "loadingMessage": "loading tensors"},
		{"id": "other", "state": "stopped"},
	})
	require.Eventually(t, func() bool {
		pick, okPick := pr.ModelStatus("kitchen", "pick")
		pinned, okPinned := pr.ModelStatus("kitchen", "pinned")
		return okPick && okPinned && pick.State == "starting" &&
			pick.LoadingProgress != nil && pick.LoadingMessage == "loading tensors" &&
			pinned.State == "stopped"
	}, 5*time.Second, 10*time.Millisecond)
}

func TestPeer_StatusDerivesSelectorAfterCatalogRefresh(t *testing.T) {
	events := make(chan string)
	peer := newStatusPeer(t, selectorCatalog, events, 0)
	cfg := loadPeerConfig(t, `
peers:
  kitchen:
    proxy: `+peer.URL+`
    apiKey: secret
    models:
      - add .*
`)
	pr, err := NewPeer(cfg, testLogger)
	require.NoError(t, err)
	t.Cleanup(func() { pr.Shutdown(time.Second) })
	pr.catalogStatus = map[string]*PeerCatalogStatus{"kitchen": {PeerID: "kitchen"}}

	require.NoError(t, pr.applyPeerStatusEvent("kitchen", `[
		{"id":"qwen","state":"ready","uptimeMs":5000},
		{"id":"other","state":"stopped"}
	]`))
	_, ok := pr.ModelStatus("kitchen", "pick")
	assert.False(t, ok, "selector is not cached before catalog discovery")

	statusEvents := make(chan string, 2)
	cancel := event.On(func(e swaputil.PeerStatusChangedEvent) {
		if e.PeerID == "kitchen" {
			statusEvents <- e.PeerID
		}
	})
	defer cancel()

	_, err = pr.applyCatalog("kitchen", cfg.Peers["kitchen"], []byte(selectorCatalog), "test", time.Now())
	require.NoError(t, err)

	pick, okPick := pr.ModelStatus("kitchen", "pick")
	pinned, okPinned := pr.ModelStatus("kitchen", "pinned")
	require.True(t, okPick)
	require.True(t, okPinned)
	assert.Equal(t, "ready", pick.State)
	assert.Equal(t, "stopped", pinned.State)
	select {
	case id := <-statusEvents:
		assert.Equal(t, "kitchen", id)
	case <-time.After(time.Second):
		t.Fatal("catalog admission did not emit a peer status event")
	}
}

func TestPeer_StatusStreamProbesEmptyCatalogWithLiteralModels(t *testing.T) {
	events := make(chan string, 4)
	events <- sseModelStatus([]map[string]any{
		{"id": "qwen", "state": "ready", "uptimeMs": int64(1000)},
	})
	peer := newStatusPeer(t, `{"object":"list","data":[]}`, events, 0)
	cfg := statusPeerConfig(t, peer.URL, "qwen")
	pr := startPeer(t, cfg, nil, nil)

	require.Eventually(t, func() bool {
		st, ok := pr.ModelStatus("kitchen", "qwen")
		return ok && st.State == "ready"
	}, 5*time.Second, 10*time.Millisecond)
	assert.Greater(t, peer.eventFetches.Load(), int32(0))
}

func TestPeer_StatusStreamReportsDelivered(t *testing.T) {
	t.Run("closes without an event", func(t *testing.T) {
		events := make(chan string)
		close(events)
		peer := newStatusPeer(t, llamaSwapCatalog, events, 0)
		cfg := statusPeerConfig(t, peer.URL, "qwen")
		pr, err := NewPeer(cfg, testLogger)
		require.NoError(t, err)
		t.Cleanup(func() { pr.Shutdown(time.Second) })

		delivered, err := pr.readStatusStream(pr.byID["kitchen"], cfg.Peers["kitchen"])
		assert.False(t, delivered)
		assert.NoError(t, err)
	})

	t.Run("delivers an event", func(t *testing.T) {
		events := make(chan string, 1)
		events <- sseModelStatus([]map[string]any{
			{"id": "qwen", "state": "ready", "uptimeMs": int64(1000)},
		})
		close(events)
		peer := newStatusPeer(t, llamaSwapCatalog, events, 0)
		cfg := statusPeerConfig(t, peer.URL, "qwen")
		pr, err := NewPeer(cfg, testLogger)
		require.NoError(t, err)
		t.Cleanup(func() { pr.Shutdown(time.Second) })

		delivered, err := pr.readStatusStream(pr.byID["kitchen"], cfg.Peers["kitchen"])
		assert.True(t, delivered)
		assert.NoError(t, err)
	})

	t.Run("accepts an event larger than a catalog", func(t *testing.T) {
		events := make(chan string, 1)
		events <- sseModelStatus([]map[string]any{
			{"id": "qwen", "state": "starting", "loadingMessage": strings.Repeat("x", 4_050_000)},
		})
		close(events)
		peer := newStatusPeer(t, llamaSwapCatalog, events, 0)
		cfg := statusPeerConfig(t, peer.URL, "qwen")
		pr, err := NewPeer(cfg, testLogger)
		require.NoError(t, err)
		t.Cleanup(func() { pr.Shutdown(time.Second) })

		delivered, err := pr.readStatusStream(pr.byID["kitchen"], cfg.Peers["kitchen"])
		assert.True(t, delivered)
		assert.NoError(t, err)
	})
}
