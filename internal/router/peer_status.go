package router

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/mostlygeek/llama-swap/internal/config"
	"github.com/mostlygeek/llama-swap/internal/event"
	"github.com/mostlygeek/llama-swap/internal/process"
	"github.com/mostlygeek/llama-swap/internal/swaputil"
)

const (
	// maxPeerStatusLineBytes caps one /api/events data line. The modelStatus
	// event carries the peer's full model list in one line, and the payload is
	// JSON-encoded inside the SSE envelope, so allow for escaping and the
	// additional per-model status fields on top of maxPeerCatalogBytes.
	maxPeerStatusLineBytes = 16_000_000

	peerStatusMinBackoff = time.Second
	peerStatusMaxBackoff = 30 * time.Second

	// Only enforce an idle timeout after a peer sends an SSE keepalive comment,
	// so older peers without keepalives are not disconnected periodically.
	peerStatusIdleTimeout = time.Minute
)

// peerStatusSource identifies how a peer reports model state. A peer runs one
// server family, so catalog discovery picks one source for it.
type peerStatusSource int

const (
	peerStatusSourceNone peerStatusSource = iota
	peerStatusSourceLlamaSwap
	peerStatusSourceRadiance
)

// PeerModelStatus is the latest state a peer reported for one of its models.
type PeerModelStatus struct {
	State           string
	ReadySince      time.Time
	LoadingProgress *float64
	LoadingMessage  string
	// remoteReadySince is the peer's RFC 3339 ready time, used to keep
	// ReadySince stable across status payloads. ReadySince is derived from
	// the peer's uptimeMs so clock skew between hosts cannot skew uptime.
	remoteReadySince string
}

// startStatusWatch starts the peer's status watcher once. It is called after
// a catalog fetch identifies the peer's status source.
func (r *Peer) startStatusWatch(member *peerMember, peer config.PeerConfig, source peerStatusSource) {
	member.statusOnce.Do(func() {
		switch source {
		case peerStatusSourceLlamaSwap:
			go r.watchStatus(member, peer)
		case peerStatusSourceRadiance:
			go r.pollRadianceStatus(member, peer)
		}
	})
}

// waitStatusRetry waits for the next attempt by either status watcher. The
// delay is base after success and grows from backoff to peerStatusMaxBackoff
// after failure. It reports false when the router shuts down while waiting.
func (r *Peer) waitStatusRetry(base time.Duration, backoff *time.Duration, ok bool) bool {
	next := base
	if ok {
		*backoff = base
	} else {
		next = *backoff
		*backoff = min(*backoff*2, peerStatusMaxBackoff)
	}
	timer := time.NewTimer(next)
	select {
	case <-r.shutdownCtx.Done():
		timer.Stop()
		return false
	case <-timer.C:
		return true
	}
}

func (r *Peer) watchStatus(member *peerMember, peer config.PeerConfig) {
	backoff := peerStatusMinBackoff
	warnedOversized := false
	for {
		if r.shutdownCtx.Err() != nil {
			return
		}
		delivered, err := r.readStatusStream(member, peer)
		if r.shutdownCtx.Err() != nil {
			return
		}
		// Keep the last status across one reconnect after a working stream. A
		// retry that cannot deliver an event clears it instead of showing
		// stale state indefinitely.
		if !delivered {
			r.clearPeerStatus(member.peerID)
		}
		if errors.Is(err, bufio.ErrTooLong) && !warnedOversized {
			r.logger.Warnf("peer %s: model status event exceeds %d bytes: %v", member.peerID, maxPeerStatusLineBytes, err)
			warnedOversized = true
		}
		if err != nil {
			r.logger.Debugf("peer %s: status stream: %v", member.peerID, err)
		}
		if delivered {
			warnedOversized = false
		}
		if !r.waitStatusRetry(peerStatusMinBackoff, &backoff, delivered) {
			return
		}
	}
}

// readStatusStream reads modelStatus events until the stream ends. delivered
// reports whether at least one modelStatus event was applied, so watchStatus
// only resets its backoff after a working stream.
func (r *Peer) readStatusStream(member *peerMember, peer config.PeerConfig) (bool, error) {
	ctx, cancel := context.WithCancel(r.shutdownCtx)
	defer cancel()

	u := peer.ProxyURL.JoinPath("/api/events")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Accept", "text/event-stream")
	if member.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+member.apiKey)
		req.Header.Set("x-api-key", member.apiKey)
	}

	client := &http.Client{
		Transport: member.transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return false, fmt.Errorf("GET %s: unexpected status %s", u.Redacted(), resp.Status)
	}
	if !strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		return false, fmt.Errorf("GET %s: response is not an event stream", u.Redacted())
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), maxPeerStatusLineBytes)
	delivered := false
	var idleTimer *time.Timer
	defer func() {
		if idleTimer != nil {
			idleTimer.Stop()
		}
	}()
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, ":") {
			if idleTimer == nil {
				idleTimer = time.AfterFunc(peerStatusIdleTimeout, cancel)
			} else {
				idleTimer.Reset(peerStatusIdleTimeout)
			}
			continue
		}
		if idleTimer != nil {
			idleTimer.Reset(peerStatusIdleTimeout)
		}
		data, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue
		}
		data = strings.TrimPrefix(data, " ")
		var message struct {
			Type string `json:"type"`
			Data string `json:"data"`
		}
		if err := json.Unmarshal([]byte(data), &message); err != nil {
			continue
		}
		if message.Type != "modelStatus" {
			continue
		}
		if err := r.applyPeerStatusEvent(member.peerID, message.Data); err != nil {
			r.logger.Debugf("peer %s: model status payload: %v", member.peerID, err)
			continue
		}
		delivered = true
	}
	return delivered, scanner.Err()
}

type remoteModelStatus struct {
	ID              string   `json:"id"`
	Aliases         []string `json:"aliases"`
	State           string   `json:"state"`
	ReadySince      string   `json:"readySince"`
	UptimeMs        int64    `json:"uptimeMs"`
	LoadingProgress *float64 `json:"loadingProgress"`
	LoadingMessage  string   `json:"loadingMessage"`
}

// applyPeerStatusEvent replaces the peer's cached states with one llama-swap
// modelStatus event. Models missing from the event (or with no state) lose
// status, so a peer that drops a model does not keep reporting it.
func (r *Peer) applyPeerStatusEvent(peerID, data string) error {
	var remote []remoteModelStatus
	if err := json.Unmarshal([]byte(data), &remote); err != nil {
		return err
	}

	now := time.Now()
	r.statusMu.RLock()
	previous := r.peerStatuses[peerID]
	r.statusMu.RUnlock()

	next := make(map[string]PeerModelStatus, len(remote))
	type aliasSource struct {
		aliases []string
		status  PeerModelStatus
	}
	aliases := make([]aliasSource, 0, len(remote))
	for _, item := range remote {
		if item.ID == "" || !validPeerState(item.State) {
			continue
		}
		st := PeerModelStatus{
			State:            item.State,
			remoteReadySince: item.ReadySince,
		}
		if item.State == string(process.StateReady) {
			if prev, ok := previous[item.ID]; ok &&
				prev.State == item.State &&
				prev.remoteReadySince == item.ReadySince &&
				!prev.ReadySince.IsZero() {
				st.ReadySince = prev.ReadySince
			} else if item.UptimeMs > 0 {
				st.ReadySince = now.Add(-time.Duration(item.UptimeMs) * time.Millisecond)
			} else if t, err := time.Parse(time.RFC3339, item.ReadySince); err == nil {
				st.ReadySince = t
			}
		}
		if item.State == string(process.StateStarting) {
			st.LoadingProgress = item.LoadingProgress
			st.LoadingMessage = item.LoadingMessage
		}
		next[item.ID] = st
		if len(item.Aliases) > 0 {
			aliases = append(aliases, aliasSource{aliases: item.Aliases, status: st})
		}
	}
	for _, source := range aliases {
		for _, alias := range source.aliases {
			if alias == "" {
				continue
			}
			// A canonical model ID from the same payload takes precedence over
			// another model's alias.
			if _, canonical := next[alias]; canonical {
				continue
			}
			next[alias] = source.status
		}
	}
	r.setPeerStatuses(peerID, next)
	return nil
}

func validPeerState(state string) bool {
	switch process.ProcessState(state) {
	case process.StateStopped,
		process.StateStarting,
		process.StateReady,
		process.StateStopping,
		process.StateShutdown:
		return true
	default:
		return false
	}
}

// addPeerSelectorStatuses derives status for peer selectors from their
// targets. A remote llama-swap's modelStatus event lists only concrete models
// and peer entries, so a selector imported from its catalog has no entry of
// its own.
func (r *Peer) addPeerSelectorStatuses(peerID string, statuses map[string]PeerModelStatus) {
	for _, modelID := range r.cfg.PeerModelIDs(peerID) {
		if _, ok := statuses[modelID]; ok {
			continue
		}
		record, ok := r.cfg.PeerModelRecord(peerID, modelID)
		if !ok {
			continue
		}
		if st, ok := selectorPeerStatus(record, statuses); ok {
			statuses[modelID] = st
		}
	}
}

// refreshPeerSelectorStatuses re-derives selector statuses from the cached
// model statuses after a catalog refresh admits a selector.
func (r *Peer) refreshPeerSelectorStatuses(peerID string) {
	r.statusMu.Lock()
	current := r.peerStatuses[peerID]
	if len(current) == 0 {
		r.statusMu.Unlock()
		return
	}
	next := make(map[string]PeerModelStatus, len(current))
	for id, st := range current {
		next[id] = st
	}
	r.addPeerSelectorStatuses(peerID, next)
	changed := !peerStatusMapsEqual(current, next)
	if changed {
		r.peerStatuses[peerID] = next
	}
	r.statusMu.Unlock()
	if changed {
		event.Emit(swaputil.PeerStatusChangedEvent{PeerID: peerID})
	}
}

func selectorPeerStatus(record map[string]any, statuses map[string]PeerModelStatus) (PeerModelStatus, bool) {
	meta, _ := record["meta"].(map[string]any)
	llamaSwap, _ := meta["llamaswap"].(map[string]any)
	if llamaSwap["type"] != "selector" {
		return PeerModelStatus{}, false
	}
	rawTargets, _ := llamaSwap["targets"].([]any)
	targets := make([]string, 0, len(rawTargets))
	for _, raw := range rawTargets {
		if target, ok := raw.(string); ok && target != "" {
			targets = append(targets, target)
		}
	}
	if len(targets) == 0 {
		return PeerModelStatus{}, false
	}
	if llamaSwap["strategy"] == config.SelectorStrategyPin {
		targets = targets[:1]
	}
	known := 0
	var starting *PeerModelStatus
	for _, target := range targets {
		st, ok := statuses[target]
		if !ok {
			continue
		}
		known++
		switch st.State {
		case string(process.StateReady):
			return PeerModelStatus{State: st.State, ReadySince: st.ReadySince}, true
		case string(process.StateStarting):
			if starting == nil {
				copy := st
				starting = &copy
			}
		}
	}
	if starting != nil {
		return *starting, true
	}
	if known == len(targets) {
		return PeerModelStatus{State: string(process.StateStopped)}, true
	}
	return PeerModelStatus{}, false
}

func (r *Peer) ModelStatus(peerID, modelID string) (PeerModelStatus, bool) {
	r.statusMu.RLock()
	defer r.statusMu.RUnlock()
	models := r.peerStatuses[peerID]
	if models == nil {
		return PeerModelStatus{}, false
	}
	st, ok := models[modelID]
	return st, ok
}

func (r *Peer) setPeerStatuses(peerID string, next map[string]PeerModelStatus) {
	r.statusMu.Lock()
	r.addPeerSelectorStatuses(peerID, next)
	previous := r.peerStatuses[peerID]
	changed := !peerStatusMapsEqual(previous, next)
	if len(next) == 0 {
		delete(r.peerStatuses, peerID)
	} else {
		r.peerStatuses[peerID] = next
	}
	r.statusMu.Unlock()
	if changed {
		event.Emit(swaputil.PeerStatusChangedEvent{PeerID: peerID})
	}
}

func (r *Peer) clearPeerStatus(peerID string) {
	r.statusMu.Lock()
	had := len(r.peerStatuses[peerID]) > 0
	delete(r.peerStatuses, peerID)
	r.statusMu.Unlock()
	if had {
		event.Emit(swaputil.PeerStatusChangedEvent{PeerID: peerID})
	}
}

func peerStatusMapsEqual(a, b map[string]PeerModelStatus) bool {
	if len(a) != len(b) {
		return false
	}
	for id, left := range a {
		right, ok := b[id]
		if !ok || !peerModelStatusEqual(left, right) {
			return false
		}
	}
	return true
}

func peerModelStatusEqual(a, b PeerModelStatus) bool {
	if a.State != b.State ||
		a.LoadingMessage != b.LoadingMessage ||
		a.remoteReadySince != b.remoteReadySince ||
		!a.ReadySince.Equal(b.ReadySince) {
		return false
	}
	if (a.LoadingProgress == nil) != (b.LoadingProgress == nil) {
		return false
	}
	if a.LoadingProgress != nil && *a.LoadingProgress != *b.LoadingProgress {
		return false
	}
	return true
}
