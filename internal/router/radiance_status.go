package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/mostlygeek/llama-swap/internal/config"
	"github.com/mostlygeek/llama-swap/internal/process"
)

const (
	// Radiance's model list carries state and load progress for every model
	// and does not touch a running engine. Its own dashboard polls at 1-5 Hz.
	peerStatusPollInterval = 2 * time.Second
	peerStatusPollTimeout  = 10 * time.Second
)

// pollRadianceStatus reads a Radiance peer's model list on an interval until
// the router shuts down.
func (r *Peer) pollRadianceStatus(member *peerMember, peer config.PeerConfig) {
	backoff := peerStatusPollInterval
	for {
		if r.shutdownCtx.Err() != nil {
			return
		}

		err := r.pollRadianceStatusOnce(member, peer)
		if r.shutdownCtx.Err() != nil {
			return
		}
		if err != nil {
			r.clearPeerStatus(member.peerID)
			r.logger.Debugf("peer %s: status poll: %v", member.peerID, err)
		}

		if !r.waitStatusRetry(peerStatusPollInterval, &backoff, err == nil) {
			return
		}
	}
}

func (r *Peer) pollRadianceStatusOnce(member *peerMember, peer config.PeerConfig) error {
	ctx, cancel := context.WithTimeout(r.shutdownCtx, peerStatusPollTimeout)
	defer cancel()

	u := peer.ProxyURL.JoinPath(peer.Catalog.Path)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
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
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("GET %s: unexpected status %s", u.Redacted(), resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPeerCatalogBytes+1))
	if err != nil {
		return err
	}
	if len(body) > maxPeerCatalogBytes {
		return fmt.Errorf("GET %s: response is larger than %d bytes", u.Redacted(), maxPeerCatalogBytes)
	}
	return r.applyRadianceStatus(member.peerID, body)
}

type radianceLoadProgress struct {
	Phase      string `json:"phase"`
	ReadBytes  int64  `json:"read_bytes"`
	TotalBytes int64  `json:"total_bytes"`
}

// applyRadianceStatus replaces the peer's cached states with one Radiance
// model list. Models missing from the list or with an unrecognized state lose
// their status, so a peer that drops a model does not keep reporting it.
func (r *Peer) applyRadianceStatus(peerID string, body []byte) error {
	var list struct {
		Data []struct {
			ID           string                `json:"id"`
			State        string                `json:"state"`
			LoadProgress *radianceLoadProgress `json:"load_progress"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &list); err != nil {
		return fmt.Errorf("parsing model list: %w", err)
	}
	if list.Data == nil {
		return errors.New("parsing model list: no data array")
	}

	now := time.Now()
	r.statusMu.RLock()
	previous := r.peerStatuses[peerID]
	r.statusMu.RUnlock()

	next := make(map[string]PeerModelStatus, len(list.Data))
	for _, item := range list.Data {
		state := radianceState(item.State)
		if item.ID == "" || state == "" {
			continue
		}
		st := PeerModelStatus{State: state}
		if state == string(process.StateReady) {
			if prev, ok := previous[item.ID]; ok &&
				prev.State == state &&
				!prev.ReadySince.IsZero() {
				st.ReadySince = prev.ReadySince
			} else {
				st.ReadySince = now
			}
		}
		if state == string(process.StateStarting) {
			st.LoadingProgress = radianceLoadingProgress(item.LoadProgress)
			st.LoadingMessage = radianceLoadingMessage(item.LoadProgress)
		}
		next[item.ID] = st
	}
	r.setPeerStatuses(peerID, next)
	return nil
}

func radianceState(state string) string {
	switch state {
	case "resident":
		return string(process.StateReady)
	case "loading", "waiting":
		return string(process.StateStarting)
	case "closing":
		return string(process.StateStopping)
	case "cold", "failed", "parked":
		return string(process.StateStopped)
	default:
		return ""
	}
}

func radianceLoadingProgress(lp *radianceLoadProgress) *float64 {
	if lp == nil || lp.TotalBytes <= 0 {
		return nil
	}
	progress := float64(lp.ReadBytes) / float64(lp.TotalBytes)
	return &progress
}

func radianceLoadingMessage(lp *radianceLoadProgress) string {
	if lp == nil {
		return ""
	}
	return lp.Phase
}
