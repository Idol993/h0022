package sdk

import (
	"context"
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"regexp"
	"sync"
	"time"
)

type FlagType string

const (
	FlagTypeBoolean FlagType = "boolean"
	FlagTypeNumber  FlagType = "number"
	FlagTypeString  FlagType = "string"
)

type Operator string

const (
	OpIn      Operator = "in"
	OpEquals  Operator = "equals"
	OpRegex   Operator = "regex"
	OpNotIn   Operator = "not_in"
	OpGt      Operator = "gt"
	OpLt      Operator = "lt"
)

type Condition struct {
	Attribute string      `json:"attribute"`
	Operator  Operator    `json:"operator"`
	Values    interface{} `json:"values"`
}

type RolloutRule struct {
	ID          string      `json:"id"`
	Name        string      `json:"name"`
	Conditions  []Condition `json:"conditions"`
	Weight      int         `json:"weight"`
	StartTime   *time.Time  `json:"start_time,omitempty"`
	EndTime     *time.Time  `json:"end_time,omitempty"`
	Description string      `json:"description,omitempty"`
}

type Flag struct {
	ID           string     `json:"id"`
	Name         string     `json:"name"`
	Key          string     `json:"key"`
	Enabled      bool       `json:"enabled"`
	Type         FlagType   `json:"type"`
	Value        string     `json:"value"`
	DefaultValue string     `json:"default_value"`
	RolloutRules string     `json:"rollout_rules"`
	ScheduledAt  *time.Time `json:"scheduled_at,omitempty"`
	Version      int        `json:"version"`
	UpdatedAt    time.Time  `json:"updated_at"`
}

type EvaluationDetail struct {
	MatchedRuleID   string `json:"matched_rule_id,omitempty"`
	MatchedRuleName string `json:"matched_rule_name,omitempty"`
	Reason          string `json:"reason"`
	WeightHash      uint32 `json:"weight_hash,omitempty"`
	WeightPercent   int    `json:"weight_percent,omitempty"`
}

type EvaluationResult struct {
	Key     string           `json:"key"`
	Enabled bool             `json:"enabled"`
	Value   interface{}      `json:"value"`
	Type    FlagType         `json:"type"`
	Detail  *EvaluationDetail `json:"detail,omitempty"`
}

type syncDelta struct {
	IsFull   bool     `json:"is_full"`
	BaseETag string   `json:"base_etag,omitempty"`
	Flags    []Flag   `json:"flags,omitempty"`
	Added    []Flag   `json:"added,omitempty"`
	Updated  []Flag   `json:"updated,omitempty"`
	Deleted  []string `json:"deleted,omitempty"`
	ETag     string   `json:"etag"`
}

type OnChangeCallback func(added []Flag, updated []Flag, deleted []string)

type SyncStats struct {
	LastSyncTime time.Time `json:"last_sync_time"`
	ETag         string    `json:"etag"`
	IsFullSync   bool      `json:"is_full_sync"`
	ChangeCount  int       `json:"change_count"`
	LastError    string    `json:"last_error,omitempty"`
	LastErrorAt  time.Time `json:"last_error_at,omitempty"`
	CachedFlags  int       `json:"cached_flags"`
}

type Client struct {
	serverURL        string
	apiKey           string
	pollInterval     time.Duration
	httpClient       *http.Client
	cache            sync.Map
	etag             string
	useTimestampMode bool
	lastSyncTime     time.Time
	stopCh           chan struct{}
	mu               sync.RWMutex
	logger           *log.Logger
	onChange         OnChangeCallback

	syncStats SyncStats
}

type ClientOption func(*Client)

func WithHTTPClient(hc *http.Client) ClientOption {
	return func(c *Client) {
		c.httpClient = hc
	}
}

func WithLogger(l *log.Logger) ClientOption {
	return func(c *Client) {
		c.logger = l
	}
}

func WithPollInterval(d time.Duration) ClientOption {
	return func(c *Client) {
		c.pollInterval = d
	}
}

func WithOnChange(cb OnChangeCallback) ClientOption {
	return func(c *Client) {
		c.onChange = cb
	}
}

func WithTimestampMode(enabled bool) ClientOption {
	return func(c *Client) {
		c.useTimestampMode = enabled
	}
}

func NewClient(serverURL, apiKey string, opts ...ClientOption) *Client {
	c := &Client{
		serverURL:    serverURL,
		apiKey:       apiKey,
		pollInterval: 5 * time.Second,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
		stopCh: make(chan struct{}),
		logger: log.New(io.Discard, "[FeatureFlagSDK] ", log.LstdFlags),
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

func (c *Client) Start(ctx context.Context) error {
	if err := c.syncFull(ctx); err != nil {
		c.recordSyncError(err)
		c.logger.Printf("Initial sync failed: %v (will retry)", err)
	}
	go c.pollLoop(ctx)
	return nil
}

func (c *Client) Stop() {
	close(c.stopCh)
}

func (c *Client) pollLoop(ctx context.Context) {
	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.stopCh:
			return
		case <-ticker.C:
			if err := c.syncIncremental(ctx); err != nil {
				c.recordSyncError(err)
				c.logger.Printf("Incremental sync failed: %v", err)
			}
		}
	}
}

func (c *Client) doSyncRequest(ctx context.Context, useETag bool, since time.Time) (*syncDelta, int, error) {
	url := fmt.Sprintf("%s/api/flags/sync", c.serverURL)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("X-API-Key", c.apiKey)
	req.Header.Set("Accept", "application/json")

	if useETag {
		c.mu.RLock()
		currentETag := c.etag
		c.mu.RUnlock()
		if currentETag != "" {
			req.Header.Set("If-None-Match", currentETag)
		}
	}

	if !since.IsZero() {
		q := req.URL.Query()
		q.Set("since", since.Format(time.RFC3339))
		req.URL.RawQuery = q.Encode()
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotModified {
		return nil, http.StatusNotModified, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, resp.StatusCode, fmt.Errorf("sync failed: status=%d body=%s", resp.StatusCode, string(body))
	}

	var delta syncDelta
	if err := json.NewDecoder(resp.Body).Decode(&delta); err != nil {
		return nil, resp.StatusCode, fmt.Errorf("decode sync delta: %w", err)
	}
	return &delta, resp.StatusCode, nil
}

func (c *Client) loadFlags(flags []Flag) {
	newKeys := make(map[string]struct{}, len(flags))
	for _, f := range flags {
		newKeys[f.Key] = struct{}{}
		c.cache.Store(f.Key, f)
	}

	existingKeys := make([]string, 0)
	c.cache.Range(func(key, _ interface{}) bool {
		if k, ok := key.(string); ok {
			existingKeys = append(existingKeys, k)
		}
		return true
	})
	for _, k := range existingKeys {
		if _, exists := newKeys[k]; !exists {
			c.cache.Delete(k)
		}
	}
}

func (c *Client) mergeDelta(delta *syncDelta) (added []Flag, updated []Flag, deleted []string) {
	for _, f := range delta.Added {
		c.cache.Store(f.Key, f)
		added = append(added, f)
	}
	for _, f := range delta.Updated {
		c.cache.Store(f.Key, f)
		updated = append(updated, f)
	}
	for _, k := range delta.Deleted {
		c.cache.Delete(k)
		deleted = append(deleted, k)
	}
	return
}

func (c *Client) triggerOnChange(added, updated []Flag, deleted []string) {
	if c.onChange != nil && (len(added)+len(updated)+len(deleted) > 0) {
		defer func() {
			if r := recover(); r != nil {
				c.logger.Printf("OnChange callback panicked: %v", r)
			}
		}()
		c.onChange(added, updated, deleted)
	}
}

func (c *Client) applyDelta(delta *syncDelta, isFull bool) {
	if delta == nil {
		return
	}

	now := time.Now()
	isFullSync := delta.IsFull || isFull
	changeCount := 0

	if isFullSync {
		beforeKeys := make(map[string]struct{})
		c.cache.Range(func(k, _ interface{}) bool {
			if s, ok := k.(string); ok {
				beforeKeys[s] = struct{}{}
			}
			return true
		})

		c.loadFlags(delta.Flags)

		changeCount = len(delta.Flags) + len(beforeKeys)
		if len(delta.Flags) < len(beforeKeys) {
			changeCount = len(beforeKeys)
		}

		if c.onChange != nil {
			var added, updated []Flag
			var deleted []string

			afterKeySet := make(map[string]struct{})
			for _, f := range delta.Flags {
				afterKeySet[f.Key] = struct{}{}
				if _, wasThere := beforeKeys[f.Key]; wasThere {
					updated = append(updated, f)
				} else {
					added = append(added, f)
				}
			}
			for k := range beforeKeys {
				if _, stillThere := afterKeySet[k]; !stillThere {
					deleted = append(deleted, k)
				}
			}

			c.triggerOnChange(added, updated, deleted)
		}
	} else {
		added, updated, deleted := c.mergeDelta(delta)
		changeCount = len(added) + len(updated) + len(deleted)
		c.logger.Printf("Merge delta: +%d ~%d -%d",
			len(added), len(updated), len(deleted))
		c.triggerOnChange(added, updated, deleted)
	}

	if delta.ETag != "" {
		c.mu.Lock()
		c.etag = delta.ETag
		c.mu.Unlock()
	}
	c.lastSyncTime = now

	cachedCount := 0
	c.cache.Range(func(_, _ interface{}) bool {
		cachedCount++
		return true
	})

	c.mu.Lock()
	c.syncStats = SyncStats{
		LastSyncTime: now,
		ETag:         c.etag,
		IsFullSync:   isFullSync,
		ChangeCount:  changeCount,
		LastError:    c.syncStats.LastError,
		LastErrorAt:  c.syncStats.LastErrorAt,
		CachedFlags:  cachedCount,
	}
	c.mu.Unlock()
}

func (c *Client) recordSyncError(err error) {
	c.mu.Lock()
	c.syncStats.LastError = err.Error()
	c.syncStats.LastErrorAt = time.Now()
	c.mu.Unlock()
}

func (c *Client) syncFull(ctx context.Context) error {
	var since time.Time
	if c.useTimestampMode && !c.lastSyncTime.IsZero() {
		since = c.lastSyncTime
	}

	delta, status, err := c.doSyncRequest(ctx, false, since)
	if err != nil {
		c.recordSyncError(err)
		return err
	}
	if status == http.StatusNotModified {
		c.lastSyncTime = time.Now()
		return nil
	}

	if c.useTimestampMode && !delta.IsFull {
		c.applyDelta(delta, false)
		c.logger.Printf("Full sync (timestamp mode, got incremental): +%d ~%d -%d, etag=%s",
			len(delta.Added), len(delta.Updated), len(delta.Deleted), delta.ETag)
		return nil
	}

	if !delta.IsFull {
		delta.IsFull = true
	}

	c.applyDelta(delta, true)
	c.logger.Printf("Full sync complete: %d flags, etag=%s",
		len(delta.Flags), delta.ETag)
	return nil
}

func (c *Client) syncIncremental(ctx context.Context) error {
	var since time.Time
	if c.useTimestampMode && !c.lastSyncTime.IsZero() {
		since = c.lastSyncTime
	}

	useETag := !c.useTimestampMode
	delta, status, err := c.doSyncRequest(ctx, useETag, since)
	if err != nil {
		c.recordSyncError(err)
		return err
	}
	if status == http.StatusNotModified {
		c.lastSyncTime = time.Now()
		return nil
	}
	c.applyDelta(delta, delta.IsFull)
	return nil
}

func (f *Flag) parseRolloutRules() ([]RolloutRule, error) {
	if f.RolloutRules == "" {
		return nil, nil
	}
	var rules []RolloutRule
	err := json.Unmarshal([]byte(f.RolloutRules), &rules)
	return rules, err
}

func (f *Flag) parseValue() interface{} {
	switch f.Type {
	case FlagTypeBoolean:
		return f.Value == "true"
	case FlagTypeNumber:
		var v float64
		json.Unmarshal([]byte(f.Value), &v)
		return v
	case FlagTypeString:
		return f.Value
	default:
		return nil
	}
}

func (f *Flag) parseDefaultValue() interface{} {
	switch f.Type {
	case FlagTypeBoolean:
		return f.DefaultValue == "true"
	case FlagTypeNumber:
		var v float64
		json.Unmarshal([]byte(f.DefaultValue), &v)
		return v
	case FlagTypeString:
		return f.DefaultValue
	default:
		return nil
	}
}

func conditionMatchesSDK(cond Condition, attributes map[string]interface{}) (bool, error) {
	attrVal, exists := attributes[cond.Attribute]
	if !exists {
		return false, nil
	}

	switch cond.Operator {
	case OpEquals:
		switch v := cond.Values.(type) {
		case string:
			return fmt.Sprintf("%v", attrVal) == v, nil
		case float64:
			attrFloat, ok := attrVal.(float64)
			if !ok {
				return false, nil
			}
			return attrFloat == v, nil
		default:
			return fmt.Sprintf("%v", attrVal) == fmt.Sprintf("%v", v), nil
		}
	case OpIn:
		valuesList, ok := cond.Values.([]interface{})
		if !ok {
			return false, fmt.Errorf("invalid values for 'in' operator")
		}
		attrStr := fmt.Sprintf("%v", attrVal)
		for _, v := range valuesList {
			if fmt.Sprintf("%v", v) == attrStr {
				return true, nil
			}
		}
		return false, nil
	case OpNotIn:
		valuesList, ok := cond.Values.([]interface{})
		if !ok {
			return false, fmt.Errorf("invalid values for 'not_in' operator")
		}
		attrStr := fmt.Sprintf("%v", attrVal)
		for _, v := range valuesList {
			if fmt.Sprintf("%v", v) == attrStr {
				return false, nil
			}
		}
		return true, nil
	case OpRegex:
		pattern, ok := cond.Values.(string)
		if !ok {
			return false, fmt.Errorf("invalid pattern for regex operator")
		}
		matched, err := regexp.MatchString(pattern, fmt.Sprintf("%v", attrVal))
		if err != nil {
			return false, err
		}
		return matched, nil
	case OpGt:
		var threshold float64
		switch v := cond.Values.(type) {
		case float64:
			threshold = v
		case string:
			fmt.Sscanf(v, "%f", &threshold)
		}
		var attrFloat float64
		switch v := attrVal.(type) {
		case float64:
			attrFloat = v
		case int:
			attrFloat = float64(v)
		case string:
			fmt.Sscanf(v, "%f", &attrFloat)
		}
		return attrFloat > threshold, nil
	case OpLt:
		var threshold float64
		switch v := cond.Values.(type) {
		case float64:
			threshold = v
		case string:
			fmt.Sscanf(v, "%f", &threshold)
		}
		var attrFloat float64
		switch v := attrVal.(type) {
		case float64:
			attrFloat = v
		case int:
			attrFloat = float64(v)
		case string:
			fmt.Sscanf(v, "%f", &attrFloat)
		}
		return attrFloat < threshold, nil
	default:
		return false, fmt.Errorf("unknown operator: %s", cond.Operator)
	}
}

func allConditionsMatchSDK(conditions []Condition, attributes map[string]interface{}) (bool, error) {
	for _, cond := range conditions {
		matched, err := conditionMatchesSDK(cond, attributes)
		if err != nil {
			return false, err
		}
		if !matched {
			return false, nil
		}
	}
	return true, nil
}

func computeWeightHashSDK(key, userID string) uint32 {
	h := sha1.New()
	h.Write([]byte(key + ":" + userID))
	sum := h.Sum(nil)
	hash := uint32(sum[0])<<24 | uint32(sum[1])<<16 | uint32(sum[2])<<8 | uint32(sum[3])
	return hash
}

func (f *Flag) evaluateSDK(attributes map[string]interface{}) *EvaluationResult {
	result := &EvaluationResult{
		Key:     f.Key,
		Type:    f.Type,
		Enabled: false,
		Value:   f.parseDefaultValue(),
	}

	if !f.Enabled {
		result.Detail = &EvaluationDetail{Reason: "flag_disabled"}
		return result
	}

	if f.ScheduledAt != nil && time.Now().Before(*f.ScheduledAt) {
		result.Detail = &EvaluationDetail{Reason: "flag_not_scheduled_yet"}
		return result
	}

	rules, err := f.parseRolloutRules()
	if err != nil || len(rules) == 0 {
		result.Enabled = true
		result.Value = f.parseValue()
		result.Detail = &EvaluationDetail{Reason: "no_rollout_rules_flag_enabled"}
		return result
	}

	userID, _ := attributes["user_id"].(string)
	now := time.Now()

	for _, rule := range rules {
		if rule.StartTime != nil && now.Before(*rule.StartTime) {
			continue
		}
		if rule.EndTime != nil && now.After(*rule.EndTime) {
			continue
		}

		condMatched, err := allConditionsMatchSDK(rule.Conditions, attributes)
		if err != nil || !condMatched {
			continue
		}

		if rule.Weight >= 100 {
			result.Enabled = true
			result.Value = f.parseValue()
			result.Detail = &EvaluationDetail{
				MatchedRuleID:   rule.ID,
				MatchedRuleName: rule.Name,
				Reason:          "rule_matched_full_rollout",
				WeightPercent:   rule.Weight,
			}
			return result
		}

		if rule.Weight <= 0 {
			result.Detail = &EvaluationDetail{
				MatchedRuleID:   rule.ID,
				MatchedRuleName: rule.Name,
				Reason:          "rule_matched_zero_weight",
				WeightPercent:   rule.Weight,
			}
			continue
		}

		hash := computeWeightHashSDK(f.Key, userID)
		percent := int(math.Mod(float64(hash%10000)/100.0, 100))
		detail := &EvaluationDetail{
			MatchedRuleID:   rule.ID,
			MatchedRuleName: rule.Name,
			WeightHash:      hash,
			WeightPercent:   rule.Weight,
		}

		if percent < rule.Weight {
			result.Enabled = true
			result.Value = f.parseValue()
			detail.Reason = fmt.Sprintf("rule_matched_weight_hit_%d_of_100", percent)
			result.Detail = detail
			return result
		} else {
			detail.Reason = fmt.Sprintf("rule_matched_weight_miss_%d_of_100", percent)
			result.Detail = detail
		}
	}

	if result.Detail == nil {
		result.Detail = &EvaluationDetail{Reason: "no_matching_rule"}
	}
	return result
}

func (c *Client) IsEnabled(key string, attributes map[string]interface{}) bool {
	result := c.evaluateInternal(key, attributes)
	return result != nil && result.Enabled
}

func (c *Client) GetValue(key string, attributes map[string]interface{}) interface{} {
	result := c.evaluateInternal(key, attributes)
	if result == nil {
		return nil
	}
	return result.Value
}

func (c *Client) GetBool(key string, attributes map[string]interface{}) bool {
	if v, ok := c.GetValue(key, attributes).(bool); ok {
		return v
	}
	return false
}

func (c *Client) GetNumber(key string, attributes map[string]interface{}) float64 {
	if v, ok := c.GetValue(key, attributes).(float64); ok {
		return v
	}
	return 0
}

func (c *Client) GetString(key string, attributes map[string]interface{}) string {
	if v, ok := c.GetValue(key, attributes).(string); ok {
		return v
	}
	return ""
}

func (c *Client) Evaluate(key string, attributes map[string]interface{}) *EvaluationResult {
	return c.evaluateInternal(key, attributes)
}

func (c *Client) EvaluateAll(keys []string, attributes map[string]interface{}) map[string]*EvaluationResult {
	results := make(map[string]*EvaluationResult, len(keys))
	for _, k := range keys {
		results[k] = c.evaluateInternal(k, attributes)
	}
	return results
}

func (c *Client) evaluateInternal(key string, attributes map[string]interface{}) *EvaluationResult {
	val, ok := c.cache.Load(key)
	if !ok {
		return &EvaluationResult{
			Key:     key,
			Enabled: false,
			Value:   nil,
			Detail:  &EvaluationDetail{Reason: "flag_not_found_in_cache"},
		}
	}

	flag, ok := val.(Flag)
	if !ok {
		return &EvaluationResult{
			Key:     key,
			Enabled: false,
			Value:   nil,
			Detail:  &EvaluationDetail{Reason: "flag_cache_corrupted"},
		}
	}

	return flag.evaluateSDK(attributes)
}

func (c *Client) GetCachedKeys() []string {
	keys := make([]string, 0)
	c.cache.Range(func(k, _ interface{}) bool {
		if s, ok := k.(string); ok {
			keys = append(keys, s)
		}
		return true
	})
	return keys
}

func (c *Client) GetETag() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.etag
}

func (c *Client) GetSyncStats() SyncStats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	stats := c.syncStats
	stats.ETag = c.etag
	return stats
}

func (c *Client) ForceRefresh(ctx context.Context) error {
	return c.syncFull(ctx)
}
