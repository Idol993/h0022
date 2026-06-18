package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-redis/redis/v8"
	"gorm.io/gorm"

	"featureflag/domain"
)

const (
	FlagCacheKey      = "ff:flags:all"
	FlagByKeyPrefix   = "ff:flag:key:"
	CacheETagKey      = "ff:cache:etag"
	ChangeHistoryKey  = "ff:cache:changes"
	IncrementalThreshold = 1000
	MaxChangeHistorySize = 5000
)

type ChangeType string

const (
	ChangeAdd    ChangeType = "add"
	ChangeUpdate ChangeType = "update"
	ChangeDelete ChangeType = "delete"
)

type ChangeEntry struct {
	ID       uint64             `json:"id"`
	Type     ChangeType         `json:"type"`
	FlagKey  string             `json:"flag_key"`
	FlagID   string             `json:"flag_id,omitempty"`
	FlagData *domain.Flag       `json:"flag_data,omitempty"`
	Time     time.Time          `json:"time"`
}

type SyncDelta struct {
	IsFull    bool           `json:"is_full"`
	BaseETag  string         `json:"base_etag,omitempty"`
	Flags     []domain.Flag  `json:"flags,omitempty"`
	Added     []domain.Flag  `json:"added,omitempty"`
	Updated   []domain.Flag  `json:"updated,omitempty"`
	Deleted   []string       `json:"deleted,omitempty"`
	ETag      string         `json:"etag"`
}

type CacheLayer struct {
	redisClient  *redis.Client
	db           *gorm.DB
	memCache     sync.Map
	memCacheTime time.Time
	useMemOnly   bool
	mu           sync.RWMutex
	lastRefresh  time.Time
	lastUpdateAt time.Time

	changeMu      sync.RWMutex
	changeCounter uint64
	changeHistory []ChangeEntry
}

func NewCacheLayer(redisClient *redis.Client, db *gorm.DB) *CacheLayer {
	cl := &CacheLayer{
		redisClient:   redisClient,
		db:            db,
		useMemOnly:    false,
		changeHistory: make([]ChangeEntry, 0, 256),
	}
	if redisClient == nil {
		cl.useMemOnly = true
	}
	return cl
}

func (c *CacheLayer) isRedisAvailable() bool {
	if c.useMemOnly || c.redisClient == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	err := c.redisClient.Ping(ctx).Err()
	if err != nil {
		log.Printf("[Cache] Redis unavailable, falling back to memory cache: %v", err)
		return false
	}
	return true
}

func makeETag(changeID uint64, total int) string {
	return fmt.Sprintf("ff-%d-%d", changeID, total)
}

func parseETag(etag string) (uint64, int, bool) {
	if !strings.HasPrefix(etag, "ff-") {
		return 0, 0, false
	}
	parts := strings.Split(etag[3:], "-")
	if len(parts) != 2 {
		return 0, 0, false
	}
	id, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	total, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, 0, false
	}
	return id, total, true
}

func (c *CacheLayer) loadIntoMemory(flags []domain.Flag) {
	newMap := &sync.Map{}
	for _, f := range flags {
		newMap.Store(f.Key, f)
	}
	c.memCache = *newMap
	c.memCacheTime = time.Now()
}

func (c *CacheLayer) collectFromMemory() (map[string]domain.Flag, []domain.Flag) {
	flagByKey := make(map[string]domain.Flag)
	flags := make([]domain.Flag, 0)
	c.memCache.Range(func(key, value interface{}) bool {
		if f, ok := value.(domain.Flag); ok {
			flagByKey[f.Key] = f
			flags = append(flags, f)
		}
		return true
	})
	return flagByKey, flags
}

func (c *CacheLayer) rebuildAllCacheFromDB() (int, uint64, error) {
	var flags []domain.Flag
	result := c.db.Unscoped().Find(&flags)
	if result.Error != nil {
		return 0, 0, fmt.Errorf("rebuild all from db failed: %w", result.Error)
	}

	active := make([]domain.Flag, 0, len(flags))
	flagByKey := make(map[string]domain.Flag)
	for _, f := range flags {
		if f.DeletedAt.Valid {
			continue
		}
		active = append(active, f)
		flagByKey[f.Key] = f
	}

	flagsJSON, _ := json.Marshal(active)

	c.mu.Lock()
	c.loadIntoMemory(active)
	c.lastRefresh = time.Now()
	for _, f := range active {
		if f.UpdatedAt.After(c.lastUpdateAt) {
			c.lastUpdateAt = f.UpdatedAt
		}
	}
	c.mu.Unlock()

	newChangeID := atomic.LoadUint64(&c.changeCounter)

	if c.isRedisAvailable() {
		ctx := context.Background()
		pipe := c.redisClient.Pipeline()
		pipe.Set(ctx, FlagCacheKey, flagsJSON, 0)
		pipe.Set(ctx, CacheETagKey, makeETag(newChangeID, len(active)), 0)
		for _, f := range active {
			fj, _ := json.Marshal(f)
			pipe.Set(ctx, FlagByKeyPrefix+f.Key, fj, 0)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			log.Printf("[Cache] Redis rebuild pipeline failed: %v", err)
		}
	}

	return len(active), newChangeID, nil
}

func (c *CacheLayer) RefreshAll() error {
	start := time.Now()
	total, _, err := c.rebuildAllCacheFromDB()
	if err != nil {
		return err
	}
	elapsed := time.Since(start)
	log.Printf("[Cache] Full refresh complete: %d flags loaded in %v, etag=%s",
		total, elapsed, c.GetETag())
	return nil
}

func (c *CacheLayer) RefreshIncremental() error {
	start := time.Now()

	var flags []domain.Flag
	result := c.db.Where("updated_at > ?", c.lastUpdateAt).Find(&flags)
	if result.Error != nil {
		return fmt.Errorf("incremental refresh failed: %w", result.Error)
	}

	if len(flags) == 0 {
		log.Printf("[Cache] Incremental refresh: no changes detected since %v", c.lastUpdateAt)
		return nil
	}

	c.ApplyFlagChanges(flags, nil, "incremental_refresh")

	elapsed := time.Since(start)
	log.Printf("[Cache] Incremental refresh complete: %d flags updated in %v",
		len(flags), elapsed)
	return nil
}

func (c *CacheLayer) RefreshByStrategy() error {
	var count int64
	c.db.Model(&domain.Flag{}).Count(&count)
	if count > IncrementalThreshold {
		return c.RefreshIncremental()
	}
	return c.RefreshAll()
}

func (c *CacheLayer) recordChange(t ChangeType, flag *domain.Flag, key, id string) uint64 {
	newID := atomic.AddUint64(&c.changeCounter, 1)
	entry := ChangeEntry{
		ID:      newID,
		Type:    t,
		FlagKey: key,
		FlagID:  id,
		Time:    time.Now(),
	}
	if flag != nil {
		f := *flag
		entry.FlagData = &f
	}

	c.changeMu.Lock()
	c.changeHistory = append(c.changeHistory, entry)
	if len(c.changeHistory) > MaxChangeHistorySize {
		trash := len(c.changeHistory) - MaxChangeHistorySize
		c.changeHistory = c.changeHistory[trash:]
	}
	c.changeMu.Unlock()

	if c.isRedisAvailable() {
		ctx := context.Background()
		b, _ := json.Marshal(entry)
		c.redisClient.ZAdd(ctx, ChangeHistoryKey, &redis.Z{
			Score:  float64(newID),
			Member: b,
		})
		c.redisClient.ZRemRangeByRank(ctx, ChangeHistoryKey, 0, int64(-MaxChangeHistorySize-1))
	}

	return newID
}

type ApplyOpt struct {
	Source    string
	SkipAudit bool
}

func (c *CacheLayer) ApplyFlagChanges(upserted []domain.Flag, deletedKeys []string, source string) (uint64, int) {
	c.mu.Lock()
	flagByKey, _ := c.collectFromMemory()
	total := len(flagByKey)

	for _, f := range upserted {
		if f.DeletedAt.Valid {
			if _, exists := flagByKey[f.Key]; exists {
				delete(flagByKey, f.Key)
				total--
			}
			c.memCache.Delete(f.Key)
			c.recordChange(ChangeDelete, nil, f.Key, f.ID)
			if c.isRedisAvailable() {
				ctx := context.Background()
				c.redisClient.Del(ctx, FlagByKeyPrefix+f.Key)
			}
		} else {
			if _, exists := flagByKey[f.Key]; !exists {
				c.recordChange(ChangeAdd, &f, f.Key, f.ID)
				total++
			} else {
				c.recordChange(ChangeUpdate, &f, f.Key, f.ID)
			}
			flagByKey[f.Key] = f
			c.memCache.Store(f.Key, f)
			if f.UpdatedAt.After(c.lastUpdateAt) {
				c.lastUpdateAt = f.UpdatedAt
			}
			if c.isRedisAvailable() {
				ctx := context.Background()
				fj, _ := json.Marshal(f)
				c.redisClient.Set(ctx, FlagByKeyPrefix+f.Key, fj, 0)
			}
		}
	}

	for _, k := range deletedKeys {
		if f, exists := flagByKey[k]; exists {
			delete(flagByKey, k)
			total--
			c.recordChange(ChangeDelete, nil, k, f.ID)
		}
		c.memCache.Delete(k)
		if c.isRedisAvailable() {
			ctx := context.Background()
			c.redisClient.Del(ctx, FlagByKeyPrefix+k)
		}
	}

	allFlags := make([]domain.Flag, 0, len(flagByKey))
	for _, f := range flagByKey {
		allFlags = append(allFlags, f)
	}
	allJSON, _ := json.Marshal(allFlags)
	newChangeID := atomic.LoadUint64(&c.changeCounter)
	etag := makeETag(newChangeID, total)

	if c.isRedisAvailable() {
		ctx := context.Background()
		pipe := c.redisClient.Pipeline()
		pipe.Set(ctx, FlagCacheKey, allJSON, 0)
		pipe.Set(ctx, CacheETagKey, etag, 0)
		pipe.Exec(ctx)
	}
	c.mu.Unlock()

	c.lastRefresh = time.Now()
	log.Printf("[Cache] Apply changes (%s): upserted=%d deleted=%d total=%d etag=%s",
		source, len(upserted), len(deletedKeys), total, etag)
	return newChangeID, total
}

func (c *CacheLayer) GetAllFlags() ([]domain.Flag, error) {
	if c.isRedisAvailable() {
		ctx := context.Background()
		data, err := c.redisClient.Get(ctx, FlagCacheKey).Bytes()
		if err == nil && len(data) > 0 {
			var flags []domain.Flag
			if json.Unmarshal(data, &flags) == nil {
				return flags, nil
			}
		}
	}

	c.mu.RLock()
	var flags []domain.Flag
	c.memCache.Range(func(key, value interface{}) bool {
		if f, ok := value.(domain.Flag); ok {
			flags = append(flags, f)
		}
		return true
	})
	c.mu.RUnlock()

	if len(flags) == 0 {
		log.Printf("[Cache] Cache empty, rebuilding from DB")
		if _, _, err := c.rebuildAllCacheFromDB(); err != nil {
			return nil, err
		}
		c.mu.RLock()
		c.memCache.Range(func(key, value interface{}) bool {
			if f, ok := value.(domain.Flag); ok {
				flags = append(flags, f)
			}
			return true
		})
		c.mu.RUnlock()
	}

	return flags, nil
}

func (c *CacheLayer) GetFlagByKey(key string) (*domain.Flag, error) {
	if c.isRedisAvailable() {
		ctx := context.Background()
		data, err := c.redisClient.Get(ctx, FlagByKeyPrefix+key).Bytes()
		if err == nil {
			var f domain.Flag
			if json.Unmarshal(data, &f) == nil {
				return &f, nil
			}
		}
	}
	if val, ok := c.memCache.Load(key); ok {
		if f, ok := val.(domain.Flag); ok {
			return &f, nil
		}
	}
	var f domain.Flag
	result := c.db.Where("key = ?", key).First(&f)
	if result.Error != nil {
		if result.Error == gorm.ErrRecordNotFound {
			return nil, nil
		}
		return nil, result.Error
	}
	c.memCache.Store(key, f)
	return &f, nil
}

func (c *CacheLayer) GetFlagsByKeys(keys []string) (map[string]*domain.Flag, error) {
	result := make(map[string]*domain.Flag)
	missing := make([]string, 0)

	if c.isRedisAvailable() {
		ctx := context.Background()
		pipe := c.redisClient.Pipeline()
		cmds := make(map[string]*redis.StringCmd)
		for _, k := range keys {
			cmds[k] = pipe.Get(ctx, FlagByKeyPrefix+k)
		}
		pipe.Exec(ctx)
		for _, k := range keys {
			if data, err := cmds[k].Bytes(); err == nil {
				var f domain.Flag
				if json.Unmarshal(data, &f) == nil {
					fc := f
					result[k] = &fc
					continue
				}
			}
			missing = append(missing, k)
		}
	} else {
		for _, k := range keys {
			if val, ok := c.memCache.Load(k); ok {
				if f, ok := val.(domain.Flag); ok {
					fc := f
					result[k] = &fc
					continue
				}
			}
			missing = append(missing, k)
		}
	}

	if len(missing) > 0 {
		var dbFlags []domain.Flag
		if err := c.db.Where("key IN ?", missing).Find(&dbFlags).Error; err != nil {
			return nil, err
		}
		for _, f := range dbFlags {
			fc := f
			result[f.Key] = &fc
			c.memCache.Store(f.Key, fc)
		}
	}
	return result, nil
}

func (c *CacheLayer) GetETag() string {
	if c.isRedisAvailable() {
		ctx := context.Background()
		etag, err := c.redisClient.Get(ctx, CacheETagKey).Result()
		if err == nil && etag != "" {
			return etag
		}
	}
	c.mu.RLock()
	_, total := c.collectFromMemory()
	c.mu.RUnlock()
	return makeETag(atomic.LoadUint64(&c.changeCounter), total)
}

func (c *CacheLayer) InvalidateFlag(key string) {
}

type FlagStatus struct {
	Key            string     `json:"key"`
	FlagID         string     `json:"flag_id,omitempty"`
	Exists         bool       `json:"exists"`
	Version        int        `json:"version,omitempty"`
	Enabled        bool       `json:"enabled,omitempty"`
	LastChangeID   uint64     `json:"last_change_id"`
	LastChangeAt   time.Time  `json:"last_change_at"`
	LastChangeType ChangeType `json:"last_change_type,omitempty"`
	TotalChanges24h int64     `json:"total_changes_24h"`
	AddCount24h    int64      `json:"add_count_24h"`
	UpdateCount24h int64      `json:"update_count_24h"`
	DeleteCount24h int64      `json:"delete_count_24h"`
	InCache        bool       `json:"in_cache"`
	GlobalETag     string     `json:"global_etag"`
	GlobalTotal    int        `json:"global_total_flags"`
	LastBatchETag  string     `json:"last_batch_etag,omitempty"`
	LastBatchTime  time.Time  `json:"last_batch_time,omitempty"`
	LastBatchAddCount    int  `json:"last_batch_add_count"`
	LastBatchUpdateCount int  `json:"last_batch_update_count"`
	LastBatchDeleteCount int  `json:"last_batch_delete_count"`
}

type FlagStatusSince struct {
	Since       time.Time  `json:"since"`
	FlagKey     string     `json:"flag_key"`
	HasChanges  bool       `json:"has_changes"`
	AddCount    int        `json:"add_count"`
	UpdateCount int        `json:"update_count"`
	DeleteCount int        `json:"delete_count"`
	Changes     []ChangeEntry `json:"changes,omitempty"`
	GlobalETag  string     `json:"global_etag"`
}

func (c *CacheLayer) GetFlagStatus(key string) (*FlagStatus, error) {
	status := &FlagStatus{
		Key:        key,
		GlobalETag: c.GetETag(),
	}

	var total int
	if c.isRedisAvailable() {
		ctx := context.Background()
		data, err := c.redisClient.Get(ctx, FlagCacheKey).Bytes()
		if err == nil && len(data) > 0 {
			var flags []domain.Flag
			if json.Unmarshal(data, &flags) == nil {
				total = len(flags)
			}
		}
	} else {
		c.mu.RLock()
		_, flags := c.collectFromMemory()
		total = len(flags)
		c.mu.RUnlock()
	}
	status.GlobalTotal = total

	flag, err := c.GetFlagByKey(key)
	if err != nil {
		return nil, err
	}
	if flag != nil {
		status.Exists = true
		status.FlagID = flag.ID
		status.Version = flag.Version
		status.Enabled = flag.Enabled
		status.InCache = true
		status.LastChangeAt = flag.UpdatedAt
	}

	c.changeMu.RLock()
	hist := c.changeHistory
	c.changeMu.RUnlock()

	var lastChangeID uint64
	var lastChangeType ChangeType
	var lastChangeAt time.Time
	var count24h, addCount, updateCount, deleteCount int64
	since := time.Now().Add(-24 * time.Hour)

	var lastBatchETag string
	var lastBatchTime time.Time
	var lastBatchAdd, lastBatchUpdate, lastBatchDelete int
	inBatch := false
	batchAdd, batchUpdate, batchDelete := 0, 0, 0

	for i := len(hist) - 1; i >= 0; i-- {
		e := hist[i]
		if e.FlagKey != key {
			continue
		}
		if lastChangeID == 0 {
			lastChangeID = e.ID
			lastChangeType = e.Type
			lastChangeAt = e.Time
		}
		if e.Time.After(since) {
			count24h++
			switch e.Type {
			case ChangeAdd:
				addCount++
			case ChangeUpdate:
				updateCount++
			case ChangeDelete:
				deleteCount++
			}
		} else {
			break
		}

		if !inBatch {
			inBatch = true
			lastBatchETag = makeETag(e.ID, total)
			lastBatchTime = e.Time
		}
		switch e.Type {
		case ChangeAdd:
			batchAdd++
		case ChangeUpdate:
			batchUpdate++
		case ChangeDelete:
			batchDelete++
		}
	}

	if lastChangeID > 0 {
		status.LastChangeID = lastChangeID
		status.LastChangeType = lastChangeType
		if lastChangeAt.After(status.LastChangeAt) || status.LastChangeAt.IsZero() {
			status.LastChangeAt = lastChangeAt
		}
	}
	status.TotalChanges24h = count24h
	status.AddCount24h = addCount
	status.UpdateCount24h = updateCount
	status.DeleteCount24h = deleteCount

	if inBatch {
		status.LastBatchETag = lastBatchETag
		status.LastBatchTime = lastBatchTime
		status.LastBatchAddCount = batchAdd
		status.LastBatchUpdateCount = batchUpdate
		status.LastBatchDeleteCount = batchDelete
	}

	if !status.Exists && lastChangeID > 0 {
		status.InCache = false
	}

	return status, nil
}

func (c *CacheLayer) GetFlagStatusSince(key string, since time.Time) (*FlagStatusSince, error) {
	result := &FlagStatusSince{
		Since:      since,
		FlagKey:    key,
		GlobalETag: c.GetETag(),
	}

	c.changeMu.RLock()
	hist := c.changeHistory
	c.changeMu.RUnlock()

	for _, e := range hist {
		if e.FlagKey != key || !e.Time.After(since) {
			continue
		}
		result.HasChanges = true
		result.Changes = append(result.Changes, e)
		switch e.Type {
		case ChangeAdd:
			result.AddCount++
		case ChangeUpdate:
			result.UpdateCount++
		case ChangeDelete:
			result.DeleteCount++
		}
	}

	return result, nil
}

func (c *CacheLayer) findChangeIDByTime(t time.Time) uint64 {
	c.changeMu.RLock()
	defer c.changeMu.RUnlock()

	if len(c.changeHistory) == 0 {
		return 0
	}
	if t.After(c.changeHistory[len(c.changeHistory)-1].Time) {
		return c.changeHistory[len(c.changeHistory)-1].ID
	}
	if t.Before(c.changeHistory[0].Time) {
		return 0
	}

	for _, e := range c.changeHistory {
		if !e.Time.Before(t) {
			return e.ID - 1
		}
	}
	return c.changeHistory[len(c.changeHistory)-1].ID
}

func (c *CacheLayer) ComputeDelta(clientETag string, since time.Time) (*SyncDelta, error) {
	baseID := uint64(0)
	hasBase := false
	hasSince := !since.IsZero()

	if clientETag != "" {
		if id, _, ok := parseETag(clientETag); ok {
			baseID = id
			hasBase = true
		}
	}

	if !hasBase && hasSince {
		baseID = c.findChangeIDByTime(since)
		hasBase = baseID > 0
	}

	if !hasBase && !hasSince {
		allFlags, err := c.GetAllFlags()
		if err != nil {
			return nil, err
		}
		return &SyncDelta{
			IsFull: true,
			Flags:  allFlags,
			ETag:   c.GetETag(),
		}, nil
	}

	c.changeMu.RLock()
	hist := c.changeHistory
	c.changeMu.RUnlock()

	if len(hist) > 0 && baseID >= hist[0].ID-1 {
		added := make([]domain.Flag, 0)
		updated := make([]domain.Flag, 0)
		deleted := make([]string, 0)
		seen := make(map[string]struct{})

		for i := len(hist) - 1; i >= 0; i-- {
			e := hist[i]
			if e.ID <= baseID {
				continue
			}
			if _, dup := seen[e.FlagKey]; dup {
				continue
			}
			seen[e.FlagKey] = struct{}{}
			switch e.Type {
			case ChangeAdd:
				if e.FlagData != nil {
					added = append(added, *e.FlagData)
				}
			case ChangeUpdate:
				if e.FlagData != nil {
					updated = append(updated, *e.FlagData)
				}
			case ChangeDelete:
				deleted = append(deleted, e.FlagKey)
			}
		}

		deltaETag := c.GetETag()

		if len(added)+len(updated)+len(deleted) == 0 {
			return &SyncDelta{
				IsFull: false,
				ETag:   deltaETag,
			}, nil
		}

		return &SyncDelta{
			IsFull:  false,
			Added:   added,
			Updated: updated,
			Deleted: deleted,
			ETag:    deltaETag,
		}, nil
	}

	if hasSince {
		return c.computeDeltaFromDB(since)
	}

	allFlags, err := c.GetAllFlags()
	if err != nil {
		return nil, err
	}
	return &SyncDelta{
		IsFull: true,
		Flags:  allFlags,
		ETag:   c.GetETag(),
	}, nil
}

func (c *CacheLayer) computeDeltaFromDB(since time.Time) (*SyncDelta, error) {
	var modifiedFlags []domain.Flag
	if err := c.db.Unscoped().Where("updated_at > ?", since).Find(&modifiedFlags).Error; err != nil {
		return nil, err
	}

	added := make([]domain.Flag, 0)
	updated := make([]domain.Flag, 0)
	deleted := make([]string, 0)

	currentFlags, _ := c.GetAllFlags()
	currentKeySet := make(map[string]struct{})
	for _, f := range currentFlags {
		currentKeySet[f.Key] = struct{}{}
	}

	for _, f := range modifiedFlags {
		if f.DeletedAt.Valid {
			deleted = append(deleted, f.Key)
		} else if _, exists := currentKeySet[f.Key]; exists {
			updated = append(updated, f)
		} else {
			added = append(added, f)
		}
	}

	if len(added)+len(updated)+len(deleted) == 0 {
		return &SyncDelta{
			IsFull: false,
			ETag:   c.GetETag(),
		}, nil
	}

	return &SyncDelta{
		IsFull:  false,
		Added:   added,
		Updated: updated,
		Deleted: deleted,
		ETag:    c.GetETag(),
	}, nil
}

func (c *CacheLayer) CleanupExpiredAuditLogs(db *gorm.DB, retentionDays int) (int64, error) {
	cutoff := time.Now().AddDate(0, 0, -retentionDays)
	result := db.Where("created_at < ?", cutoff).Delete(&domain.AuditLog{})
	if result.Error != nil {
		return 0, result.Error
	}
	if result.RowsAffected > 0 {
		log.Printf("[Cache] Cleaned up %d audit logs older than %v", result.RowsAffected, cutoff)
	}
	return result.RowsAffected, nil
}
