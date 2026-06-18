package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
	"gorm.io/gorm"

	"featureflag/domain"
)

const (
	FlagCacheKey      = "ff:flags:all"
	FlagByKeyPrefix   = "ff:flag:key:"
	CacheETagKey      = "ff:cache:etag"
	IncrementalThreshold = 1000
)

type CacheLayer struct {
	redisClient  *redis.Client
	db           *gorm.DB
	memCache     sync.Map
	memCacheTime time.Time
	useMemOnly   bool
	mu           sync.RWMutex
	lastRefresh  time.Time
	lastUpdateAt time.Time
}

func NewCacheLayer(redisClient *redis.Client, db *gorm.DB) *CacheLayer {
	cl := &CacheLayer{
		redisClient: redisClient,
		db:          db,
		useMemOnly:  false,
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

func (c *CacheLayer) RefreshAll() error {
	start := time.Now()

	var flags []domain.Flag
	result := c.db.Find(&flags)
	if result.Error != nil {
		return fmt.Errorf("refresh flags from db failed: %w", result.Error)
	}

	flagsJSON, err := json.Marshal(flags)
	if err != nil {
		return fmt.Errorf("marshal flags failed: %w", err)
	}

	etag := fmt.Sprintf("%d-%d", start.UnixNano(), len(flags))

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.isRedisAvailable() {
		ctx := context.Background()
		pipe := c.redisClient.Pipeline()
		pipe.Set(ctx, FlagCacheKey, flagsJSON, 0)
		pipe.Set(ctx, CacheETagKey, etag, 0)
		for _, f := range flags {
			fj, _ := json.Marshal(f)
			pipe.Set(ctx, FlagByKeyPrefix+f.Key, fj, 0)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			log.Printf("[Cache] Redis pipeline exec failed, falling back to memory: %v", err)
			c.loadIntoMemory(flags)
		}
	} else {
		c.loadIntoMemory(flags)
	}

	c.lastRefresh = time.Now()
	if len(flags) > 0 {
		c.lastUpdateAt = flags[0].UpdatedAt
		for _, f := range flags {
			if f.UpdatedAt.After(c.lastUpdateAt) {
				c.lastUpdateAt = f.UpdatedAt
			}
		}
	}

	elapsed := time.Since(start)
	log.Printf("[Cache] Full refresh complete: %d flags loaded in %v, etag=%s",
		len(flags), elapsed, etag)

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

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.isRedisAvailable() {
		ctx := context.Background()
		pipe := c.redisClient.Pipeline()
		for _, f := range flags {
			fj, _ := json.Marshal(f)
			pipe.Set(ctx, FlagByKeyPrefix+f.Key, fj, 0)
		}

		allData, err := c.redisClient.Get(ctx, FlagCacheKey).Bytes()
		if err == nil {
			var allFlags []domain.Flag
			if json.Unmarshal(allData, &allFlags) == nil {
				flagMap := make(map[string]domain.Flag)
				for _, f := range allFlags {
					flagMap[f.ID] = f
				}
				for _, f := range flags {
					if f.DeletedAt.Valid {
						delete(flagMap, f.ID)
					} else {
						flagMap[f.ID] = f
					}
				}
				newAll := make([]domain.Flag, 0, len(flagMap))
				for _, f := range flagMap {
					newAll = append(newAll, f)
				}
				newJSON, _ := json.Marshal(newAll)
				pipe.Set(ctx, FlagCacheKey, newJSON, 0)
				etag := fmt.Sprintf("%d-%d", start.UnixNano(), len(newAll))
				pipe.Set(ctx, CacheETagKey, etag, 0)
			}
		}
		if _, err := pipe.Exec(ctx); err != nil {
			log.Printf("[Cache] Redis incremental pipe failed: %v", err)
		}
	}

	for _, f := range flags {
		if f.DeletedAt.Valid {
			c.memCache.Delete(f.Key)
		} else {
			c.memCache.Store(f.Key, f)
		}
	}

	for _, f := range flags {
		if f.UpdatedAt.After(c.lastUpdateAt) {
			c.lastUpdateAt = f.UpdatedAt
		}
	}

	elapsed := time.Since(start)
	log.Printf("[Cache] Incremental refresh complete: %d flags updated in %v",
		len(flags), elapsed)

	return nil
}

func (c *CacheLayer) loadIntoMemory(flags []domain.Flag) {
	newMap := &sync.Map{}
	for _, f := range flags {
		newMap.Store(f.Key, f)
	}
	c.memCache = *newMap
	c.memCacheTime = time.Now()
}

func (c *CacheLayer) RefreshByStrategy() error {
	var count int64
	c.db.Model(&domain.Flag{}).Count(&count)

	if count > IncrementalThreshold {
		return c.RefreshIncremental()
	}
	return c.RefreshAll()
}

func (c *CacheLayer) GetAllFlags() ([]domain.Flag, error) {
	if c.isRedisAvailable() {
		ctx := context.Background()
		data, err := c.redisClient.Get(ctx, FlagCacheKey).Bytes()
		if err == nil {
			var flags []domain.Flag
			if json.Unmarshal(data, &flags) == nil {
				return flags, nil
			}
		}
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	var flags []domain.Flag
	c.memCache.Range(func(key, value interface{}) bool {
		if f, ok := value.(domain.Flag); ok {
			flags = append(flags, f)
		}
		return true
	})

	if len(flags) == 0 {
		log.Printf("[Cache] Memory cache empty, falling through to DB")
		result := c.db.Find(&flags)
		if result.Error != nil {
			return nil, result.Error
		}
		c.loadIntoMemory(flags)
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
					result[k] = &f
					continue
				}
			}
			missing = append(missing, k)
		}
	} else {
		for _, k := range keys {
			if val, ok := c.memCache.Load(k); ok {
				if f, ok := val.(domain.Flag); ok {
					result[k] = &f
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
			ff := f
			result[f.Key] = &ff
			c.memCache.Store(f.Key, ff)
		}
	}

	return result, nil
}

func (c *CacheLayer) GetETag() string {
	if c.isRedisAvailable() {
		ctx := context.Background()
		etag, err := c.redisClient.Get(ctx, CacheETagKey).Result()
		if err == nil {
			return etag
		}
	}
	return fmt.Sprintf("mem-%d", c.lastRefresh.Unix())
}

func (c *CacheLayer) InvalidateFlag(key string) {
	if c.isRedisAvailable() {
		ctx := context.Background()
		c.redisClient.Del(ctx, FlagByKeyPrefix+key)
		c.redisClient.Del(ctx, FlagCacheKey)
	}
	c.memCache.Delete(key)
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
