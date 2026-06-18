package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/go-redis/redis/v8"
	"github.com/robfig/cron/v3"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"

	"featureflag/api"
	"featureflag/cache"
	"featureflag/domain"
)

type Config struct {
	ServerAddr   string
	DBURL        string
	RedisURL     string
	APIKeys      map[string]string
	AdminKeys    map[string]string
	RefreshSec   int
	AuditDays    int
}

func loadConfig() *Config {
	apiKeysStr := getEnv("FF_API_KEYS", "sdk-client-key:client,admin-key:admin")
	apiKeys := make(map[string]string)
	for _, pair := range strings.Split(apiKeysStr, ",") {
		parts := strings.SplitN(pair, ":", 2)
		if len(parts) == 2 {
			apiKeys[parts[0]] = parts[1]
		}
	}

	adminKeysStr := getEnv("FF_ADMIN_KEYS", "admin-key:admin")
	adminKeys := make(map[string]string)
	for _, pair := range strings.Split(adminKeysStr, ",") {
		parts := strings.SplitN(pair, ":", 2)
		if len(parts) == 2 {
			adminKeys[parts[0]] = parts[1]
		}
	}

	return &Config{
		ServerAddr: getEnv("FF_SERVER_ADDR", ":8080"),
		DBURL:      getEnv("FF_DB_URL", "postgres://postgres:postgres@localhost:5432/featureflag?sslmode=disable"),
		RedisURL:   getEnv("FF_REDIS_URL", "redis://localhost:6379/0"),
		APIKeys:    apiKeys,
		AdminKeys:  adminKeys,
		RefreshSec: getEnvInt("FF_REFRESH_SEC", 3),
		AuditDays:  getEnvInt("FF_AUDIT_DAYS", 30),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		var i int
		if _, err := parseEnvInt(v, &i); err == nil {
			return i
		}
	}
	return fallback
}

func parseEnvInt(s string, v *int) (int, error) {
	var n int
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, nil
		}
		n = n*10 + int(s[i]-'0')
	}
	*v = n
	return n, nil
}

func initDB(url string) *gorm.DB {
	db, err := gorm.Open(postgres.Open(url), &gorm.Config{})
	if err != nil {
		log.Fatalf("Failed to connect to DB: %v", err)
	}

	sqlDB, err := db.DB()
	if err != nil {
		log.Fatalf("Failed to get sql.DB: %v", err)
	}
	sqlDB.SetMaxIdleConns(10)
	sqlDB.SetMaxOpenConns(100)
	sqlDB.SetConnMaxLifetime(time.Hour)

	err = db.AutoMigrate(
		&domain.Flag{},
		&domain.FlagVersion{},
		&domain.AuditLog{},
	)
	if err != nil {
		log.Fatalf("Failed to migrate DB: %v", err)
	}

	log.Println("Database initialized successfully")
	return db
}

func initRedis(url string) *redis.Client {
	if url == "" {
		log.Println("Redis URL empty, running in memory-only mode")
		return nil
	}

	opts, err := redis.ParseURL(url)
	if err != nil {
		log.Printf("Failed to parse Redis URL: %v, running in memory-only mode", err)
		return nil
	}

	client := redis.NewClient(opts)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		log.Printf("Redis ping failed: %v, running in memory-only mode (will retry)", err)
		return client
	}

	log.Println("Redis connected successfully")
	return client
}

func APIKeyAuth(cfg *Config, requireAdmin bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		key := c.GetHeader("X-API-Key")
		if key == "" {
			key = c.Query("api_key")
		}
		if key == "" {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "API key required"})
			c.Abort()
			return
		}

		keys := cfg.APIKeys
		if requireAdmin {
			keys = cfg.AdminKeys
		}

		identity, ok := keys[key]
		if !ok {
			c.JSON(http.StatusForbidden, gin.H{"error": "Invalid API key"})
			c.Abort()
			return
		}

		c.Set("operator", identity)
		c.Set("api_key", key)
		c.Next()
	}
}

func RequestValidator() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Writer.Header().Set("X-Content-Type-Options", "nosniff")
		c.Writer.Header().Set("X-Frame-Options", "DENY")

		if c.Request.Method == "POST" || c.Request.Method == "PATCH" || c.Request.Method == "PUT" {
			ct := c.GetHeader("Content-Type")
			if !strings.HasPrefix(ct, "application/json") && !strings.HasPrefix(ct, "multipart/form-data") {
				if c.Request.ContentLength > 0 {
					c.JSON(http.StatusUnsupportedMediaType, gin.H{"error": "Content-Type must be application/json"})
					c.Abort()
					return
				}
			}
		}
		c.Next()
	}
}

func CORSMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Writer.Header().Set("Access-Control-Allow-Origin", "*")
		c.Writer.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
		c.Writer.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-API-Key, If-None-Match")
		c.Writer.Header().Set("Access-Control-Expose-Headers", "ETag")

		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(http.StatusNoContent)
			return
		}
		c.Next()
	}
}

func startCacheRefresh(ctx context.Context, cacheLayer *cache.CacheLayer, intervalSec int) {
	log.Printf("[Main] Starting cache refresh goroutine (every %d seconds)", intervalSec)

	ticker := time.NewTicker(time.Duration(intervalSec) * time.Second)
	defer ticker.Stop()

	if err := cacheLayer.RefreshAll(); err != nil {
		log.Printf("[Main] Initial cache refresh failed: %v", err)
	}

	for {
		select {
		case <-ctx.Done():
			log.Println("[Main] Cache refresh goroutine stopped")
			return
		case <-ticker.C:
			if err := cacheLayer.RefreshByStrategy(); err != nil {
				log.Printf("[Main] Cache refresh failed: %v", err)
			}
		}
	}
}

func startAuditCleanup(ctx context.Context, db *gorm.DB, cacheLayer *cache.CacheLayer, retentionDays int) {
	log.Printf("[Main] Starting audit log cleanup (keep %d days)", retentionDays)

	loc, _ := time.LoadLocation("Local")
	c := cron.New(cron.WithLocation(loc))

	_, err := c.AddFunc("0 3 * * *", func() {
		log.Println("[Main] Running scheduled audit log cleanup...")
		n, err := cacheLayer.CleanupExpiredAuditLogs(db, retentionDays)
		if err != nil {
			log.Printf("[Main] Audit cleanup failed: %v", err)
		} else {
			log.Printf("[Main] Audit cleanup completed, removed %d entries", n)
		}
	})
	if err != nil {
		log.Printf("[Main] Failed to schedule audit cleanup cron: %v", err)
	}

	c.Start()

	<-ctx.Done()
	ctx2 := c.Stop()
	<-ctx2.Done()
	log.Println("[Main] Audit cleanup goroutine stopped")
}

func startScheduledFlagCheck(ctx context.Context, db *gorm.DB, cacheLayer *cache.CacheLayer) {
	log.Println("[Main] Starting scheduled flag activation checker")

	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("[Main] Scheduled flag checker stopped")
			return
		case <-ticker.C:
			now := time.Now()
			var flags []domain.Flag
			db.Where("enabled = ? AND scheduled_at IS NOT NULL AND scheduled_at <= ?", false, now).
				Find(&flags)

			for _, f := range flags {
				oldEnabled := f.Enabled
				f.Enabled = true
				f.ScheduledAt = nil
				f.UpdatedAt = now
				if err := db.Save(&f).Error; err != nil {
					log.Printf("[Main] Failed to activate scheduled flag %s: %v", f.Key, err)
					continue
				}
				log.Printf("[Main] Scheduled flag activated: %s (was enabled=%v)", f.Key, oldEnabled)
				cacheLayer.InvalidateFlag(f.Key)
			}
		}
	}
}

func setupRoutes(r *gin.Engine, h *api.Handler, cfg *Config) {
	r.GET("/health", h.Health)

	apiV1 := r.Group("/api")
	apiV1.Use(CORSMiddleware())
	apiV1.Use(RequestValidator())

	clientGroup := apiV1.Group("")
	clientGroup.Use(APIKeyAuth(cfg, false))
	{
		clientGroup.POST("/flags/evaluate", h.EvaluateFlags)
		clientGroup.GET("/flags/sync", h.SyncFlags)
	}

	adminGroup := apiV1.Group("")
	adminGroup.Use(APIKeyAuth(cfg, true))
	{
		adminGroup.GET("/flags", h.ListFlags)
		adminGroup.GET("/flags/:id", h.GetFlag)
		adminGroup.POST("/flags", h.CreateFlag)
		adminGroup.PATCH("/flags/:id", h.UpdateFlag)
		adminGroup.DELETE("/flags/:id", h.DeleteFlag)
		adminGroup.POST("/flags/:id/rollback", h.RollbackFlag)
		adminGroup.GET("/flags/:id/versions", h.ListFlagVersions)

		adminGroup.GET("/audit", h.ListAuditLogs)
	}
}

func main() {
	cfg := loadConfig()

	log.Printf("=== Feature Flag Service Starting ===")
	log.Printf("Server: %s", cfg.ServerAddr)
	log.Printf("Refresh interval: %ds", cfg.RefreshSec)
	log.Printf("Audit retention: %d days", cfg.AuditDays)

	db := initDB(cfg.DBURL)
	redisClient := initRedis(cfg.RedisURL)
	cacheLayer := cache.NewCacheLayer(redisClient, db)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handler := api.NewHandler(db, cacheLayer)

	go startCacheRefresh(ctx, cacheLayer, cfg.RefreshSec)
	go startAuditCleanup(ctx, db, cacheLayer, cfg.AuditDays)
	go startScheduledFlagCheck(ctx, db, cacheLayer)

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Logger())
	r.Use(gin.Recovery())

	setupRoutes(r, handler, cfg)

	srv := &http.Server{
		Addr:         cfg.ServerAddr,
		Handler:      r,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		log.Printf("=== HTTP Server listening on %s ===", cfg.ServerAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("=== Shutdown signal received ===")

	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Fatalf("Server forced shutdown: %v", err)
	}

	log.Println("=== Server exited gracefully ===")
}
