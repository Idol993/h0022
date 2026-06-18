package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/gorm"

	"featureflag/cache"
	"featureflag/domain"
)

type Handler struct {
	db    *gorm.DB
	cache *cache.CacheLayer
}

func NewHandler(db *gorm.DB, cache *cache.CacheLayer) *Handler {
	return &Handler{db: db, cache: cache}
}

type CreateFlagRequest struct {
	Name         string             `json:"name" binding:"required,max=255"`
	Key          string             `json:"key" binding:"required,max=255"`
	Enabled      bool               `json:"enabled"`
	Type         domain.FlagType    `json:"type" binding:"required,oneof=boolean number string"`
	Value        interface{}        `json:"value"`
	DefaultValue interface{}        `json:"default_value"`
	RolloutRules []domain.RolloutRule `json:"rollout_rules"`
	ScheduledAt  *time.Time         `json:"scheduled_at,omitempty"`
}

type UpdateFlagRequest struct {
	Name         *string              `json:"name"`
	Enabled      *bool                `json:"enabled"`
	Value        interface{}          `json:"value"`
	DefaultValue interface{}          `json:"default_value"`
	RolloutRules *[]domain.RolloutRule `json:"rollout_rules"`
	ScheduledAt  *time.Time           `json:"scheduled_at,omitempty"`
}

type EvaluateRequest struct {
	Keys       []string               `json:"keys" binding:"required"`
	Attributes map[string]interface{} `json:"attributes"`
}

type EvaluateResponse struct {
	Results map[string]*domain.EvaluationResult `json:"results"`
	ETag    string                              `json:"etag"`
}

type RollbackRequest struct {
	Version int `json:"version" binding:"required"`
}

func (h *Handler) GetOperator(c *gin.Context) string {
	op, _ := c.Get("operator")
	if s, ok := op.(string); ok {
		return s
	}
	return "anonymous"
}

func (h *Handler) marshalValue(v interface{}, t domain.FlagType) string {
	switch t {
	case domain.FlagTypeBoolean:
		if b, ok := v.(bool); ok {
			return fmt.Sprintf("%t", b)
		}
		return "false"
	case domain.FlagTypeNumber:
		switch n := v.(type) {
		case float64:
			b, _ := json.Marshal(n)
			return string(b)
		case int:
			return fmt.Sprintf("%d", n)
		default:
			b, _ := json.Marshal(v)
			return string(b)
		}
	case domain.FlagTypeString:
		if s, ok := v.(string); ok {
			return s
		}
		b, _ := json.Marshal(v)
		return string(b)
	}
	return ""
}

func (h *Handler) createAuditLogTx(tx *gorm.DB, c *gin.Context, flagID, flagKey, action string, actionDetail string, before, after interface{}) error {
	beforeJSON, _ := json.Marshal(before)
	afterJSON, _ := json.Marshal(after)

	auditLog := &domain.AuditLog{
		ID:           uuid.NewString(),
		FlagID:       flagID,
		FlagKey:      flagKey,
		Action:       action,
		ActionDetail: actionDetail,
		Operator:     h.GetOperator(c),
		Before:       string(beforeJSON),
		After:        string(afterJSON),
		IPAddress:    c.ClientIP(),
		UserAgent:    c.GetHeader("User-Agent"),
		CreatedAt:    time.Now(),
	}
	return tx.Create(auditLog).Error
}

func (h *Handler) saveFlagVersionTx(tx *gorm.DB, flag *domain.Flag, operator string) error {
	snapshot, _ := json.Marshal(flag)
	version := &domain.FlagVersion{
		ID:           uuid.NewString(),
		FlagID:       flag.ID,
		Version:      flag.Version,
		Name:         flag.Name,
		Enabled:      flag.Enabled,
		Type:         flag.Type,
		Value:        flag.Value,
		DefaultValue: flag.DefaultValue,
		RolloutRules: flag.RolloutRules,
		Snapshot:     string(snapshot),
		CreatedBy:    operator,
	}

	if err := tx.Create(version).Error; err != nil {
		return err
	}

	var count int64
	if err := tx.Model(&domain.FlagVersion{}).Where("flag_id = ?", flag.ID).Count(&count).Error; err != nil {
		return err
	}
	if count > 10 {
		var oldVersions []domain.FlagVersion
		if err := tx.Where("flag_id = ?", flag.ID).
			Order("version ASC").
			Limit(int(count - 10)).
			Find(&oldVersions).Error; err == nil {
			for _, v := range oldVersions {
				tx.Delete(&v)
			}
		}
	}
	return nil
}

func (h *Handler) EvaluateFlags(c *gin.Context) {
	var req EvaluateRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if len(req.Keys) == 0 {
		c.JSON(http.StatusOK, EvaluateResponse{
			Results: make(map[string]*domain.EvaluationResult),
			ETag:    h.cache.GetETag(),
		})
		return
	}

	flags, err := h.cache.GetFlagsByKeys(req.Keys)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "cache retrieval failed"})
		return
	}

	results := make(map[string]*domain.EvaluationResult, len(req.Keys))
	for _, key := range req.Keys {
		flag, exists := flags[key]
		if !exists {
			results[key] = &domain.EvaluationResult{
				Key:     key,
				Enabled: false,
				Value:   nil,
				Type:    "",
				Detail:  &domain.EvaluationDetail{Reason: "flag_not_found"},
			}
			continue
		}
		results[key] = flag.Evaluate(req.Attributes)
	}

	c.JSON(http.StatusOK, EvaluateResponse{
		Results: results,
		ETag:    h.cache.GetETag(),
	})
}

func (h *Handler) ListFlags(c *gin.Context) {
	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	pageSize, _ := strconv.Atoi(c.DefaultQuery("page_size", "20"))
	search := c.Query("search")

	if page < 1 {
		page = 1
	}
	if pageSize < 1 || pageSize > 100 {
		pageSize = 20
	}

	query := h.db.Model(&domain.Flag{})
	if search != "" {
		query = query.Where("name ILIKE ? OR key ILIKE ?", "%"+search+"%", "%"+search+"%")
	}

	var total int64
	query.Count(&total)

	var flags []domain.Flag
	offset := (page - 1) * pageSize
	err := query.Order("created_at DESC").Offset(offset).Limit(pageSize).Find(&flags).Error
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"items":     flags,
		"total":     total,
		"page":      page,
		"page_size": pageSize,
	})
}

func (h *Handler) GetFlag(c *gin.Context) {
	id := c.Param("id")
	var flag domain.Flag
	if err := h.db.First(&flag, "id = ?", id).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "flag not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, flag)
}

func (h *Handler) CreateFlag(c *gin.Context) {
	var req CreateFlagRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	rulesJSON := ""
	if len(req.RolloutRules) > 0 {
		for i := range req.RolloutRules {
			if req.RolloutRules[i].ID == "" {
				req.RolloutRules[i].ID = uuid.NewString()
			}
		}
		b, _ := json.Marshal(req.RolloutRules)
		rulesJSON = string(b)
	}

	now := time.Now()
	flag := &domain.Flag{
		ID:           uuid.NewString(),
		Name:         req.Name,
		Key:          req.Key,
		Enabled:      req.Enabled,
		Type:         req.Type,
		Value:        h.marshalValue(req.Value, req.Type),
		DefaultValue: h.marshalValue(req.DefaultValue, req.Type),
		RolloutRules: rulesJSON,
		ScheduledAt:  req.ScheduledAt,
		CreatedBy:    h.GetOperator(c),
		UpdatedBy:    h.GetOperator(c),
		Version:      1,
		CreatedAt:    now,
		UpdatedAt:    now,
	}

	tx := h.db.Begin()
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
		}
	}()

	var existing domain.Flag
	if err := tx.Where("key = ?", req.Key).First(&existing).Error; err == nil {
		tx.Rollback()
		c.JSON(http.StatusConflict, gin.H{"error": "flag key already exists"})
		return
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	if err := tx.Create(flag).Error; err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	if err := h.saveFlagVersionTx(tx, flag, h.GetOperator(c)); err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": "save version failed: " + err.Error()})
		return
	}

	if err := h.createAuditLogTx(tx, c, flag.ID, flag.Key, "create",
		fmt.Sprintf(`{"type":"create","version":%d,"enabled":%t}`, flag.Version, flag.Enabled),
		nil, flag); err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": "save audit log failed: " + err.Error()})
		return
	}

	if err := tx.Commit().Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "commit failed: " + err.Error()})
		return
	}

	h.cache.ApplyFlagChanges([]domain.Flag{*flag}, nil, "create_flag")
	c.JSON(http.StatusCreated, flag)
}

func (h *Handler) UpdateFlag(c *gin.Context) {
	id := c.Param("id")

	tx := h.db.Begin()
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
		}
	}()

	var flag domain.Flag
	if err := tx.First(&flag, "id = ?", id).Error; err != nil {
		tx.Rollback()
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "flag not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	beforeSnapshot, _ := json.Marshal(flag)

	var req UpdateFlagRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		tx.Rollback()
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	changed := false
	if req.Name != nil && flag.Name != *req.Name {
		flag.Name = *req.Name
		changed = true
	}
	if req.Enabled != nil && flag.Enabled != *req.Enabled {
		flag.Enabled = *req.Enabled
		changed = true
	}
	if req.Value != nil {
		newVal := h.marshalValue(req.Value, flag.Type)
		if newVal != flag.Value {
			flag.Value = newVal
			changed = true
		}
	}
	if req.DefaultValue != nil {
		newDef := h.marshalValue(req.DefaultValue, flag.Type)
		if newDef != flag.DefaultValue {
			flag.DefaultValue = newDef
			changed = true
		}
	}
	if req.RolloutRules != nil {
		for i := range *req.RolloutRules {
			if (*req.RolloutRules)[i].ID == "" {
				(*req.RolloutRules)[i].ID = uuid.NewString()
			}
		}
		b, _ := json.Marshal(*req.RolloutRules)
		newRules := string(b)
		if newRules != flag.RolloutRules {
			flag.RolloutRules = newRules
			changed = true
		}
	}
	if req.ScheduledAt != nil {
		var orig, target string
		if flag.ScheduledAt != nil {
			orig = flag.ScheduledAt.Format(time.RFC3339Nano)
		}
		target = (*req.ScheduledAt).Format(time.RFC3339Nano)
		if orig != target {
			flag.ScheduledAt = req.ScheduledAt
			changed = true
		}
	}

	if !changed {
		tx.Rollback()
		c.JSON(http.StatusOK, flag)
		return
	}

	flag.Version += 1
	flag.UpdatedBy = h.GetOperator(c)
	flag.UpdatedAt = time.Now()

	if err := tx.Save(&flag).Error; err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	if err := h.saveFlagVersionTx(tx, &flag, h.GetOperator(c)); err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": "save version failed: " + err.Error()})
		return
	}

	var before map[string]interface{}
	json.Unmarshal(beforeSnapshot, &before)
	if err := h.createAuditLogTx(tx, c, flag.ID, flag.Key, "update",
		fmt.Sprintf(`{"type":"update","version":%d,"enabled":%t,"key":"%s"}`, flag.Version, flag.Enabled, flag.Key),
		before, flag); err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": "save audit log failed: " + err.Error()})
		return
	}

	if err := tx.Commit().Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "commit failed: " + err.Error()})
		return
	}

	h.cache.ApplyFlagChanges([]domain.Flag{flag}, nil, "update_flag")
	c.JSON(http.StatusOK, flag)
}

func (h *Handler) DeleteFlag(c *gin.Context) {
	id := c.Param("id")

	tx := h.db.Begin()
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
		}
	}()

	var flag domain.Flag
	if err := tx.First(&flag, "id = ?", id).Error; err != nil {
		tx.Rollback()
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "flag not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	beforeSnapshot, _ := json.Marshal(flag)

	if err := tx.Delete(&flag).Error; err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var before map[string]interface{}
	json.Unmarshal(beforeSnapshot, &before)
	if err := h.createAuditLogTx(tx, c, flag.ID, flag.Key, "delete",
		fmt.Sprintf(`{"type":"delete","version":%d,"enabled":%t,"key":"%s"}`, flag.Version, flag.Enabled, flag.Key),
		before, nil); err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": "save audit log failed: " + err.Error()})
		return
	}

	if err := tx.Commit().Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "commit failed: " + err.Error()})
		return
	}

	h.cache.ApplyFlagChanges(nil, []string{flag.Key}, "delete_flag")
	c.JSON(http.StatusNoContent, nil)
}

func (h *Handler) RollbackFlag(c *gin.Context) {
	id := c.Param("id")
	var req RollbackRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	tx := h.db.Begin()
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
		}
	}()

	var flag domain.Flag
	if err := tx.First(&flag, "id = ?", id).Error; err != nil {
		tx.Rollback()
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "flag not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var version domain.FlagVersion
	err := tx.Where("flag_id = ? AND version = ?", id, req.Version).
		First(&version).Error
	if err != nil {
		tx.Rollback()
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "version not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	fromVersion := flag.Version
	targetVersion := req.Version

	beforeSnapshot, _ := json.Marshal(flag)

	var restored domain.Flag
	if err := json.Unmarshal([]byte(version.Snapshot), &restored); err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": "restore snapshot failed: " + err.Error()})
		return
	}

	flag.Name = restored.Name
	flag.Enabled = restored.Enabled
	flag.Value = restored.Value
	flag.DefaultValue = restored.DefaultValue
	flag.RolloutRules = restored.RolloutRules
	flag.ScheduledAt = restored.ScheduledAt
	flag.Version += 1
	newVersion := flag.Version
	flag.UpdatedBy = h.GetOperator(c)
	flag.UpdatedAt = time.Now()

	if err := tx.Save(&flag).Error; err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	if err := h.saveFlagVersionTx(tx, &flag, h.GetOperator(c)); err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": "save version failed: " + err.Error()})
		return
	}

	var before map[string]interface{}
	json.Unmarshal(beforeSnapshot, &before)

	rollbackAction := fmt.Sprintf("rollback:v%d->v%d=v%d", fromVersion, targetVersion, newVersion)
	rollbackDetail := fmt.Sprintf(`{"type":"rollback","from_version":%d,"target_version":%d,"new_version":%d,"key":"%s","enabled_after":%t}`,
		fromVersion, targetVersion, newVersion, flag.Key, flag.Enabled)
	if err := h.createAuditLogTx(tx, c, flag.ID, flag.Key, rollbackAction, rollbackDetail, before, flag); err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": "save audit log failed: " + err.Error()})
		return
	}

	if err := tx.Commit().Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "commit failed: " + err.Error()})
		return
	}

	h.cache.ApplyFlagChanges([]domain.Flag{flag}, nil, fmt.Sprintf("rollback_v%d", req.Version))

	c.JSON(http.StatusOK, gin.H{
		"flag":             flag,
		"rollback_from_v":  fromVersion,
		"rollback_to_v":    targetVersion,
		"rollback_new_v":   newVersion,
	})
}

func (h *Handler) ListFlagVersions(c *gin.Context) {
	id := c.Param("id")
	var versions []domain.FlagVersion
	err := h.db.Where("flag_id = ?", id).Order("version DESC").Find(&versions).Error
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, versions)
}

func (h *Handler) ListAuditLogs(c *gin.Context) {
	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	pageSize, _ := strconv.Atoi(c.DefaultQuery("page_size", "50"))
	flagKey := c.Query("flag_key")
	operator := c.Query("operator")
	action := c.Query("action")
	startTime := c.Query("start_time")
	endTime := c.Query("end_time")

	if page < 1 {
		page = 1
	}
	if pageSize < 1 || pageSize > 200 {
		pageSize = 50
	}

	query := h.db.Model(&domain.AuditLog{})
	if flagKey != "" {
		query = query.Where("flag_key = ?", flagKey)
	}
	if operator != "" {
		query = query.Where("operator = ?", operator)
	}
	if action != "" {
		query = query.Where("action ILIKE ?", action+"%")
	}
	if startTime != "" {
		if t, err := time.Parse(time.RFC3339, startTime); err == nil {
			query = query.Where("created_at >= ?", t)
		}
	}
	if endTime != "" {
		if t, err := time.Parse(time.RFC3339, endTime); err == nil {
			query = query.Where("created_at <= ?", t)
		}
	}

	var total int64
	query.Count(&total)

	var logs []domain.AuditLog
	offset := (page - 1) * pageSize
	err := query.Order("created_at DESC").Offset(offset).Limit(pageSize).Find(&logs).Error
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"items":     logs,
		"total":     total,
		"page":      page,
		"page_size": pageSize,
	})
}

func (h *Handler) SyncFlags(c *gin.Context) {
	clientETag := strings.TrimSpace(c.GetHeader("If-None-Match"))
	if clientETag == "" {
		clientETag = strings.TrimSpace(c.Query("etag"))
	}

	var since time.Time
	if sinceStr := strings.TrimSpace(c.Query("since")); sinceStr != "" {
		if t, err := time.Parse(time.RFC3339, sinceStr); err == nil {
			since = t
		}
	}

	serverETag := h.cache.GetETag()
	if clientETag != "" && clientETag == serverETag {
		c.Status(http.StatusNotModified)
		return
	}

	delta, err := h.cache.ComputeDelta(clientETag, since)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.Header("ETag", delta.ETag)
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, delta)
}

func (h *Handler) GetFlagStatus(c *gin.Context) {
	key := c.Param("key")
	if key == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "flag key is required"})
		return
	}

	if sinceStr := strings.TrimSpace(c.Query("since")); sinceStr != "" {
		if t, err := time.Parse(time.RFC3339, sinceStr); err == nil {
			result, err := h.cache.GetFlagStatusSince(key, t)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, result)
			return
		}
	}

	status, err := h.cache.GetFlagStatus(key)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, status)
}

func (h *Handler) Health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status": "ok",
		"etag":   h.cache.GetETag(),
		"time":   time.Now(),
	})
}

func (h *Handler) ActivateScheduledFlags(now time.Time) ([]domain.Flag, error) {
	var flags []domain.Flag
	if err := h.db.Where("enabled = ? AND scheduled_at IS NOT NULL AND scheduled_at <= ?", false, now).
		Find(&flags).Error; err != nil {
		return nil, err
	}

	if len(flags) == 0 {
		return nil, nil
	}

	activated := make([]domain.Flag, 0, len(flags))
	for _, f := range flags {
		tx := h.db.Begin()
		oldEnabled := f.Enabled
		f.Enabled = true
		f.ScheduledAt = nil
		f.UpdatedAt = now

		beforeSnapshot, _ := json.Marshal(f)
		f.Version += 1

		if err := tx.Save(&f).Error; err != nil {
			tx.Rollback()
			return nil, fmt.Errorf("activate flag %s: %w", f.Key, err)
		}
		if err := h.saveFlagVersionTx(tx, &f, "system_scheduler"); err != nil {
			tx.Rollback()
			return nil, fmt.Errorf("save version for %s: %w", f.Key, err)
		}

		var before map[string]interface{}
		json.Unmarshal(beforeSnapshot, &before)
		if err := h.createAuditLogTxNoCtx(tx, f.ID, f.Key, "scheduled_activate",
			fmt.Sprintf(`{"type":"scheduled_activate","version":%d,"key":"%s","enabled_after":%t}`, f.Version, f.Key, f.Enabled),
			before, f, "system_scheduler"); err != nil {
			tx.Rollback()
			return nil, fmt.Errorf("save audit for %s: %w", f.Key, err)
		}

		if err := tx.Commit().Error; err != nil {
			return nil, fmt.Errorf("commit %s: %w", f.Key, err)
		}

		activated = append(activated, f)
		log.Printf("[Main] Scheduled flag activated: %s (was enabled=%v)", f.Key, oldEnabled)
	}

	if len(activated) > 0 {
		h.cache.ApplyFlagChanges(activated, nil, "scheduled_activate")
	}

	return activated, nil
}

func (h *Handler) createAuditLogTxNoCtx(tx *gorm.DB, flagID, flagKey, action string, actionDetail string, before, after interface{}, operator string) error {
	beforeJSON, _ := json.Marshal(before)
	afterJSON, _ := json.Marshal(after)
	auditLog := &domain.AuditLog{
		ID:           uuid.NewString(),
		FlagID:       flagID,
		FlagKey:      flagKey,
		Action:       action,
		ActionDetail: actionDetail,
		Operator:     operator,
		Before:       string(beforeJSON),
		After:        string(afterJSON),
		IPAddress:    "system",
		UserAgent:    "scheduler",
		CreatedAt:    time.Now(),
	}
	return tx.Create(auditLog).Error
}
