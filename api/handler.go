package api

import (
	"encoding/json"
	"errors"
	"fmt"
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

func (h *Handler) createAuditLog(c *gin.Context, flagID, flagKey, action string, before, after interface{}) {
	beforeJSON, _ := json.Marshal(before)
	afterJSON, _ := json.Marshal(after)

	log := &domain.AuditLog{
		ID:        uuid.NewString(),
		FlagID:    flagID,
		FlagKey:   flagKey,
		Action:    action,
		Operator:  h.GetOperator(c),
		Before:    string(beforeJSON),
		After:     string(afterJSON),
		IPAddress: c.ClientIP(),
		UserAgent: c.GetHeader("User-Agent"),
		CreatedAt: time.Now(),
	}
	h.db.Create(log)
}

func (h *Handler) saveFlagVersion(flag *domain.Flag, operator string) error {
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

	if err := h.db.Create(version).Error; err != nil {
		return err
	}

	var count int64
	h.db.Model(&domain.FlagVersion{}).Where("flag_id = ?", flag.ID).Count(&count)
	if count > 10 {
		var oldVersions []domain.FlagVersion
		h.db.Where("flag_id = ?", flag.ID).
			Order("version ASC").
			Limit(int(count - 10)).
			Find(&oldVersions)
		for _, v := range oldVersions {
			h.db.Delete(&v)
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

	var existing domain.Flag
	if err := h.db.Where("key = ?", req.Key).First(&existing).Error; err == nil {
		c.JSON(http.StatusConflict, gin.H{"error": "flag key already exists"})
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
		CreatedAt:    time.Now(),
		UpdatedAt:    time.Now(),
	}

	tx := h.db.Begin()
	if err := tx.Create(flag).Error; err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	if err := h.saveFlagVersion(flag, h.GetOperator(c)); err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": "save version failed: " + err.Error()})
		return
	}

	tx.Commit()

	h.createAuditLog(c, flag.ID, flag.Key, "create", nil, flag)
	h.cache.InvalidateFlag(flag.Key)

	c.JSON(http.StatusCreated, flag)
}

func (h *Handler) UpdateFlag(c *gin.Context) {
	id := c.Param("id")
	var flag domain.Flag
	if err := h.db.First(&flag, "id = ?", id).Error; err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "flag not found"})
		return
	}

	beforeSnapshot, _ := json.Marshal(flag)

	var req UpdateFlagRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	changed := false
	if req.Name != nil {
		flag.Name = *req.Name
		changed = true
	}
	if req.Enabled != nil {
		flag.Enabled = *req.Enabled
		changed = true
	}
	if req.Value != nil {
		flag.Value = h.marshalValue(req.Value, flag.Type)
		changed = true
	}
	if req.DefaultValue != nil {
		flag.DefaultValue = h.marshalValue(req.DefaultValue, flag.Type)
		changed = true
	}
	if req.RolloutRules != nil {
		for i := range *req.RolloutRules {
			if (*req.RolloutRules)[i].ID == "" {
				(*req.RolloutRules)[i].ID = uuid.NewString()
			}
		}
		b, _ := json.Marshal(*req.RolloutRules)
		flag.RolloutRules = string(b)
		changed = true
	}
	if req.ScheduledAt != nil {
		flag.ScheduledAt = req.ScheduledAt
		changed = true
	}

	if !changed {
		c.JSON(http.StatusOK, flag)
		return
	}

	flag.Version += 1
	flag.UpdatedBy = h.GetOperator(c)
	flag.UpdatedAt = time.Now()

	tx := h.db.Begin()
	if err := tx.Save(&flag).Error; err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	if err := h.saveFlagVersion(&flag, h.GetOperator(c)); err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": "save version failed: " + err.Error()})
		return
	}

	tx.Commit()

	var before map[string]interface{}
	json.Unmarshal(beforeSnapshot, &before)
	h.createAuditLog(c, flag.ID, flag.Key, "update", before, flag)
	h.cache.InvalidateFlag(flag.Key)

	c.JSON(http.StatusOK, flag)
}

func (h *Handler) DeleteFlag(c *gin.Context) {
	id := c.Param("id")
	var flag domain.Flag
	if err := h.db.First(&flag, "id = ?", id).Error; err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "flag not found"})
		return
	}

	beforeSnapshot, _ := json.Marshal(flag)

	if err := h.db.Delete(&flag).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var before map[string]interface{}
	json.Unmarshal(beforeSnapshot, &before)
	h.createAuditLog(c, flag.ID, flag.Key, "delete", before, nil)
	h.cache.InvalidateFlag(flag.Key)

	c.JSON(http.StatusNoContent, nil)
}

func (h *Handler) RollbackFlag(c *gin.Context) {
	id := c.Param("id")
	var req RollbackRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	var flag domain.Flag
	if err := h.db.First(&flag, "id = ?", id).Error; err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "flag not found"})
		return
	}

	var version domain.FlagVersion
	err := h.db.Where("flag_id = ? AND version = ?", id, req.Version).
		First(&version).Error
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "version not found"})
		return
	}

	beforeSnapshot, _ := json.Marshal(flag)

	var restored domain.Flag
	if err := json.Unmarshal([]byte(version.Snapshot), &restored); err != nil {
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
	flag.UpdatedBy = h.GetOperator(c)
	flag.UpdatedAt = time.Now()

	tx := h.db.Begin()
	if err := tx.Save(&flag).Error; err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	if err := h.saveFlagVersion(&flag, h.GetOperator(c)); err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": "save version failed: " + err.Error()})
		return
	}

	tx.Commit()

	var before map[string]interface{}
	json.Unmarshal(beforeSnapshot, &before)
	h.createAuditLog(c, flag.ID, flag.Key, fmt.Sprintf("rollback_to_v%d", req.Version), before, flag)
	h.cache.InvalidateFlag(flag.Key)

	c.JSON(http.StatusOK, flag)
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
		query = query.Where("action = ?", action)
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

type SyncResponse struct {
	Flags []domain.Flag `json:"flags"`
	ETag  string        `json:"etag"`
}

func (h *Handler) SyncFlags(c *gin.Context) {
	clientETag := strings.TrimSpace(c.GetHeader("If-None-Match"))
	serverETag := h.cache.GetETag()

	if clientETag != "" && clientETag == serverETag {
		c.Status(http.StatusNotModified)
		return
	}

	flags, err := h.cache.GetAllFlags()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.Header("ETag", serverETag)
	c.JSON(http.StatusOK, SyncResponse{
		Flags: flags,
		ETag:  serverETag,
	})
}

func (h *Handler) Health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status": "ok",
		"etag":   h.cache.GetETag(),
		"time":   time.Now(),
	})
}
