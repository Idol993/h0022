package domain

import (
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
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

type RolloutRulesJSON []RolloutRule

func (r RolloutRulesJSON) Value() (string, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

type FlagValue struct {
	Boolean bool    `json:"boolean,omitempty"`
	Number  float64 `json:"number,omitempty"`
	String  string  `json:"string,omitempty"`
}

type Flag struct {
	ID           string         `gorm:"primaryKey;type:uuid" json:"id"`
	Name         string         `gorm:"not null;size:255" json:"name"`
	Key          string         `gorm:"uniqueIndex;not null;size:255" json:"key"`
	Enabled      bool           `gorm:"not null;default:false" json:"enabled"`
	Type         FlagType       `gorm:"not null;size:32" json:"type"`
	Value        string         `gorm:"type:text" json:"value"`
	DefaultValue string         `gorm:"type:text" json:"default_value"`
	RolloutRules string         `gorm:"type:json" json:"rollout_rules"`
	ScheduledAt  *time.Time     `json:"scheduled_at,omitempty"`
	CreatedBy    string         `gorm:"size:255" json:"created_by"`
	UpdatedBy    string         `gorm:"size:255" json:"updated_by"`
	Version      int            `gorm:"not null;default:1" json:"version"`
	CreatedAt    time.Time      `json:"created_at"`
	UpdatedAt    time.Time      `json:"updated_at"`
	DeletedAt    gorm.DeletedAt `gorm:"index" json:"-"`
}

type FlagVersion struct {
	ID           string    `gorm:"primaryKey;type:uuid" json:"id"`
	FlagID       string    `gorm:"index;not null;type:uuid" json:"flag_id"`
	Version      int       `gorm:"not null" json:"version"`
	Name         string    `gorm:"size:255" json:"name"`
	Enabled      bool      `json:"enabled"`
	Type         FlagType  `gorm:"size:32" json:"type"`
	Value        string    `gorm:"type:text" json:"value"`
	DefaultValue string    `gorm:"type:text" json:"default_value"`
	RolloutRules string    `gorm:"type:json" json:"rollout_rules"`
	Snapshot     string    `gorm:"type:json" json:"snapshot"`
	CreatedBy    string    `gorm:"size:255" json:"created_by"`
	CreatedAt    time.Time `json:"created_at"`
}

type AuditLog struct {
	ID           string    `gorm:"primaryKey;type:uuid" json:"id"`
	FlagID       string    `gorm:"index;type:uuid" json:"flag_id,omitempty"`
	FlagKey      string    `gorm:"index;size:255" json:"flag_key,omitempty"`
	Action       string    `gorm:"not null;size:64" json:"action"`
	ActionDetail string    `gorm:"type:json" json:"action_detail,omitempty"`
	Operator     string    `gorm:"index;not null;size:255" json:"operator"`
	Before       string    `gorm:"type:json" json:"before,omitempty"`
	After        string    `gorm:"type:json" json:"after,omitempty"`
	IPAddress    string    `gorm:"size:64" json:"ip_address,omitempty"`
	UserAgent    string    `gorm:"size:512" json:"user_agent,omitempty"`
	CreatedAt    time.Time `gorm:"index" json:"created_at"`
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

func (f *Flag) BeforeCreate(tx *gorm.DB) error {
	if f.ID == "" {
		f.ID = uuid.NewString()
	}
	return nil
}

func (fv *FlagVersion) BeforeCreate(tx *gorm.DB) error {
	if fv.ID == "" {
		fv.ID = uuid.NewString()
	}
	return nil
}

func (al *AuditLog) BeforeCreate(tx *gorm.DB) error {
	if al.ID == "" {
		al.ID = uuid.NewString()
	}
	return nil
}

func (f *Flag) ParseRolloutRules() ([]RolloutRule, error) {
	if f.RolloutRules == "" {
		return nil, nil
	}
	var rules []RolloutRule
	err := json.Unmarshal([]byte(f.RolloutRules), &rules)
	return rules, err
}

func (f *Flag) ParseValue() interface{} {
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

func (f *Flag) ParseDefaultValue() interface{} {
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

func conditionMatches(cond Condition, attributes map[string]interface{}) (bool, error) {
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

func allConditionsMatch(conditions []Condition, attributes map[string]interface{}) (bool, error) {
	for _, cond := range conditions {
		matched, err := conditionMatches(cond, attributes)
		if err != nil {
			return false, err
		}
		if !matched {
			return false, nil
		}
	}
	return true, nil
}

func computeWeightHash(key string, userID string) uint32 {
	h := sha1.New()
	h.Write([]byte(key + ":" + userID))
	sum := h.Sum(nil)
	hash := uint32(sum[0])<<24 | uint32(sum[1])<<16 | uint32(sum[2])<<8 | uint32(sum[3])
	return hash
}

func (f *Flag) Evaluate(attributes map[string]interface{}) *EvaluationResult {
	result := &EvaluationResult{
		Key:     f.Key,
		Type:    f.Type,
		Enabled: false,
		Value:   f.ParseDefaultValue(),
	}

	if !f.Enabled {
		result.Detail = &EvaluationDetail{Reason: "flag_disabled"}
		return result
	}

	if f.ScheduledAt != nil && time.Now().Before(*f.ScheduledAt) {
		result.Detail = &EvaluationDetail{Reason: "flag_not_scheduled_yet"}
		return result
	}

	rules, err := f.ParseRolloutRules()
	if err != nil || len(rules) == 0 {
		result.Enabled = true
		result.Value = f.ParseValue()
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

		condMatched, err := allConditionsMatch(rule.Conditions, attributes)
		if err != nil || !condMatched {
			continue
		}

		if rule.Weight >= 100 {
			result.Enabled = true
			result.Value = f.ParseValue()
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

		hash := computeWeightHash(f.Key, userID)
		percent := int(math.Mod(float64(hash%10000)/100.0, 100))
		detail := &EvaluationDetail{
			MatchedRuleID:   rule.ID,
			MatchedRuleName: rule.Name,
			WeightHash:      hash,
			WeightPercent:   rule.Weight,
		}

		if percent < rule.Weight {
			result.Enabled = true
			result.Value = f.ParseValue()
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
