package services

import (
	"context"
	"database/sql"
	"datatrace/models"
	"datatrace/utils"
	"fmt"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

// CredentialService 凭据管理服务
type CredentialService struct {
	db     *gorm.DB
	crypto *utils.CryptoService
}

// NewCredentialService 创建凭据服务
func NewCredentialService(db *gorm.DB, crypto *utils.CryptoService) *CredentialService {
	return &CredentialService{db: db, crypto: crypto}
}

// CreateCredentialRequest 创建凭据请求
type CreateCredentialRequest struct {
	Name        string `json:"name" binding:"required"`
	Description string `json:"description"`
	Type        string `json:"type" binding:"omitempty,oneof=mysql mysql8"`
	Permissions string `json:"permissions" binding:"omitempty,oneof=read read_write full"`
	Username    string `json:"username" binding:"required"`
	Password    string `json:"password" binding:"required"`
}

// UpdateCredentialRequest 更新凭据请求
type UpdateCredentialRequest struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Type        string `json:"type" binding:"omitempty,oneof=mysql mysql8"`
	Permissions string `json:"permissions" binding:"omitempty,oneof=read read_write full"`
	Username    string `json:"username"`
	Password    string `json:"password"`
}

// CredentialTestOptions 测试凭据连接时的可选覆盖地址
type CredentialTestOptions struct {
	Host         string `json:"host"`
	Port         int    `json:"port"`
	DatabaseName string `json:"database_name"`
}

// CredentialTestResult 凭据连接测试结果
type CredentialTestResult struct {
	Success bool   `json:"success"`
	Message string `json:"message"`
	Checked int    `json:"checked"`
	Failed  int    `json:"failed,omitempty"`
}

func normalizeCredential(cred *models.Credential) {
	if cred.Type == "" {
		cred.Type = "mysql"
	}
	if cred.Permissions == "" {
		cred.Permissions = "read"
	}
}

func (s *CredentialService) usageCounts() map[string]int {
	type usageRow struct {
		CredentialID string
		Count        int
	}
	var rows []usageRow
	counts := map[string]int{}
	if err := s.db.Model(&models.DataSource{}).
		Select("credential_id, count(*) as count").
		Where("credential_id IS NOT NULL AND credential_id <> ''").
		Group("credential_id").
		Scan(&rows).Error; err != nil {
		return counts
	}
	for _, row := range rows {
		counts[row.CredentialID] = row.Count
	}
	return counts
}

func (s *CredentialService) usedBy(id string) int {
	var count int64
	s.db.Model(&models.DataSource{}).Where("credential_id = ?", id).Count(&count)
	return int(count)
}

// Create 创建凭据
func (s *CredentialService) Create(req *CreateCredentialRequest) (*models.Credential, error) {
	encryptedPwd, err := s.crypto.Encrypt(req.Password)
	if err != nil {
		return nil, fmt.Errorf("密码加密失败: %w", err)
	}

	cred := &models.Credential{
		ID:          uuid.New().String(),
		Name:        req.Name,
		Description: req.Description,
		Type:        req.Type,
		Permissions: req.Permissions,
		Username:    req.Username,
		Password:    encryptedPwd,
	}
	normalizeCredential(cred)

	if err := s.db.Create(cred).Error; err != nil {
		return nil, fmt.Errorf("创建凭据失败: %w", err)
	}
	cred.Password = "******"
	cred.Used = 0
	return cred, nil
}

// List 获取凭据列表（密码脱敏）
func (s *CredentialService) List() ([]models.Credential, error) {
	var creds []models.Credential
	if err := s.db.Order("created_at DESC").Find(&creds).Error; err != nil {
		return nil, err
	}
	usage := s.usageCounts()
	// 密码脱敏
	for i := range creds {
		normalizeCredential(&creds[i])
		creds[i].Password = "******"
		creds[i].Used = usage[creds[i].ID]
	}
	return creds, nil
}

// GetByID 根据 ID 获取凭据
func (s *CredentialService) GetByID(id string) (*models.Credential, error) {
	var cred models.Credential
	if err := s.db.First(&cred, "id = ?", id).Error; err != nil {
		return nil, err
	}
	normalizeCredential(&cred)
	cred.Password = "******"
	cred.Used = s.usedBy(id)
	return &cred, nil
}

// GetByIDWithPassword 根据 ID 获取凭据（含解密密码，内部使用）
func (s *CredentialService) GetByIDWithPassword(id string) (*models.Credential, error) {
	var cred models.Credential
	if err := s.db.First(&cred, "id = ?", id).Error; err != nil {
		return nil, err
	}
	normalizeCredential(&cred)
	return &cred, nil
}

// DecryptPassword 解密凭据密码
func (s *CredentialService) DecryptPassword(cred *models.Credential) (string, error) {
	return s.crypto.Decrypt(cred.Password)
}

// DecryptString 解密任意加密字符串
func (s *CredentialService) DecryptString(encrypted string) (string, error) {
	return s.crypto.Decrypt(encrypted)
}

// Update 更新凭据
func (s *CredentialService) Update(id string, req *UpdateCredentialRequest) (*models.Credential, error) {
	var cred models.Credential
	if err := s.db.First(&cred, "id = ?", id).Error; err != nil {
		return nil, fmt.Errorf("凭据不存在: %w", err)
	}

	updates := map[string]interface{}{}
	if req.Name != "" {
		updates["name"] = req.Name
	}
	if req.Description != "" {
		updates["description"] = req.Description
	}
	if req.Type != "" {
		updates["type"] = req.Type
	}
	if req.Permissions != "" {
		updates["permissions"] = req.Permissions
	}
	if req.Username != "" {
		updates["username"] = req.Username
	}
	if req.Password != "" {
		encryptedPwd, err := s.crypto.Encrypt(req.Password)
		if err != nil {
			return nil, fmt.Errorf("密码加密失败: %w", err)
		}
		updates["password"] = encryptedPwd
	}
	updates["updated_at"] = time.Now()

	if err := s.db.Model(&cred).Updates(updates).Error; err != nil {
		return nil, fmt.Errorf("更新凭据失败: %w", err)
	}

	if err := s.db.First(&cred, "id = ?", id).Error; err != nil {
		return nil, fmt.Errorf("读取更新后的凭据失败: %w", err)
	}
	normalizeCredential(&cred)
	cred.Password = "******"
	cred.Used = s.usedBy(id)
	return &cred, nil
}

// Delete 删除凭据（被数据源引用时拒绝）
func (s *CredentialService) Delete(id string) error {
	// 检查是否被数据源引用
	var count int64
	s.db.Model(&models.DataSource{}).Where("credential_id = ?", id).Count(&count)
	if count > 0 {
		return fmt.Errorf("该凭据正被 %d 个数据源使用，无法删除", count)
	}

	if err := s.db.Delete(&models.Credential{}, "id = ?", id).Error; err != nil {
		return fmt.Errorf("删除凭据失败: %w", err)
	}
	return nil
}

// TestConnection 验证凭据。可指定临时地址测试；否则测试所有引用该凭据的数据源。
// 没有任何引用且未提供地址时只验证解密是否有效。
func (s *CredentialService) TestConnection(id string, opts CredentialTestOptions) (*CredentialTestResult, error) {
	cred, err := s.GetByIDWithPassword(id)
	if err != nil {
		return nil, fmt.Errorf("凭据不存在: %w", err)
	}
	password, err := s.DecryptPassword(cred)
	if err != nil {
		return nil, fmt.Errorf("解密凭据密码失败: %w", err)
	}

	type endpoint struct {
		Host         string
		Port         int
		DatabaseName string
	}
	var endpoints []endpoint
	if opts.Host != "" {
		port := opts.Port
		if port <= 0 {
			port = 3306
		}
		endpoints = append(endpoints, endpoint{Host: opts.Host, Port: port, DatabaseName: opts.DatabaseName})
	} else {
		var sources []models.DataSource
		if err := s.db.Where("credential_id = ?", id).Find(&sources).Error; err != nil {
			return nil, fmt.Errorf("查询引用数据源失败: %w", err)
		}
		for _, ds := range sources {
			endpoints = append(endpoints, endpoint{Host: ds.Host, Port: ds.Port, DatabaseName: ds.DatabaseName})
		}
	}

	if len(endpoints) == 0 {
		return &CredentialTestResult{
			Success: true,
			Message: "凭据已解密校验通过（未被数据源引用，未执行网络连接）",
		}, nil
	}

	result := &CredentialTestResult{Checked: len(endpoints)}
	var firstErr error
	for _, ep := range endpoints {
		if err := testMySQLConnection(ep.Host, ep.Port, cred.Username, password, ep.DatabaseName); err != nil {
			result.Failed++
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if result.Failed > 0 {
		result.Success = false
		result.Message = fmt.Sprintf("%d/%d 个引用数据源连接失败: %v", result.Failed, result.Checked, firstErr)
		return result, nil
	}
	result.Success = true
	if opts.Host != "" {
		result.Message = "连接成功"
	} else {
		result.Message = fmt.Sprintf("全部 %d 个引用数据源连接正常", result.Checked)
	}
	return result, nil
}

func testMySQLConnection(host string, port int, username, password, databaseName string) error {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local&timeout=5s",
		username, password, host, port, databaseName)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("连接失败: %w", err)
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("连接测试失败: %w", err)
	}
	return nil
}
