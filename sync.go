package iotsdk

import (
	"context"
	"encoding/json"
	"fmt"
)

// =============================================================================
// 同步相关的请求/响应类型
// =============================================================================

// DeptSyncRequest 机构同步请求
type DeptSyncRequest struct {
	ID        uint    `json:"id"`                  // 机构ID
	ParentID  uint    `json:"parent_id"`           // 父级ID
	DeptName  string  `json:"dept_name"`           // 机构名称
	OrderNum  int     `json:"order_num,omitempty"` // 排序
	Leader    string  `json:"leader,omitempty"`    // 负责人
	Phone     string  `json:"phone,omitempty"`     // 电话
	Email     string  `json:"email,omitempty"`     // 邮箱
	Status    string  `json:"status,omitempty"`    // 状态: 0-正常, 1-停用
	DeptType  string  `json:"dept_type,omitempty"` // 机构类型
	Latitude  float64 `json:"latitude,omitempty"`  // 纬度
	Longitude float64 `json:"longitude,omitempty"` // 经度
	Address   string  `json:"address,omitempty"`   // 地址
	Remark    string  `json:"remark,omitempty"`    // 备注
}

// DeptSyncResponse 机构同步响应
type DeptSyncResponse struct {
	DeptID  uint `json:"dept_id"`
	Created bool `json:"created"`
	Updated bool `json:"updated"`
}

// ProductModelSyncRequest 物模型同步请求
type ProductModelSyncRequest struct {
	ProductID    string                 `json:"product_id"`              // 产品ID
	Name         string                 `json:"name"`                    // 测点名称
	Code         string                 `json:"code"`                    // 测点标识
	AccessMode   string                 `json:"access_mode,omitempty"`   // 访问模式: r-只读, rw-读写
	FunctionType string                 `json:"function_type,omitempty"` // 功能类型: property, event, service
	DataType     string                 `json:"data_type"`               // 数据类型: int, float, double, bool, text, enum
	TypeSpec     map[string]interface{} `json:"type_spec,omitempty"`     // 类型规格（单位、范围、枚举值等）
	Remark       string                 `json:"remark,omitempty"`        // 备注
}

// ProductModelSyncResponse 物模型同步响应
type ProductModelSyncResponse struct {
	ModelID uint `json:"model_id"`
	Created bool `json:"created"`
	Updated bool `json:"updated"`
}

// BatchSyncResponse 批量同步响应
type BatchSyncResponse struct {
	TotalCount   int      `json:"total_count"`
	CreatedCount int      `json:"created_count"`
	UpdatedCount int      `json:"updated_count"`
	SkippedCount int      `json:"skipped_count"`
	ErrorCount   int      `json:"error_count"`
	Errors       []string `json:"errors,omitempty"`
}

// RebuildSuperTableRequest 重建超级表请求
type RebuildSuperTableRequest struct {
	ProductIDs []string `json:"product_ids,omitempty"` // 指定产品ID列表，为空则重建所有
}

// RebuildSuperTableResponse 重建超级表响应
type RebuildSuperTableResponse struct {
	Success  bool   `json:"success"`
	Message  string `json:"message"`
	Duration string `json:"duration"`
}

// RefreshCacheResponse 刷新缓存响应
type RefreshCacheResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message"`
}

// DeviceInfoSyncRequest 设备扩展信息同步请求
type DeviceInfoSyncRequest struct {
	DeviceID                string `json:"device_id"`                            // 设备ID
	FactoryNo               string `json:"factory_no,omitempty"`                 // 出厂编号
	MachineModel            string `json:"machine_model,omitempty"`              // 设备型号
	Manufacturer            string `json:"manufacturer,omitempty"`               // 制造商
	ProviderComment         string `json:"provider_comment,omitempty"`           // 运行模式
	MachineStation          string `json:"machine_station,omitempty"`            // 所属站点
	InstalledCapacity       string `json:"installed_capacity,omitempty"`         // 光伏装机容量
	SolarRatedApparentPower string `json:"solar_rated_apparent_power,omitempty"` // 光伏额定容量
	Remark                  string `json:"remark,omitempty"`                     // 备注
}

// =============================================================================
// SyncClient 扩展接口 - 用于元数据同步
// =============================================================================

// SyncClient 同步客户端接口（扩展 Client）
type SyncClient interface {
	Client

	// 同步产品（创建或更新）
	SyncProduct(ctx context.Context, product *ProductSyncRequest) (*ProductSyncResponse, error)
	// 同步设备（创建或更新）
	SyncDevice(ctx context.Context, device *DeviceSyncRequest) (*DeviceSyncResponse, error)

	// 同步机构
	SyncDept(ctx context.Context, dept *DeptSyncRequest) (*DeptSyncResponse, error)
	// 批量同步机构
	SyncDeptBatch(ctx context.Context, depts []*DeptSyncRequest) (*BatchSyncResponse, error)

	// 同步物模型
	SyncProductModel(ctx context.Context, model *ProductModelSyncRequest) (*ProductModelSyncResponse, error)
	// 批量同步物模型
	SyncProductModelBatch(ctx context.Context, models []*ProductModelSyncRequest) (*BatchSyncResponse, error)

	// 同步设备扩展信息
	SyncDeviceInfo(ctx context.Context, info *DeviceInfoSyncRequest) error

	// 重建超级表
	RebuildSuperTable(ctx context.Context, req *RebuildSuperTableRequest) (*RebuildSuperTableResponse, error)

	// 刷新缓存
	RefreshCache(ctx context.Context) (*RefreshCacheResponse, error)

	// 发布通知（通过平台 API 发布 MQTT 通知，无需本地 MQTT 连接）
	PublishNotification(ctx context.Context, notifyType string, event interface{}) error
}

// syncClient 同步客户端实现
type syncClient struct {
	*client
}

// NewSyncClient 创建同步客户端
func NewSyncClient(config *Config) SyncClient {
	baseClient := NewClient(config).(*client)
	return &syncClient{client: baseClient}
}

// SyncProduct 同步产品（创建或更新）
func (c *syncClient) SyncProduct(ctx context.Context, product *ProductSyncRequest) (*ProductSyncResponse, error) {
	product.ID = c.prefixID(product.ID)

	body := map[string]interface{}{
		"id":     product.ID,
		"name":   product.Name,
		"source": c.config.Source,
	}
	if product.NodeType != "" {
		body["node_type"] = product.NodeType
	}
	if product.Protocol != "" {
		body["protocol"] = product.Protocol
	}
	if product.Remark != "" {
		body["remark"] = product.Remark
	}

	resp, err := c.doAPIRequest(ctx, "POST", "/api/v1/sdk/product/sync", body)
	if err != nil {
		return nil, err
	}

	var result ProductSyncResponse
	if err := json.Unmarshal(resp, &result); err != nil {
		return nil, fmt.Errorf("解析响应失败: %v", err)
	}

	return &result, nil
}

// SyncDevice 同步设备（创建或更新）
func (c *syncClient) SyncDevice(ctx context.Context, device *DeviceSyncRequest) (*DeviceSyncResponse, error) {
	device.ID = c.prefixID(device.ID)
	device.ProductID = c.prefixID(device.ProductID)

	body := map[string]interface{}{
		"id":         device.ID,
		"name":       device.Name,
		"product_id": device.ProductID,
		"source":     c.config.Source,
	}
	if device.DeptID != nil {
		body["dept_id"] = *device.DeptID
	}
	if device.Location != "" {
		body["location"] = device.Location
	}
	if device.Tags != "" {
		body["tags"] = device.Tags
	}
	if device.Metadata != nil {
		body["metadata"] = device.Metadata
	}

	resp, err := c.doAPIRequest(ctx, "POST", "/api/v1/sdk/device/sync", body)
	if err != nil {
		return nil, err
	}

	var result DeviceSyncResponse
	if err := json.Unmarshal(resp, &result); err != nil {
		return nil, fmt.Errorf("解析响应失败: %v", err)
	}

	return &result, nil
}

// SyncDept 同步机构
func (c *syncClient) SyncDept(ctx context.Context, dept *DeptSyncRequest) (*DeptSyncResponse, error) {
	resp, err := c.doAPIRequest(ctx, "POST", "/api/v1/sdk/dept/sync", dept)
	if err != nil {
		return nil, err
	}

	var result DeptSyncResponse
	if err := json.Unmarshal(resp, &result); err != nil {
		return nil, fmt.Errorf("解析响应失败: %v", err)
	}

	return &result, nil
}

// SyncDeptBatch 批量同步机构
func (c *syncClient) SyncDeptBatch(ctx context.Context, depts []*DeptSyncRequest) (*BatchSyncResponse, error) {
	body := map[string]interface{}{
		"depts":  depts,
		"source": c.config.Source,
	}

	resp, err := c.doAPIRequest(ctx, "POST", "/api/v1/sdk/dept/sync-batch", body)
	if err != nil {
		return nil, err
	}

	var result BatchSyncResponse
	if err := json.Unmarshal(resp, &result); err != nil {
		return nil, fmt.Errorf("解析响应失败: %v", err)
	}

	return &result, nil
}

// SyncProductModel 同步物模型
func (c *syncClient) SyncProductModel(ctx context.Context, model *ProductModelSyncRequest) (*ProductModelSyncResponse, error) {
	// 添加产品ID前缀
	model.ProductID = c.prefixID(model.ProductID)

	body := map[string]interface{}{
		"product_id":    model.ProductID,
		"name":          model.Name,
		"code":          model.Code,
		"access_mode":   model.AccessMode,
		"function_type": model.FunctionType,
		"data_type":     model.DataType,
		"type_spec":     model.TypeSpec,
		"remark":        model.Remark,
		"source":        c.config.Source,
	}

	resp, err := c.doAPIRequest(ctx, "POST", "/api/v1/sdk/product-model/sync", body)
	if err != nil {
		return nil, err
	}

	var result ProductModelSyncResponse
	if err := json.Unmarshal(resp, &result); err != nil {
		return nil, fmt.Errorf("解析响应失败: %v", err)
	}

	return &result, nil
}

// SyncProductModelBatch 批量同步物模型
func (c *syncClient) SyncProductModelBatch(ctx context.Context, models []*ProductModelSyncRequest) (*BatchSyncResponse, error) {
	// 添加产品ID前缀
	for _, model := range models {
		model.ProductID = c.prefixID(model.ProductID)
	}

	body := map[string]interface{}{
		"models": models,
		"source": c.config.Source,
	}

	resp, err := c.doAPIRequest(ctx, "POST", "/api/v1/sdk/product-model/sync-batch", body)
	if err != nil {
		return nil, err
	}

	var result BatchSyncResponse
	if err := json.Unmarshal(resp, &result); err != nil {
		return nil, fmt.Errorf("解析响应失败: %v", err)
	}

	return &result, nil
}

// SyncDeviceInfo 同步设备扩展信息
func (c *syncClient) SyncDeviceInfo(ctx context.Context, info *DeviceInfoSyncRequest) error {
	// 添加设备ID前缀
	info.DeviceID = c.prefixID(info.DeviceID)

	body := map[string]interface{}{
		"device_id":                  info.DeviceID,
		"factory_no":                 info.FactoryNo,
		"machine_model":              info.MachineModel,
		"manufacturer":               info.Manufacturer,
		"provider_comment":           info.ProviderComment,
		"machine_station":            info.MachineStation,
		"installed_capacity":         info.InstalledCapacity,
		"solar_rated_apparent_power": info.SolarRatedApparentPower,
		"remark":                     info.Remark,
		"source":                     c.config.Source,
	}

	_, err := c.doAPIRequest(ctx, "POST", "/api/v1/sdk/device-info/sync", body)
	return err
}

// RebuildSuperTable 重建超级表
func (c *syncClient) RebuildSuperTable(ctx context.Context, req *RebuildSuperTableRequest) (*RebuildSuperTableResponse, error) {
	body := map[string]interface{}{
		"source": c.config.Source,
	}
	if len(req.ProductIDs) > 0 {
		// 添加产品ID前缀
		prefixedIDs := make([]string, len(req.ProductIDs))
		for i, id := range req.ProductIDs {
			prefixedIDs[i] = c.prefixID(id)
		}
		body["product_ids"] = prefixedIDs
	}

	resp, err := c.doAPIRequest(ctx, "POST", "/api/v1/sdk/supertable/rebuild", body)
	if err != nil {
		return nil, err
	}

	var result RebuildSuperTableResponse
	if err := json.Unmarshal(resp, &result); err != nil {
		return nil, fmt.Errorf("解析响应失败: %v", err)
	}

	return &result, nil
}

// RefreshCache 刷新缓存
func (c *syncClient) RefreshCache(ctx context.Context) (*RefreshCacheResponse, error) {
	body := map[string]interface{}{
		"source": c.config.Source,
	}

	resp, err := c.doAPIRequest(ctx, "POST", "/api/v1/sdk/cache/refresh", body)
	if err != nil {
		return nil, err
	}

	var result RefreshCacheResponse
	if err := json.Unmarshal(resp, &result); err != nil {
		return nil, fmt.Errorf("解析响应失败: %v", err)
	}

	return &result, nil
}

// PublishNotification 发布通知（通过平台 API 发布 MQTT 通知）
// notifyType: mapping, product, device, sync
func (c *syncClient) PublishNotification(ctx context.Context, notifyType string, event interface{}) error {
	body := map[string]interface{}{
		"source":      c.config.Source,
		"notify_type": notifyType,
		"payload":     event,
	}

	_, err := c.doAPIRequest(ctx, "POST", "/api/v1/sdk/notify/publish", body)
	return err
}
