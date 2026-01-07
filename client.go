// Package iotsdk 提供 IoT 平台适配器 SDK
package iotsdk

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// Client IoT SDK 客户端接口
type Client interface {
	// 连接 MQTT Broker
	Connect(ctx context.Context) error
	// 断开连接
	Disconnect()
	// 检查是否已连接
	IsConnected() bool

	// 推送设备数据
	PushDeviceData(ctx context.Context, productID, deviceID string, data map[string]interface{}) error
	// 批量推送设备数据
	PushDeviceDataBatch(ctx context.Context, dataList []DeviceDataItem) error

	// 同步设备（创建或更新）
	SyncDevice(ctx context.Context, device *DeviceSyncRequest) (*DeviceSyncResponse, error)
	// 同步产品（创建或更新）
	SyncProduct(ctx context.Context, product *ProductSyncRequest) (*ProductSyncResponse, error)

	// 获取设备映射（deviceID -> productID）
	GetDeviceMapping(ctx context.Context, deviceIDs []string) (map[string]string, error)
	// 获取全量设备映射
	GetAllDeviceMapping(ctx context.Context) (map[string]string, error)

	// 设置事件处理器，用于接收平台推送的通知
	SetEventHandler(handler EventHandler)
	// 订阅平台通知（如果 AutoSubscribeNotify=true，Connect 时会自动调用）
	SubscribeNotifications(ctx context.Context) error
	// 发布通知（供同步服务使用）
	PublishNotification(ctx context.Context, notifyType string, event interface{}) error

	// 获取缓存的设备映射（本地缓存，需要先调用 RefreshDeviceMapping）
	GetCachedDeviceMapping() map[string]string
	// 刷新设备映射缓存
	RefreshDeviceMapping(ctx context.Context) error
}

// Config SDK 配置
type Config struct {
	// IoT 平台地址
	ServerHost string `json:"server_host"` // 如: http://localhost:8080
	// MQTT Broker 地址
	MQTTHost string `json:"mqtt_host"` // 如: tcp://localhost:1883
	// 应用凭证
	AccessKey string `json:"access_key"`
	SecretKey string `json:"secret_key"`
	// 数据来源标识
	Source string `json:"source"` // 如: abb
	// 可选配置
	ClientID       string        `json:"client_id"`       // MQTT ClientID，默认自动生成
	ConnectRetry   int           `json:"connect_retry"`   // 连接重试次数，默认 3
	RequestTimeout time.Duration `json:"request_timeout"` // HTTP 请求超时，默认 30s
	// 通知订阅配置
	AutoSubscribeNotify bool `json:"auto_subscribe_notify"` // 是否自动订阅平台通知，默认 false
	AutoRefreshMapping  bool `json:"auto_refresh_mapping"`  // 收到通知后是否自动刷新设备映射，默认 false
}

// EventHandler SDK 事件处理接口
// 实现此接口以接收平台推送的通知事件
type EventHandler interface {
	// OnMappingChanged 设备映射变更通知
	OnMappingChanged(ctx context.Context, event *MappingChangedEvent)
	// OnProductChanged 产品变更通知
	OnProductChanged(ctx context.Context, event *ProductChangedEvent)
	// OnDeviceChanged 设备变更通知
	OnDeviceChanged(ctx context.Context, event *DeviceChangedEvent)
	// OnSyncCompleted 同步完成通知
	OnSyncCompleted(ctx context.Context, event *SyncCompletedEvent)
}

// MappingChangedEvent 设备映射变更事件
type MappingChangedEvent struct {
	Source    string   `json:"source"`
	Timestamp int64    `json:"timestamp"`
	Added     []string `json:"added,omitempty"`   // 新增的设备ID
	Updated   []string `json:"updated,omitempty"` // 更新的设备ID
	Deleted   []string `json:"deleted,omitempty"` // 删除的设备ID
}

// ProductChangedEvent 产品变更事件
type ProductChangedEvent struct {
	Source    string `json:"source"`
	Timestamp int64  `json:"timestamp"`
	ProductID string `json:"product_id"`
	Action    string `json:"action"` // created, updated, deleted
}

// DeviceChangedEvent 设备变更事件
type DeviceChangedEvent struct {
	Source    string `json:"source"`
	Timestamp int64  `json:"timestamp"`
	DeviceID  string `json:"device_id"`
	ProductID string `json:"product_id"`
	Action    string `json:"action"` // created, updated, deleted
}

// SyncCompletedEvent 同步完成事件
type SyncCompletedEvent struct {
	Source       string `json:"source"`
	Timestamp    int64  `json:"timestamp"`
	ProductCount int    `json:"product_count"`
	DeviceCount  int    `json:"device_count"`
	DeptCount    int    `json:"dept_count"`
	ModelCount   int    `json:"model_count"`
	Message      string `json:"message,omitempty"`
}

// DefaultEventHandler 默认事件处理器（空实现）
// 可以嵌入此结构体，只覆盖需要的方法
type DefaultEventHandler struct{}

func (h *DefaultEventHandler) OnMappingChanged(ctx context.Context, event *MappingChangedEvent) {}
func (h *DefaultEventHandler) OnProductChanged(ctx context.Context, event *ProductChangedEvent) {}
func (h *DefaultEventHandler) OnDeviceChanged(ctx context.Context, event *DeviceChangedEvent)   {}
func (h *DefaultEventHandler) OnSyncCompleted(ctx context.Context, event *SyncCompletedEvent)   {}

// DeviceDataItem 设备数据项
type DeviceDataItem struct {
	ProductID string                 `json:"product_id"`
	DeviceID  string                 `json:"device_id"`
	Data      map[string]interface{} `json:"data"`
	Timestamp int64                  `json:"timestamp,omitempty"` // 可选，毫秒时间戳
}

// DeviceSyncRequest 设备同步请求
type DeviceSyncRequest struct {
	ID        string            `json:"id"`         // 设备ID（含前缀）
	Name      string            `json:"name"`       // 设备名称
	ProductID string            `json:"product_id"` // 产品ID
	DeptID    *uint             `json:"dept_id,omitempty"`
	Location  string            `json:"location,omitempty"`
	Tags      string            `json:"tags,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

// DeviceSyncResponse 设备同步响应
type DeviceSyncResponse struct {
	DeviceID string `json:"device_id"`
	Created  bool   `json:"created"`
	Updated  bool   `json:"updated"`
}

// ProductSyncRequest 产品同步请求
type ProductSyncRequest struct {
	ID       string `json:"id"`   // 产品ID（含前缀）
	Name     string `json:"name"` // 产品名称
	NodeType string `json:"node_type,omitempty"`
	Protocol string `json:"protocol,omitempty"`
	Remark   string `json:"remark,omitempty"`
}

// ProductSyncResponse 产品同步响应
type ProductSyncResponse struct {
	ProductID string `json:"product_id"`
	Created   bool   `json:"created"`
	Updated   bool   `json:"updated"`
}

// client SDK 客户端实现
type client struct {
	config       *Config
	mqttClient   mqtt.Client
	httpClient   *http.Client
	mu           sync.RWMutex
	connected    bool
	eventHandler EventHandler
	// 设备映射缓存
	deviceMapping map[string]string // deviceID -> productID
	mappingMu     sync.RWMutex
}

// NewClient 创建 SDK 客户端
func NewClient(config *Config) Client {
	if config.ClientID == "" {
		config.ClientID = fmt.Sprintf("iot-sdk-%s-%d", config.Source, time.Now().UnixNano())
	}
	if config.ConnectRetry == 0 {
		config.ConnectRetry = 3
	}
	if config.RequestTimeout == 0 {
		config.RequestTimeout = 30 * time.Second
	}

	return &client{
		config: config,
		httpClient: &http.Client{
			Timeout: config.RequestTimeout,
		},
		deviceMapping: make(map[string]string),
	}
}

// Connect 连接 MQTT Broker
func (c *client) Connect(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.connected {
		return nil
	}

	// 生成 MQTT 认证信息
	username, password := c.generateMQTTCredentials()

	opts := mqtt.NewClientOptions().
		AddBroker(c.config.MQTTHost).
		SetClientID(c.config.ClientID).
		SetUsername(username).
		SetPassword(password).
		SetAutoReconnect(true). // 连接成功后，断开会自动重连
		SetConnectRetry(false). // 首次连接不自动重试，让错误快速返回
		SetMaxReconnectInterval(time.Minute).
		SetCleanSession(true).
		SetKeepAlive(60 * time.Second)

	c.mqttClient = mqtt.NewClient(opts)

	// 首次连接，不重试，快速获取错误
	token := c.mqttClient.Connect()
	if !token.WaitTimeout(10 * time.Second) {
		return fmt.Errorf("MQTT 连接超时")
	}
	if token.Error() != nil {
		return fmt.Errorf("MQTT 连接失败: %v", token.Error())
	}

	c.connected = true

	// 自动订阅通知
	if c.config.AutoSubscribeNotify {
		if err := c.subscribeNotifications(ctx); err != nil {
			// 订阅失败不影响连接，只打印警告
			fmt.Printf("警告: 订阅平台通知失败: %v\n", err)
		}
	}

	return nil
}

// Disconnect 断开连接
func (c *client) Disconnect() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.mqttClient != nil && c.connected {
		c.mqttClient.Disconnect(1000)
		c.connected = false
	}
}

// IsConnected 检查是否已连接
func (c *client) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.connected && c.mqttClient != nil && c.mqttClient.IsConnected()
}

// PushDeviceData 推送设备数据
func (c *client) PushDeviceData(ctx context.Context, productID, deviceID string, data map[string]interface{}) error {
	return c.PushDeviceDataBatch(ctx, []DeviceDataItem{
		{
			ProductID: productID,
			DeviceID:  deviceID,
			Data:      data,
			Timestamp: time.Now().UnixMilli(),
		},
	})
}

// PushDeviceDataBatch 批量推送设备数据
func (c *client) PushDeviceDataBatch(ctx context.Context, dataList []DeviceDataItem) error {
	if !c.IsConnected() {
		return fmt.Errorf("MQTT 未连接")
	}

	for _, item := range dataList {
		// 构建 Hummingbird 消息格式
		message := c.buildHummingbirdMessage(item)

		// 构建 topic: /sys/{productID}/{deviceID}/thing/property/post
		topic := fmt.Sprintf("/sys/%s/%s/thing/property/post", item.ProductID, item.DeviceID)

		payload, err := json.Marshal(message)
		if err != nil {
			return fmt.Errorf("序列化消息失败: %v", err)
		}

		token := c.mqttClient.Publish(topic, 1, false, payload)
		if !token.WaitTimeout(5 * time.Second) {
			return fmt.Errorf("发布消息超时: %s", topic)
		}
		if token.Error() != nil {
			return fmt.Errorf("发布消息失败: %v", token.Error())
		}
	}

	return nil
}

// SyncDevice 同步设备
func (c *client) SyncDevice(ctx context.Context, device *DeviceSyncRequest) (*DeviceSyncResponse, error) {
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

// SyncProduct 同步产品
func (c *client) SyncProduct(ctx context.Context, product *ProductSyncRequest) (*ProductSyncResponse, error) {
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

// GetDeviceMapping 获取设备映射
func (c *client) GetDeviceMapping(ctx context.Context, deviceIDs []string) (map[string]string, error) {
	// 添加前缀
	prefixedIDs := make([]string, len(deviceIDs))
	for i, id := range deviceIDs {
		prefixedIDs[i] = c.prefixID(id)
	}

	url := fmt.Sprintf("/api/v1/sdk/device/mapping?device_ids=%s", strings.Join(prefixedIDs, ","))
	resp, err := c.doAPIRequest(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}

	var result struct {
		Mappings map[string]string `json:"mappings"`
	}
	if err := json.Unmarshal(resp, &result); err != nil {
		return nil, fmt.Errorf("解析响应失败: %v", err)
	}

	return result.Mappings, nil
}

// GetAllDeviceMapping 获取全量设备映射
func (c *client) GetAllDeviceMapping(ctx context.Context) (map[string]string, error) {
	url := fmt.Sprintf("/api/v1/sdk/device/mapping/all?source=%s", c.config.Source)
	resp, err := c.doAPIRequest(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}

	var result struct {
		Mappings map[string]string `json:"mappings"`
	}
	if err := json.Unmarshal(resp, &result); err != nil {
		return nil, fmt.Errorf("解析响应失败: %v", err)
	}

	return result.Mappings, nil
}

// generateMQTTCredentials 生成 MQTT 认证信息
func (c *client) generateMQTTCredentials() (username, password string) {
	// Username: app:{accessKey}
	username = fmt.Sprintf("app:%s", c.config.AccessKey)
	// Password: HmacSha256(clientID, secretKey)
	password = c.hmacSha256(c.config.ClientID, c.config.SecretKey)
	return
}

// generateAPISignature 生成 API 签名
func (c *client) generateAPISignature(method, path, timestamp string) string {
	// 签名内容: method + "\n" + path + "\n" + timestamp + "\n" + accessKey
	signContent := fmt.Sprintf("%s\n%s\n%s\n%s", method, path, timestamp, c.config.AccessKey)
	return c.hmacSha256(signContent, c.config.SecretKey)
}

// doAPIRequest 执行 API 请求
func (c *client) doAPIRequest(ctx context.Context, method, path string, body interface{}) ([]byte, error) {
	url := c.config.ServerHost + path
	timestamp := strconv.FormatInt(time.Now().UnixMilli(), 10)

	// 签名时只使用路径部分，不包含查询参数
	signPath := path
	if idx := strings.Index(path, "?"); idx != -1 {
		signPath = path[:idx]
	}
	signature := c.generateAPISignature(method, signPath, timestamp)

	var reqBody []byte
	var err error
	if body != nil {
		reqBody, err = json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("序列化请求体失败: %v", err)
		}
	}

	req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(string(reqBody)))
	if err != nil {
		return nil, fmt.Errorf("创建请求失败: %v", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Access-Key", c.config.AccessKey)
	req.Header.Set("X-Timestamp", timestamp)
	req.Header.Set("X-Signature", signature)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("请求失败: %v", err)
	}
	defer resp.Body.Close()

	// 使用 io.ReadAll 安全读取响应体，避免 ContentLength 为 -1 时 panic
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("读取响应失败: %v", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("API 请求失败: %d - %s", resp.StatusCode, string(respBody))
	}

	return respBody, nil
}

// buildHummingbirdMessage 构建 Hummingbird 消息格式
// 服务端期望格式: {"id": "xxx", "time": 1234567890, "data": {"key1": value1, "key2": value2}, "sys": {"ack": false}}
func (c *client) buildHummingbirdMessage(item DeviceDataItem) map[string]interface{} {
	ts := item.Timestamp
	if ts == 0 {
		ts = time.Now().UnixMilli()
	}

	return map[string]interface{}{
		"id":   fmt.Sprintf("%s_%d", item.DeviceID, ts),
		"time": ts,
		"data": item.Data, // 直接使用 data 字段，key: value 格式
		"sys": map[string]interface{}{
			"ack": false,
		},
	}
}

// prefixID 添加来源前缀
func (c *client) prefixID(id string) string {
	prefix := c.config.Source + "_"
	if strings.HasPrefix(id, prefix) {
		return id
	}
	return prefix + id
}

// hmacSha256 生成 HMAC-SHA256 签名
func (c *client) hmacSha256(data, key string) string {
	h := hmac.New(sha256.New, []byte(key))
	h.Write([]byte(data))
	return hex.EncodeToString(h.Sum(nil))
}

// SetEventHandler 设置事件处理器
func (c *client) SetEventHandler(handler EventHandler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.eventHandler = handler
}

// SubscribeNotifications 订阅平台通知（公开方法）
func (c *client) SubscribeNotifications(ctx context.Context) error {
	return c.subscribeNotifications(ctx)
}

// subscribeNotifications 订阅平台通知（内部实现）
func (c *client) subscribeNotifications(ctx context.Context) error {
	if c.config.Source == "" {
		return fmt.Errorf("未配置 Source，无法订阅通知")
	}

	if !c.IsConnected() {
		return fmt.Errorf("MQTT 未连接")
	}

	// 订阅通知主题
	// /sys/notify/{source}/mapping - 设备映射变更
	// /sys/notify/{source}/product - 产品变更
	// /sys/notify/{source}/device  - 设备变更
	// /sys/notify/{source}/sync    - 同步完成
	topics := map[string]byte{
		fmt.Sprintf("/sys/notify/%s/mapping", c.config.Source): 1,
		fmt.Sprintf("/sys/notify/%s/product", c.config.Source): 1,
		fmt.Sprintf("/sys/notify/%s/device", c.config.Source):  1,
		fmt.Sprintf("/sys/notify/%s/sync", c.config.Source):    1,
	}

	token := c.mqttClient.SubscribeMultiple(topics, c.handleNotification)
	if !token.WaitTimeout(10 * time.Second) {
		return fmt.Errorf("订阅通知超时")
	}
	if token.Error() != nil {
		return fmt.Errorf("订阅通知失败: %v", token.Error())
	}

	return nil
}

// handleNotification 处理通知消息
func (c *client) handleNotification(client mqtt.Client, msg mqtt.Message) {
	topic := msg.Topic()
	payload := msg.Payload()

	ctx := context.Background()

	// 解析主题类型: /sys/notify/{source}/{type}
	parts := strings.Split(topic, "/")
	if len(parts) < 5 {
		return
	}
	notifyType := parts[4] // mapping, product, device, sync

	switch notifyType {
	case "mapping":
		var event MappingChangedEvent
		if err := json.Unmarshal(payload, &event); err != nil {
			fmt.Printf("解析 mapping 事件失败: %v\n", err)
			return
		}
		// 自动刷新映射
		if c.config.AutoRefreshMapping {
			go func() {
				if err := c.RefreshDeviceMapping(ctx); err != nil {
					fmt.Printf("自动刷新设备映射失败: %v\n", err)
				}
			}()
		}
		// 触发回调
		c.mu.RLock()
		handler := c.eventHandler
		c.mu.RUnlock()
		if handler != nil {
			go handler.OnMappingChanged(ctx, &event)
		}

	case "product":
		var event ProductChangedEvent
		if err := json.Unmarshal(payload, &event); err != nil {
			fmt.Printf("解析 product 事件失败: %v\n", err)
			return
		}
		c.mu.RLock()
		handler := c.eventHandler
		c.mu.RUnlock()
		if handler != nil {
			go handler.OnProductChanged(ctx, &event)
		}

	case "device":
		var event DeviceChangedEvent
		if err := json.Unmarshal(payload, &event); err != nil {
			fmt.Printf("解析 device 事件失败: %v\n", err)
			return
		}
		c.mu.RLock()
		handler := c.eventHandler
		c.mu.RUnlock()
		if handler != nil {
			go handler.OnDeviceChanged(ctx, &event)
		}

	case "sync":
		var event SyncCompletedEvent
		if err := json.Unmarshal(payload, &event); err != nil {
			fmt.Printf("解析 sync 事件失败: %v\n", err)
			return
		}
		// 全量同步完成，自动刷新映射
		if c.config.AutoRefreshMapping {
			go func() {
				if err := c.RefreshDeviceMapping(ctx); err != nil {
					fmt.Printf("自动刷新设备映射失败: %v\n", err)
				}
			}()
		}
		c.mu.RLock()
		handler := c.eventHandler
		c.mu.RUnlock()
		if handler != nil {
			go handler.OnSyncCompleted(ctx, &event)
		}
	}
}

// PublishNotification 发布通知（供同步服务使用）
func (c *client) PublishNotification(ctx context.Context, notifyType string, event interface{}) error {
	if !c.IsConnected() {
		return fmt.Errorf("MQTT 未连接")
	}

	if c.config.Source == "" {
		return fmt.Errorf("未配置 Source")
	}

	topic := fmt.Sprintf("/sys/notify/%s/%s", c.config.Source, notifyType)

	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("序列化事件失败: %v", err)
	}

	token := c.mqttClient.Publish(topic, 1, false, payload)
	if !token.WaitTimeout(5 * time.Second) {
		return fmt.Errorf("发布通知超时: %s", topic)
	}
	if token.Error() != nil {
		return fmt.Errorf("发布通知失败: %v", token.Error())
	}

	return nil
}

// GetCachedDeviceMapping 获取缓存的设备映射
func (c *client) GetCachedDeviceMapping() map[string]string {
	c.mappingMu.RLock()
	defer c.mappingMu.RUnlock()

	// 返回副本，避免外部修改
	result := make(map[string]string, len(c.deviceMapping))
	for k, v := range c.deviceMapping {
		result[k] = v
	}
	return result
}

// RefreshDeviceMapping 刷新设备映射缓存
func (c *client) RefreshDeviceMapping(ctx context.Context) error {
	mapping, err := c.GetAllDeviceMapping(ctx)
	if err != nil {
		return err
	}

	c.mappingMu.Lock()
	c.deviceMapping = mapping
	c.mappingMu.Unlock()

	return nil
}
