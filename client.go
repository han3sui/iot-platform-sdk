// Package iotsdk 提供 IoT 平台适配器 SDK
package iotsdk

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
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
}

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
	config     *Config
	mqttClient mqtt.Client
	httpClient *http.Client
	mu         sync.RWMutex
	connected  bool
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
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(5 * time.Second).
		SetMaxReconnectInterval(time.Minute).
		SetCleanSession(true).
		SetKeepAlive(60 * time.Second)

	c.mqttClient = mqtt.NewClient(opts)

	// 连接
	var lastErr error
	for i := 0; i < c.config.ConnectRetry; i++ {
		token := c.mqttClient.Connect()
		if token.WaitTimeout(10*time.Second) && token.Error() == nil {
			c.connected = true
			return nil
		}
		lastErr = token.Error()
		time.Sleep(time.Second * time.Duration(i+1))
	}

	return fmt.Errorf("MQTT 连接失败: %v", lastErr)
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

	var respBody []byte
	respBody = make([]byte, resp.ContentLength)
	if resp.ContentLength > 0 {
		_, err = resp.Body.Read(respBody)
	} else {
		// 读取全部响应
		buf := make([]byte, 4096)
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				respBody = append(respBody, buf[:n]...)
			}
			if readErr != nil {
				break
			}
		}
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("API 请求失败: %d - %s", resp.StatusCode, string(respBody))
	}

	return respBody, nil
}

// buildHummingbirdMessage 构建 Hummingbird 消息格式
func (c *client) buildHummingbirdMessage(item DeviceDataItem) map[string]interface{} {
	ts := item.Timestamp
	if ts == 0 {
		ts = time.Now().UnixMilli()
	}

	// 构建 params
	params := make(map[string]interface{})
	for key, value := range item.Data {
		params[key] = map[string]interface{}{
			"value": value,
			"time":  ts,
		}
	}

	return map[string]interface{}{
		"id":      fmt.Sprintf("%d", ts),
		"version": "1.0",
		"method":  "thing.property.post",
		"params":  params,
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
