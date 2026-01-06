# IoT Platform SDK

IoT 平台适配器开发 SDK，用于第三方平台数据同步。

## 安装

```bash
go get github.com/lshe-iot/iot-platform-sdk
```

## 快速开始

```go
package main

import (
    "context"
    "log"
    
    iotsdk "github.com/lshe-iot/iot-platform-sdk"
)

func main() {
    // 创建客户端
    client := iotsdk.NewClient(&iotsdk.Config{
        ServerHost: "http://localhost:8080",
        MQTTHost:   "tcp://localhost:1883",
        AccessKey:  "your-access-key",
        SecretKey:  "your-secret-key",
        Source:     "abb", // 数据来源标识
    })
    
    ctx := context.Background()
    
    // 连接 MQTT
    if err := client.Connect(ctx); err != nil {
        log.Fatal("连接失败:", err)
    }
    defer client.Disconnect()
    
    // 同步产品
    productResp, err := client.SyncProduct(ctx, &iotsdk.ProductSyncRequest{
        ID:   "smart_meter",
        Name: "智能电表",
    })
    if err != nil {
        log.Fatal("同步产品失败:", err)
    }
    log.Printf("产品同步: %+v\n", productResp)
    
    // 同步设备
    deviceResp, err := client.SyncDevice(ctx, &iotsdk.DeviceSyncRequest{
        ID:        "device001",
        Name:      "电表001",
        ProductID: "smart_meter",
    })
    if err != nil {
        log.Fatal("同步设备失败:", err)
    }
    log.Printf("设备同步: %+v\n", deviceResp)
    
    // 推送设备数据
    err = client.PushDeviceData(ctx, "abb_smart_meter", "abb_device001", map[string]interface{}{
        "voltage":     220.5,
        "current":     10.2,
        "power":       2249.1,
        "energy":      12345.67,
        "temperature": 35.2,
    })
    if err != nil {
        log.Fatal("推送数据失败:", err)
    }
    log.Println("数据推送成功")
}
```

## 功能说明

### 1. MQTT 数据推送

SDK 使用 MQTT 协议推送设备数据到 IoT 平台，支持 Hummingbird 消息格式。

**认证方式：**
- Username: `app:{accessKey}`
- Password: `HmacSha256(clientID, secretKey)`

**Topic 格式：**
- `/sys/{productID}/{deviceID}/thing/property/post`

### 2. HTTP API 调用

SDK 提供 HTTP API 用于元数据同步（设备、产品）。

**认证方式：**
- Header `X-Access-Key`: AccessKey
- Header `X-Timestamp`: 毫秒时间戳
- Header `X-Signature`: HmacSha256(method + "\n" + path + "\n" + timestamp + "\n" + accessKey, secretKey)

### 3. 设备/产品 ID 前缀

SDK 会自动为设备和产品 ID 添加 `{source}_` 前缀，确保不同平台的数据隔离。

例如，配置 `Source: "abb"` 后：
- 设备 ID `device001` → `abb_device001`
- 产品 ID `smart_meter` → `abb_smart_meter`

## API 参考

### Client 接口

```go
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
```

### Config 配置

```go
type Config struct {
    ServerHost     string        // IoT 平台地址，如: http://localhost:8080
    MQTTHost       string        // MQTT Broker 地址，如: tcp://localhost:1883
    AccessKey      string        // 应用凭证 AccessKey
    SecretKey      string        // 应用凭证 SecretKey
    Source         string        // 数据来源标识，如: abb
    ClientID       string        // MQTT ClientID，默认自动生成
    ConnectRetry   int           // 连接重试次数，默认 3
    RequestTimeout time.Duration // HTTP 请求超时，默认 30s
}
```

## 获取应用凭证

1. 登录 IoT 平台管理后台
2. 进入 **系统管理 > 应用凭证**
3. 点击 **添加** 创建新凭证
4. 选择绑定的角色（决定数据权限范围）
5. 保存后获取 AccessKey 和 SecretKey

> ⚠️ SecretKey 仅在创建或刷新时显示一次，请妥善保存！

## License

MIT

