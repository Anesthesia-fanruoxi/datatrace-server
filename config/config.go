package config

import (
	"fmt"

	"github.com/spf13/viper"
)

// Config 全局配置结构
type Config struct {
	VMURL    string         `mapstructure:"vm_url"`
	VLogs    string         `mapstructure:"vlogs"`
	Kafka    KafkaConfig    `mapstructure:"kafka"`
	Database DatabaseConfig `mapstructure:"database"`
	Server   ServerConfig   `mapstructure:"server"`
	Security SecurityConfig `mapstructure:"security"`
	Logging  LoggingConfig  `mapstructure:"logging"`
}

// KafkaConfig 可选增量消息存储配置（brokers 为空则降级为直连 Binlog）
type KafkaConfig struct {
	InsertWorkers      int      `mapstructure:"insert_workers"`
	ParallelTarget     string   `mapstructure:"parallel_target"`
	StrictTransactions bool     `mapstructure:"strict_transactions"`
	Brokers            []string `mapstructure:"brokers"`
	TopicPrefix        string   `mapstructure:"topic_prefix"`
	RetentionHrs       int      `mapstructure:"retention_hours"`
}

// LoggingConfig 日志配置
type LoggingConfig struct {
	Level     string `mapstructure:"level"`
	Console   bool   `mapstructure:"console"`
	QueueSize int    `mapstructure:"queue_size"`
}

type DatabaseConfig struct {
	Host         string `mapstructure:"host"`
	Port         int    `mapstructure:"port"`
	Username     string `mapstructure:"username"`
	Password     string `mapstructure:"password"`
	Database     string `mapstructure:"database"`
	MaxOpenConns int    `mapstructure:"max_open_conns"`
	MaxIdleConns int    `mapstructure:"max_idle_conns"`
}

// ServerConfig 服务器配置
type ServerConfig struct {
	Host string `mapstructure:"host"`
	Port int    `mapstructure:"port"`
	Mode string `mapstructure:"mode"`
}

// SecurityConfig 安全配置
type SecurityConfig struct {
	EncryptionKey string `mapstructure:"encryption_key"`
}

// LoadConfig 加载配置文件，返回配置对象
func LoadConfig(configPath string) (*Config, error) {
	viper.SetConfigFile(configPath)
	viper.SetConfigType("yaml")

	if err := viper.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("读取配置文件失败: %w", err)
	}

	var cfg Config
	if err := viper.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("解析配置文件失败: %w", err)
	}

	if err := validateConfig(&cfg); err != nil {
		return nil, fmt.Errorf("配置验证失败: %w", err)
	}

	return &cfg, nil
}

// validateConfig 验证配置
func validateConfig(cfg *Config) error {
	if cfg.Database.Host == "" {
		return fmt.Errorf("数据库主机地址不能为空")
	}
	if cfg.Database.Port == 0 {
		return fmt.Errorf("数据库端口不能为空")
	}
	if cfg.Database.Username == "" {
		return fmt.Errorf("数据库用户名不能为空")
	}
	if cfg.Database.Database == "" {
		return fmt.Errorf("数据库名称不能为空")
	}
	if len(cfg.Security.EncryptionKey) != 32 {
		return fmt.Errorf("加密密钥必须是32字节")
	}
	return nil
}

// GetDSN 获取数据库连接字符串
func (c *DatabaseConfig) GetDSN() string {
	return fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local",
		c.Username,
		c.Password,
		c.Host,
		c.Port,
		c.Database,
	)
}
