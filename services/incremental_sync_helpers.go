package services

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"github.com/go-mysql-org/go-mysql/canal"
	driver "github.com/go-sql-driver/mysql"
	"log"
	"log/slog"
	"regexp"
)

func canalConfig(dsn string, m *ConsumerMapper) (*canal.Config, error) {
	cfg, err := driver.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	if cfg.Net != "tcp" {
		return nil, fmt.Errorf("增量复制要求 TCP 连接")
	}
	var seed [4]byte
	if _, err := rand.Read(seed[:]); err != nil {
		return nil, err
	}
	// Backpressure should reach MySQL before a slow target builds a large local backlog.
	c := &canal.Config{EventCacheCount: 128, Addr: cfg.Addr, User: cfg.User, Password: cfg.Passwd, Flavor: "mysql", ServerID: binary.BigEndian.Uint32(seed[:]) | 1, DisableRetrySync: true, UseDecimal: true}
	// Discard driver attributes which can include DSNs, SQL and raw row values.
	c.Logger = slog.New(slog.NewTextHandler(log.Writer(), &slog.HandlerOptions{ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
		switch a.Key {
		case slog.LevelKey, slog.MessageKey:
			return a
		}
		return slog.Attr{}
	}}))
	for key := range m.routes {
		c.IncludeTableRegex = append(c.IncludeTableRegex, "^"+regexp.QuoteMeta(key)+"$")
	}
	return c, nil
}
