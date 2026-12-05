package config

import (
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"
)

type Config struct {
	EnvMode  string `env:"ENV_MODE" envDefault:"production"`
	LogLevel string `env:"LOG_LEVEL" envDefault:"info"`
	Host     string `env:"HOST"`
	Port     int    `env:"PORT" envDefault:"8080"`
	DataDir  string `env:"DATA_DIR" envDefault:"./data"`

	Workers      int           `env:"WORKERS" envDefault:"4"`
	QueueSize    int           `env:"QUEUE_SIZE" envDefault:"100"`
	JobTimeout   time.Duration `env:"JOB_TIMEOUT" envDefault:"1h"`
	MaxLogBytes  int64         `env:"MAX_LOG_BYTES" envDefault:"1048576"`
	LogRetention int           `env:"LOG_RETENTION" envDefault:"50"`
}

func Load(filename string) (*Config, error) {
	_ = godotenv.Load(filename)

	cfg, err := env.ParseAs[Config]()
	if err != nil {
		return nil, err
	}

	return &cfg, nil
}
