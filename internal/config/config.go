package config

import (
	"github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"
)

type Config struct {
	EnvMode  string `env:"ENV_MODE" envDefault:"production"`
	LogLevel string `env:"LOG_LEVEL" envDefault:"info"`
	Host     string `env:"HOST"`
	Port     int    `env:"PORT" envDefault:"8080"`
	DataDir  string `env:"DATA_DIR" envDefault:"./data"`
}

func Load(filename string) (*Config, error) {
	_ = godotenv.Load(filename)

	cfg, err := env.ParseAs[Config]()
	if err != nil {
		return nil, err
	}

	return &cfg, nil
}
