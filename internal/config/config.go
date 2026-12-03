package config

import (
	"fmt"

	"github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"
)

type Config struct {
	EnvMode string `env:"ENV_MODE" envDefault:"production"`
	Port    int    `env:"PORT" envDefault:"8080"`
}

func Load(filename string) *Config {
	_ = godotenv.Load(filename)

	cfg, err := env.ParseAs[Config]()
	if err != nil {
		panic(fmt.Sprintf("config: %v", err))
	}

	return &cfg
}
