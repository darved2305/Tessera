package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/darved2305/Tessera/internal/access"
)

const tokenVariable = "TESSERA_TOKEN"

func stateDirectory(configured string) (string, error) {
	if configured != "" {
		return configured, nil
	}
	directory, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("find configuration directory: %w", err)
	}
	return filepath.Join(directory, "tessera"), nil
}

func coordinatorDirectory(configured string) (string, error) {
	if configured != "" {
		return configured, nil
	}
	directory, err := stateDirectory("")
	if err != nil {
		return "", err
	}
	return filepath.Join(directory, "coordinator"), nil
}

func findToken(path, localName string) (access.Token, error) {
	if path != "" {
		return access.ReadTokenFile(path)
	}
	if text := os.Getenv(tokenVariable); text != "" {
		token, err := access.ParseToken(text)
		if err != nil {
			return access.Token{}, fmt.Errorf("read %s: %w", tokenVariable, err)
		}
		return token, nil
	}
	directory, err := coordinatorDirectory("")
	if err != nil {
		return access.Token{}, err
	}
	token, err := access.ReadTokenFile(filepath.Join(directory, localName))
	if errors.Is(err, fs.ErrNotExist) {
		return access.Token{}, fmt.Errorf("a token is required, copy %s from the coordinator and pass --token-file or set %s", localName, tokenVariable)
	}
	return token, err
}
