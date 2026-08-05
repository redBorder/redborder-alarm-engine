package logger

import (
	"log"
	"strings"
)

type Level int

const (
	LevelDebug Level = iota // 0
	LevelInfo               // 1
	LevelWarn               // 2
	LevelError              // 3
)

var currentLevel Level = LevelInfo

func init() {
	log.SetFlags(log.Ldate | log.Ltime)
}

func ParseLevel(lvl string) Level {
	switch strings.ToLower(strings.TrimSpace(lvl)) {
	case "debug":
		return LevelDebug
	case "info":
		return LevelInfo
	case "warn", "warning":
		return LevelWarn
	case "error":
		return LevelError
	default:
		return LevelInfo
	}
}

func SetLevel(l Level) {
	currentLevel = l
}

func GetLevel() Level {
	return currentLevel
}

func String(l Level) string {
	switch l {
	case LevelDebug:
		return "DEBUG"
	case LevelInfo:
		return "INFO"
	case LevelWarn:
		return "WARN"
	case LevelError:
		return "ERROR"
	default:
		return "INFO"
	}
}

func Debug(format string, v ...interface{}) {
	if currentLevel <= LevelDebug {
		log.Printf(format, v...)
	}
}

func Info(format string, v ...interface{}) {
	if currentLevel <= LevelInfo {
		log.Printf(format, v...)
	}
}

func Warn(format string, v ...interface{}) {
	if currentLevel <= LevelWarn {
		log.Printf(format, v...)
	}
}

func Error(format string, v ...interface{}) {
	if currentLevel <= LevelError {
		log.Printf(format, v...)
	}
}
