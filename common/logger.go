package common

import "log"

func LogInfo(format string, args ...any)  { log.Printf("[INFO] "+format, args...) }
func LogError(format string, args ...any) { log.Printf("[ERROR] "+format, args...) }
func LogWarn(format string, args ...any)  { log.Printf("[WARN] "+format, args...) }
func LogDebug(format string, args ...any) { log.Printf("[DEBUG] "+format, args...) }
