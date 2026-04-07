package cron

// ModuleVersion 标识当前调度模块能力契约版本。
const ModuleVersion = "v0.1.0"

// CompatibilityNotes 描述接入方需要关注的兼容边界。
const CompatibilityNotes = "当前版本提供六段秒级 cron 表达式、本地单进程调度与重叠执行策略，不内建分布式防重"

// VersionInfo 提供稳定版本探测信息。
type VersionInfo struct {
	ModuleVersion      string
	CompatibilityNotes string
}

// GetVersionInfo 返回当前模块版本信息。
func GetVersionInfo() VersionInfo {
	return VersionInfo{
		ModuleVersion:      ModuleVersion,
		CompatibilityNotes: CompatibilityNotes,
	}
}
