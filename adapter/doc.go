// Package adapter 提供事件库与 go-micro 的可选适配，负责上下文、生命周期、日志和遥测接线。
// 业务组合根按需导入本包；核心事件包不依赖本包，go-micro 不反向依赖事件库。
package adapter
