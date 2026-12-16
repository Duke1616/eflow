package domain

import (
	"fmt"
	"regexp"

	"github.com/xen0n/go-workwx"
)

// CreateType 模板创建/来源类型定义
type CreateType uint8

// ToUint8 转换类型为基本 uint8 表达
func (s CreateType) ToUint8() uint8 {
	return uint8(s)
}

const (
	// SystemCreate 系统创建的模板
	SystemCreate CreateType = 1
	// WechatCreate 企业微信同步或创建的模板
	WechatCreate CreateType = 2
)

// ManualSubmitMode 控制 EFlow 的人工新建入口。
type ManualSubmitMode string

const (
	MANUAL_SUBMIT_CATALOG  ManualSubmitMode = "catalog"
	MANUAL_SUBMIT_DISABLED ManualSubmitMode = "disabled"
)

func (m ManualSubmitMode) AllowsManualSubmit() bool {
	return m == "" || m == MANUAL_SUBMIT_CATALOG
}

// Rule 单个工单控件的动态校验规则
type Rule map[string]interface{}

// TemplateOptions 工单模板附加选项参数
type TemplateOptions map[string]interface{}

// ScheduleOverride 描述当前模板为某个流程节点提供的调度策略覆盖。
type ScheduleOverride struct {
	Type      string `json:"type"`
	Field     string `json:"field"`
	TimeField string `json:"time_field,omitempty"`
	Unit      string `json:"unit,omitempty"`
}

// ScheduleOverrides 按流程节点 ID 保存当前模板的调度覆盖。
type ScheduleOverrides map[string]ScheduleOverride

// templateKeyPattern 模板寻址键的合法形态。
// 强制小写字母起头且至少两位，是为了让 key 在日志、配置与请求体里绝不会与自增 ID 混淆，
// 同时规避 MySQL 大小写不敏感排序规则导致 `ECS` 与 `ecs` 撞唯一索引的隐患。
var templateKeyPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{1,63}$`)

// ValidateTemplateKey 校验模板业务寻址键格式。
// 空串代表该模板未启用 key 寻址（存量模板即为此态），由调用方按“不参与寻址”处理，故不视为错误。
func ValidateTemplateKey(key string) error {
	if key == "" {
		return nil
	}
	if !templateKeyPattern.MatchString(key) {
		return fmt.Errorf("模板 key %q 非法：需以小写字母开头，仅含小写字母、数字、下划线与短横线，总长度 2-64 位", key)
	}
	return nil
}

// Template 工单页面表单渲染与控件模板领域模型
type Template struct {
	Id                 int64  // 模板主键 ID
	Key                string // 租户内唯一的业务寻址键，供外部系统集成以稳定标识替代自增 ID
	Name               string // 模板名称
	WorkflowId         int64  // 关联的工作流流程定义 ID
	GroupId            int64  // 关联的分组 ID
	Icon               string // 模板图标 (SVG 或是 URL)
	ManualSubmitMode   ManualSubmitMode
	CreateType         CreateType                // 模板创建来源
	UniqueHash         string                    // 用以排重的唯一性哈希
	ExternalTemplateId string                    // 外部关联模板 ID (如企微 OA 模板 ID)
	WechatOAControls   workwx.OATemplateControls // 企业微信 OA 模板控制属性字段映射
	Rules              []Rule                    // 前端页面的控件校验和渲染规则属性
	Options            TemplateOptions           // 额外的模板选项配置数据
	ScheduleOverrides  ScheduleOverrides         // 当前模板按流程节点配置的调度覆盖
	Desc               string                    // 模板详细说明
}

// TemplateGroup 工单模板所属分类分组模型
type TemplateGroup struct {
	Id   int64  // 分组 ID
	Name string // 分组名称（如：CMDB管理类、权限申请类）
	Icon string // 分组图标样式
}

// TemplateGroupSummary 模板分组摘要，用于管理页按分组懒加载模板列表
type TemplateGroupSummary struct {
	Id    int64  // 分组 ID
	Name  string // 分组名称
	Icon  string // 分组图标样式
	Total int64  // 分组下模板数量
}

// WechatInfo 用于企业微信与本地进行模板绑定和信息交互的承载对象
type WechatInfo struct {
	TemplateId   string // 微信模板唯一 ID
	TemplateName string // 微信模板标题名称
	SpNo         string // 审批申请单号
}
