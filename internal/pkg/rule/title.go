package rule

import (
	"fmt"
	"regexp"
	"strings"
)

var titleVariableRegex = regexp.MustCompile(`\{\{(.*?)\}\}`)

// TitleContext 动态渲染工单标题所需的上下文变量
type TitleContext struct {
	TicketID           int64
	TicketTitle        string // 工单已持久化或手动重命名的标题（非空时优先级高于默认规则）
	StarterDisplayName string // 实际发起人展示名称
	TemplateName       string // 所属模板名称
	TicketData         map[string]interface{}
}

// ResolveTicketTitle 解析最终展示的工单标题。
// 优先级：1) 工单已显式设置的 Title -> 2) 流程配置的 TitleTemplate 动态渲染 -> 3) 默认 "{发起人}发起的{模板名}申请"
func ResolveTicketTitle(titleTemplate string, ctx TitleContext) string {
	if strings.TrimSpace(ctx.TicketTitle) != "" {
		return ctx.TicketTitle
	}
	if strings.TrimSpace(titleTemplate) != "" {
		if rendered := RenderTitleTemplate(titleTemplate, ctx); rendered != "" {
			return rendered
		}
	}
	return GenerateTitle(ctx.StarterDisplayName, ctx.TemplateName)
}

// RenderTitleTemplate 基于变量占位符渲染自定义标题模板。
// 支持 {{starter}} / {{creator}} / {{template}} / {{ticket_id}} 以及表单字段 {{field.xxx}} 或 {{xxx}}。
func RenderTitleTemplate(tpl string, ctx TitleContext) string {
	if strings.TrimSpace(tpl) == "" {
		return ""
	}

	vars := make(map[string]string, len(ctx.TicketData)*2+4)
	for k, v := range ctx.TicketData {
		strVal := fmt.Sprintf("%v", v)
		vars[k] = strVal
		vars["field."+k] = strVal
	}
	// 系统内置保留变量优先级最高，防止表单同名字段覆盖
	vars["ticket_id"] = fmt.Sprintf("%d", ctx.TicketID)
	vars["template"] = ctx.TemplateName
	vars["creator"] = ctx.StarterDisplayName
	vars["starter"] = ctx.StarterDisplayName

	return strings.TrimSpace(titleVariableRegex.ReplaceAllStringFunc(tpl, func(match string) string {
		res := titleVariableRegex.FindStringSubmatch(match)
		if len(res) < 2 {
			return match
		}
		key := strings.TrimSpace(res[1])
		if val, ok := vars[key]; ok {
			return val
		}
		return match
	}))
}

func GenerateTitle(displayName string, templateName string) string {
	if strings.HasSuffix(templateName, "申请") {
		return fmt.Sprintf("%s发起的%s", displayName, templateName)
	}
	return fmt.Sprintf("%s发起的%s申请", displayName, templateName)
}

func GenerateCCTitle(displayName string, templateName string) string {
	if strings.HasSuffix(templateName, "申请") {
		return fmt.Sprintf("%s抄送了%s", displayName, templateName)
	}
	return fmt.Sprintf("%s抄送了%s申请", displayName, templateName)
}

func GenerateAutoTitle(displayName string, templateName string) string {
	title := GenerateTitle(displayName, templateName)
	return fmt.Sprintf("%s自动化任务结果", title)
}
