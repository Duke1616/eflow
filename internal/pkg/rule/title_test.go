package rule

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestResolveTicketTitle(t *testing.T) {
	testCases := []struct {
		name          string
		titleTemplate string
		ctx           TitleContext
		want          string
	}{
		{
			name:          "工单显式标题优先级最高",
			titleTemplate: "{{starter}}发起的{{app}}申请",
			ctx: TitleContext{
				TicketID:           1001,
				TicketTitle:        "紧急变更：生产库扩容",
				StarterDisplayName: "张三",
				TemplateName:       "容器执行权限",
				TicketData:         map[string]interface{}{"app": "order-svc"},
			},
			want: "紧急变更：生产库扩容",
		},
		{
			name:          "按自定义标题模板渲染内置变量与表单字段",
			titleTemplate: "[#{{ticket_id}}] {{starter}} 申请发布 {{field.app}} ({{env}})",
			ctx: TitleContext{
				TicketID:           2048,
				StarterDisplayName: "李四",
				TemplateName:       "服务发布",
				TicketData: map[string]interface{}{
					"app": "gateway",
					"env": "prod",
				},
			},
			want: "[#2048] 李四 申请发布 gateway (prod)",
		},
		{
			name:          "系统保留变量禁止被同名表单字段覆盖",
			titleTemplate: "{{starter}}发起的{{template}}",
			ctx: TitleContext{
				StarterDisplayName: "王五",
				TemplateName:       "入网准入",
				TicketData: map[string]interface{}{
					"starter":  "恶意覆盖",
					"template": "假模板",
				},
			},
			want: "王五发起的入网准入",
		},
		{
			name: "无显式标题与模板时降级默认规则",
			ctx: TitleContext{
				StarterDisplayName: "栾凯朝",
				TemplateName:       "容器执行权限",
			},
			want: "栾凯朝发起的容器执行权限申请",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := ResolveTicketTitle(tc.titleTemplate, tc.ctx)
			assert.Equal(t, tc.want, got)
		})
	}
}
