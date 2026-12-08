package example

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/Duke1616/eflow/pkg/sdk"
)

// SubmitTicket 展示以模板寻址键提交工单：
// 无需关心模板自增 ID，表单数据直接传普通 map，且无需直接引入任何 proto 生成包。
func SubmitTicket(client sdk.IClient) {
	ctx := sdk.WithTenant(context.Background(), 7)

	res, err := client.Submit(ctx, sdk.SubmitInput{
		Template: sdk.ByTemplateKey("ecs-apply"),
		Key:      "cmdb:host:1",
		BizID:    100,
		CreateBy: "zhangsan",
		// 告警自动转单：ProvideAlert 且 Key、BizID 都填，平台侧才会做防重合并
		Provide: sdk.ProvideAlert,
		Data: map[string]any{
			"host_name": "web-01",
			"cpu":       4,
		},
		Notification: &sdk.Notification{
			TemplateID: 66,
			Channel:    sdk.ChannelLarkCard,
			Params:     map[string]any{"alert_level": "P1"},
		},
	})
	if err != nil {
		if sdk.IsRetryable(err) {
			log.Printf("eflow 暂不可用，稍后重试: %v", err)
			return
		}
		log.Fatal(err)
	}

	fmt.Printf("工单 %d 已提交，状态 %s，流程实例 %s\n", res.ID, res.Status, res.ProcessInstanceKey)
}

// InspectAndPoll 展示按工单 ID 或业务键轮询流转状态，直到进入不可逆终态。
func InspectAndPoll(ctx context.Context, client sdk.IClient, ticketID int64) {
	ctx = sdk.WithTenant(ctx, 7)

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		// 也支持通过外部业务主键组合查询：sdk.ByBizKey(100, "cmdb:host:1")
		ticket, err := client.Inspect(ctx, sdk.ByTicketID(ticketID))
		switch {
		case errors.Is(err, sdk.ErrTicketNotFound):
			log.Print("工单不存在或不属于当前租户")
			return
		case err != nil && sdk.IsRetryable(err):
			continue // 链路抖动，下一轮再试
		case err != nil:
			log.Fatal(err)
		}

		if ticket.IsTerminal() {
			fmt.Printf("工单已结束，最终状态 %s\n", ticket.Status)
			return
		}

		for _, step := range ticket.PendingSteps {
			fmt.Printf("等待 %s(%s) 处理 %s\n", step.ApproverName, step.Approver, step.NodeName)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
