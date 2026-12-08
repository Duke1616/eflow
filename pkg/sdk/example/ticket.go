package example

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/Duke1616/eflow/pkg/sdk"
)

// SubmitTicket 使用模板键建单。客户端创建时须通过 WithEIAMService 或 WithBizID 设置业务来源。
func SubmitTicket(client sdk.IClient) {
	ctx := sdk.WithTenant(context.Background(), 7)

	res, err := client.Submit(ctx, sdk.SubmitInput{
		Template: sdk.ByTemplateKey("ecs-apply"),
		Key:      "cmdb:host:1",
		CreateBy: "zhangsan",
		// 告警按客户端业务来源和单号合并活跃工单。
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
		// 已知业务单号时，也可以用 sdk.ByKey("cmdb:host:1") 查询。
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
