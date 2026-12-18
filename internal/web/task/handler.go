package task

import (
	"errors"
	"fmt"
	"strings"

	etaskclient "github.com/Duke1616/eflow/internal/client/etask"
	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/errs"
	taskSvc "github.com/Duke1616/eflow/internal/service/task"
	"github.com/Duke1616/eflow/pkg/contract/model"
	"github.com/Duke1616/eflow/pkg/contract/permission"
	"github.com/Duke1616/eiam/pkg/web/capability"
	etaskperm "github.com/Duke1616/etask/pkg/contract/permission"
	"github.com/ecodeclub/ginx"
	"github.com/samber/lo"
)

const (
	defaultPageSize = 20
	maxPageSize     = 100
	maxLogPageSize  = 1000
)

// Handler 提供流程自动化任务和执行尝试查询接口。
type Handler struct {
	capability.IRegistry
	svc taskSvc.Service
}

// NewHandler 创建自动化任务 HTTP Handler。
func NewHandler(svc taskSvc.Service) *Handler {
	return &Handler{svc: svc,
		IRegistry: capability.NewRegistry("ticket", "task", "工单中心/自动化任务")}
}

// PrivateRoutes 注册自动化任务私有接口。
func (h *Handler) PrivateRoutes(server *capability.PrivateGroup) {
	group := server.Group("/api/task")
	group.POST("/list", group.Define("自动化任务列表", "view"), ginx.B[ListTaskReq](h.ListTask))

	listByTicket := group.For(model.Manager).Define("关联自动化任务", "view_tasks").
		Group("工单中心/工单详情")
	group.POST("/list/by_ticket_id", listByTicket, ginx.B[ListTaskByTicketIDReq](h.ListTaskByTicketID))
	group.POST("/list/by_instance_id", listByTicket, ginx.B[ListTaskByTicketIDReq](h.ListTaskByTicketID))

	group.POST("/retry", group.Define("重试自动化任务", "retry"), ginx.B[RetryReq](h.Retry))

	group.POST("/terminate", group.Define("强制终止自动化任务", "terminate"), ginx.B[TerminateReq](h.Terminate))

	group.POST("/attempt/list", group.Define("执行尝试列表", "view_attempts").
		Needs(permission.Task.Logs, etaskperm.Manager.Logs), ginx.B[ListAttemptsReq](h.ListAttempts))

	group.POST("/attempt/logs", group.Define("执行尝试日志", "logs").
		NoSync(), ginx.B[LogsReq](h.Logs))

	group.POST("/attempt/input", group.Define("执行输入快照", "execution_input").
		Needs(permission.Task.ViewAttempts, etaskperm.Manager.ExecutionParameters), ginx.B[AttemptInputReq](h.AttemptInput))
}
func (h *Handler) ListTask(ctx *ginx.Context, req ListTaskReq) (ginx.Result, error) {
	if err := normalizePage(&req.Page); err != nil {
		return invalidParameterResult(err), nil
	}
	tasks, total, err := h.svc.ListTask(ctx, req.Offset, req.Limit)
	if err != nil {
		return systemErrorResult, err
	}
	return ginx.Result{Msg: "success", Data: RetrieveTasks{Total: total, Tasks: mapTasks(tasks)}}, nil
}

func (h *Handler) ListTaskByTicketID(ctx *ginx.Context,
	req ListTaskByTicketIDReq) (ginx.Result, error) {
	if req.TicketID <= 0 {
		return invalidParameterResult(fmt.Errorf("工单 ID 不能为空")), nil
	}
	if err := normalizePage(&req.Page); err != nil {
		return invalidParameterResult(err), nil
	}
	tasks, total, err := h.svc.ListTaskByTicketID(ctx, req.Offset, req.Limit, req.TicketID)
	if err != nil {
		return systemErrorResult, err
	}
	return ginx.Result{Msg: "success", Data: RetrieveTasks{Total: total, Tasks: mapTasks(tasks)}}, nil
}

func (h *Handler) Retry(ctx *ginx.Context, req RetryReq) (ginx.Result, error) {
	if req.ID <= 0 {
		return invalidParameterResult(fmt.Errorf("自动化任务 ID 非法")), nil
	}
	if err := h.svc.RetryTask(ctx, req.ID); err != nil {
		return handleTaskError(err)
	}
	return ginx.Result{Msg: "success"}, nil
}

func (h *Handler) Terminate(ctx *ginx.Context, req TerminateReq) (ginx.Result, error) {
	req.Reason = strings.TrimSpace(req.Reason)
	if req.ID <= 0 || req.Reason == "" || len([]rune(req.Reason)) > 500 {
		return invalidParameterResult(fmt.Errorf("自动化任务 ID 非法或终止原因为空/超过 500 字")), nil
	}
	if err := h.svc.TerminateTask(ctx, req.ID, req.Reason); err != nil {
		return handleTaskError(err)
	}
	return ginx.Result{Msg: "success"}, nil
}

// handleTaskError 统一映射自动化任务运维中的领域业务错误
func handleTaskError(err error) (ginx.Result, error) {
	if err == nil {
		return ginx.Result{}, nil
	}
	if bizErr, ok := errors.AsType[*errs.Error](err); ok {
		return ginx.Result{Code: int(bizErr.Code), Msg: bizErr.Message}, nil
	}
	return systemErrorResult, err
}

func (h *Handler) ListAttempts(ctx *ginx.Context, req ListAttemptsReq) (ginx.Result, error) {
	if req.TaskID <= 0 {
		return invalidParameterResult(fmt.Errorf("自动化任务 ID 非法")), nil
	}
	attempts, err := h.svc.ListAttempts(ctx, req.TaskID)
	if err != nil {
		return systemErrorResult, err
	}
	result := lo.Map(attempts, func(attempt domain.TaskAttempt, _ int) Attempt {
		return toAttemptVO(attempt)
	})
	return ginx.Result{Msg: "success", Data: ListAttemptsResp{Attempts: result}}, nil
}

func (h *Handler) AttemptInput(ctx *ginx.Context, req AttemptInputReq) (ginx.Result, error) {
	if req.TaskID <= 0 || req.AttemptID <= 0 {
		return invalidParameterResult(fmt.Errorf("执行尝试查询参数非法")), nil
	}
	snapshot, err := h.svc.AttemptInput(ctx, req.TaskID, req.AttemptID)
	if err != nil {
		return handleTaskError(err)
	}
	return ginx.Result{Msg: "success", Data: AttemptInputResp{Input: snapshot}}, nil
}

func (h *Handler) Logs(ctx *ginx.Context, req LogsReq) (ginx.Result, error) {
	if req.AttemptID <= 0 || req.MinID < 0 {
		return invalidParameterResult(fmt.Errorf("执行尝试日志查询参数非法")), nil
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > maxLogPageSize {
		limit = maxLogPageSize
	}
	logs, maxID, err := h.svc.Logs(ctx, req.AttemptID, req.MinID, limit)
	if err != nil {
		return systemErrorResult, err
	}
	result := lo.Map(logs, func(log etaskclient.ExecutionLog, _ int) ExecutionLog {
		return ExecutionLog{ID: log.ID, Time: log.Time, Content: log.Content}
	})
	return ginx.Result{Msg: "success", Data: LogsResp{Logs: result, MaxID: maxID}}, nil
}

func normalizePage(page *Page) error {
	if page.Offset < 0 {
		return fmt.Errorf("分页偏移量不能小于 0")
	}
	if page.Limit <= 0 {
		page.Limit = defaultPageSize
	}
	if page.Limit > maxPageSize {
		page.Limit = maxPageSize
	}
	return nil
}

func mapTasks(tasks []domain.Task) []Task {
	return lo.Map(tasks, func(task domain.Task, _ int) Task {
		return Task{
			ID: task.ID, TicketID: task.TicketID,
			ProcessInstanceID: task.InstanceID.Int64(),
			NodeID:            task.NodeID, NodeName: task.NodeName, ProcessVersion: task.ProcessVersion,
			Status:              task.Status.ToUint8(),
			Phase:               string(task.Status.ToPhase()),
			ScheduledAt:         task.ScheduledAt,
			OriginalScheduledAt: task.ScheduledAt,
			CompensationNodeID:  task.CompensationNodeID,
			IsCompensation:      task.ExecutionKind == domain.TaskExecutionCompensation,
			CurrentAttemptID:    task.CurrentAttemptID, AdvancedAt: task.AdvancedAt,
			CancelledAt: 0, LastError: task.LastError,
			CTime: task.CTime, UTime: task.UTime,
		}
	})
}

func toAttemptVO(attempt domain.TaskAttempt) Attempt {
	return Attempt{
		ID: attempt.ID, TaskID: attempt.TaskID, AttemptNo: attempt.AttemptNo,
		RequestID: attempt.RequestID, DefaultRunnerID: attempt.DefaultRunnerID,
		RunnerID: attempt.RunnerID, RouteRuleID: attempt.RouteRuleID, ExecutionID: attempt.ExecutionID,
		Status: string(attempt.Status), Input: attempt.Input, Output: attempt.Output, Error: attempt.Error,
		SubmittedAt: attempt.SubmittedAt, CompletedAt: attempt.CompletedAt,
		CTime: attempt.CTime, UTime: attempt.UTime,
	}
}
