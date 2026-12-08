package ioc

import (
	userv1 "github.com/Duke1616/eflow/api/proto/gen/eiam/user/v1"
	"github.com/Duke1616/eflow/internal/repository"
	engineSvc "github.com/Duke1616/eflow/internal/service/engine"
	easyflowDrv "github.com/Duke1616/eflow/internal/service/engine/easyflow"
	flowxDrv "github.com/Duke1616/eflow/internal/service/engine/flowx"
	flowxHook "github.com/Duke1616/eflow/internal/service/engine/flowx/hook"
	"github.com/Duke1616/eflow/pkg/flowx"
	"github.com/Duke1616/eflow/pkg/flowx/middleware"
	flowxMysql "github.com/Duke1616/eflow/pkg/flowx/storage/mysql"
	"gorm.io/gorm"
)

// InitFlowxEngine 初始化现代工作流引擎 flowx 实例并挂载业务生命周期监听器
func InitFlowxEngine(db *gorm.DB, ticketRepo repository.TicketRepository, userSvc userv1.UserServiceClient) flowx.Engine {
	store := flowxMysql.NewStorage(db)
	eng := flowx.NewEngine(store)
	// Logger 置外层：Recovery 把 panic 转成 error 后，仍会留下一条带耗时的流转审计记录
	eng.Use(middleware.Logger(), middleware.Recovery())
	eng.AddListener(flowxDrv.NewEventListener(ticketRepo))
	flowxHook.RegisterAssigneeHook(eng, userSvc)
	return eng
}

// InitEngine 基于微内核驱动架构组装底层引擎，对外暴露统一 IEngine
func InitEngine(repo repository.IEngineRepository, flowxEngine flowx.Engine, ticketRepo repository.TicketRepository) engineSvc.IEngine {
	easyflowEngine := easyflowDrv.NewEngine(repo)
	flowxDriver := flowxDrv.NewEngine(flowxEngine, ticketRepo)
	return engineSvc.NewEngineDispatcher(easyflowEngine, flowxDriver)
}
