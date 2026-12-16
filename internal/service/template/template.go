package template

import (
	"context"
	"errors"
	"fmt"
	"github.com/samber/lo"

	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/errs"
	"github.com/Duke1616/eflow/internal/pkg/hash"
	"github.com/Duke1616/eflow/internal/repository"
	"github.com/xen0n/go-workwx"
	"golang.org/x/sync/errgroup"
)

// ErrTemplateNotFound 未找到对应工单模板
var ErrTemplateNotFound = repository.ErrTemplateNotFound

// ErrTemplateGroupNotEmpty 删除分组前发现分组内仍存在模板
var ErrTemplateGroupNotEmpty = repository.ErrTemplateGroupNotEmpty

// ITemplateCoreService 工单页面模板核心业务子接口
type ITemplateCoreService interface {
	// FindOrCreateByWechat 接收企微同步通知并拉取其 OA 审批模板详情，不存在则自动将其转换为本地模板存入，存在则完成增量校验更新
	FindOrCreateByWechat(ctx context.Context, req domain.WechatInfo) (domain.Template, error)
	// CreateTemplate 在当前租户空间下新建一个工单自定义模板，并返回生成的主键 ID
	CreateTemplate(ctx context.Context, req domain.Template) (int64, error)
	// DetailTemplate 获取指定主键 ID 的单个模板的详细渲染属性及表单配置数据
	DetailTemplate(ctx context.Context, id int64) (domain.Template, error)
	// DetailTemplateByKey 按租户内唯一的业务寻址键检索模板配置，供外部系统集成以稳定标识替代自增 ID
	DetailTemplateByKey(ctx context.Context, key string) (domain.Template, error)
	// ResolveTemplate 统一解析对外模板寻址入参：template_id 与 template_key 二选一，
	// 并在入口即校验模板已绑定可用工作流，避免外部调用方感知底层流程细节后收到无关报错
	ResolveTemplate(ctx context.Context, id int64, key string) (domain.Template, error)
	// FindByTemplateIds 根据一批给定的主键 ID 批量获取对应的模板领域模型列表
	FindByTemplateIds(ctx context.Context, ids []int64) ([]domain.Template, error)
	// DetailTemplateByExternalTemplateId 通过外部关联系统 ID (如飞书、企业微信的模板 UUID) 获取对应模板配置
	DetailTemplateByExternalTemplateId(ctx context.Context, externalId string) (domain.Template, error)
	// ListTemplate 分页获取所有可用工单模板列表，并返回包含所有模板的总记录数目
	ListTemplate(ctx context.Context, groupId int64, keyword string, offset, limit int64, catalogOnly ...bool) ([]domain.Template, int64, error)
	// DeleteTemplate 删除指定的工单模板实体，返回被成功删除的记录条数
	DeleteTemplate(ctx context.Context, id int64) (int64, error)
	// UpdateTemplate 覆盖更新替换已有的工单模板属性（如规则、选项等）
	UpdateTemplate(ctx context.Context, t domain.Template) (int64, error)
	// GetByWorkflowId 获取关联了某个具体工作流流程定义 ID 的模板清单列表
	GetByWorkflowId(ctx context.Context, workflowId int64) ([]domain.Template, error)
}

// ITemplateGroupService 模板分类分组业务子接口
type ITemplateGroupService interface {
	// CreateGroup 新建一个分类分组，返回生成的自增 ID
	CreateGroup(ctx context.Context, req domain.TemplateGroup) (int64, error)

	// UpdateGroup 更新分类分组基本信息，返回受影响行数
	UpdateGroup(ctx context.Context, req domain.TemplateGroup) (int64, error)

	// DeleteGroup 删除分类分组，分组下存在模板时拒绝删除
	DeleteGroup(ctx context.Context, id int64) (int64, error)

	// ListGroup 分页获取模板的分类分组列表
	ListGroup(ctx context.Context, offset, limit int64) ([]domain.TemplateGroup, int64, error)

	// ListGroupSummaries 获取模板分组摘要及每组模板数量
	ListGroupSummaries(ctx context.Context, catalogOnly ...bool) ([]domain.TemplateGroupSummary, error)
}

// ITemplateFavoriteService 模板收藏业务子接口
type ITemplateFavoriteService interface {
	// ToggleFavorite 切换当前登录用户对指定模板的收藏状态（行级锁防重保护），并即时返回操作后最新的收藏布尔状态
	ToggleFavorite(ctx context.Context, userId int64, templateId int64) (bool, error)

	// ListFavoriteTemplates 呈现指定关联用户曾经收藏过并置于个人收藏夹当中的系列模板整体列表
	ListFavoriteTemplates(ctx context.Context, userId int64) ([]domain.Template, error)
}

// Service 工单模板大组合业务服务接口 (通过接口隔离拆分，再经接口嵌入组合，兼顾高内聚与向后兼容)
type Service interface {
	ITemplateCoreService
	ITemplateGroupService
	ITemplateFavoriteService
}

type templateService struct {
	repo    repository.ITemplateRepository
	workApp *workwx.WorkwxApp
}

// NewTemplateService 初始化模板业务服务
func NewTemplateService(repo repository.ITemplateRepository, workApp *workwx.WorkwxApp) Service {
	return &templateService{
		repo:    repo,
		workApp: workApp,
	}
}

// --- Template 业务逻辑实现 ---

func (s *templateService) ToggleFavorite(ctx context.Context, userId int64, templateId int64) (bool, error) {
	return s.repo.ToggleFavorite(ctx, userId, templateId)
}

func (s *templateService) ListFavoriteTemplates(ctx context.Context, userId int64) ([]domain.Template, error) {
	templates, err := s.repo.ListFavoriteTemplates(ctx, userId)
	if err != nil {
		return nil, fmt.Errorf("查询收藏模板失败: %w", err)
	}
	return lo.Filter(templates, func(t domain.Template, _ int) bool {
		return t.ManualSubmitMode.AllowsManualSubmit()
	}), nil
}

func (s *templateService) GetByWorkflowId(ctx context.Context, workflowId int64) ([]domain.Template, error) {
	return s.repo.GetByWorkflowId(ctx, workflowId)
}

func (s *templateService) DetailTemplateByExternalTemplateId(ctx context.Context, externalId string) (domain.Template, error) {
	return s.repo.DetailTemplateByExternalTemplateId(ctx, externalId)
}

func (s *templateService) FindByTemplateIds(ctx context.Context, ids []int64) ([]domain.Template, error) {
	return s.repo.FindByTemplateIds(ctx, ids)
}

func (s *templateService) FindOrCreateByWechat(ctx context.Context, req domain.WechatInfo) (domain.Template, error) {
	OAInfo, err := s.workApp.GetOATemplateDetail(req.TemplateId)
	if err != nil {
		return domain.Template{}, fmt.Errorf("拉取企微 OA 模板详情失败: %w", err)
	}

	t, err := s.repo.FindByExternalTemplateId(ctx, req.TemplateId)
	if !errors.Is(err, repository.ErrTemplateNotFound) {
		if hash.Hash(OAInfo.TemplateContent) != hash.Hash(t.WechatOAControls) {
			// NOTE: 控制属性内容发生变更时，自动进行更新
			t.WechatOAControls = OAInfo.TemplateContent
			t.UniqueHash = hash.Hash(OAInfo.TemplateContent)
			update := t
			// 同步使用读取时的模板快照，模式由管理入口单独维护。
			update.ManualSubmitMode = ""
			_, updateErr := s.repo.UpdateTemplate(ctx, update)
			if updateErr != nil {
				return domain.Template{}, fmt.Errorf("更新企微 OA 模板失败: %w", updateErr)
			}
		}
		return t, err
	}

	t = domain.Template{
		CreateType:         domain.WechatCreate,
		Name:               req.TemplateName,
		ExternalTemplateId: req.TemplateId,
		WechatOAControls:   OAInfo.TemplateContent,
		UniqueHash:         hash.Hash(OAInfo.TemplateContent),
	}

	t.Id, err = s.repo.CreateTemplate(ctx, t)
	if err != nil {
		return domain.Template{}, err
	}

	return t, nil
}

func (s *templateService) CreateTemplate(ctx context.Context, req domain.Template) (int64, error) {
	if !req.ManualSubmitMode.AllowsManualSubmit() && req.ManualSubmitMode != domain.MANUAL_SUBMIT_DISABLED {
		return 0, errs.BadRequest("TEMPLATE_MANUAL_SUBMIT_MODE_INVALID", "人工提单模式仅支持 catalog 或 disabled")
	}
	if req.Key == "" {
		return 0, errs.BadRequest("TEMPLATE_KEY_INVALID", "模板 key 不能为空")
	}
	if err := domain.ValidateTemplateKey(req.Key); err != nil {
		return 0, errs.BadRequest("TEMPLATE_KEY_INVALID", err.Error()).WithCause(err)
	}
	return s.repo.CreateTemplate(ctx, req)
}

// UpdateTemplate 覆盖更新模板属性。
// 寻址键遵循“未设置可补一次、已设置后不可改”：给存量模板补 key 是最常见的接入运维动作，
// 但已发布的 key 一旦被改名，所有以它寻址的外部集成都会静默失效（且失败点远在服务端之外），
// 因此这条不变式必须在服务端硬性拦截。请求不带 key 时不触碰该列，兼容全部存量调用方。
func (s *templateService) UpdateTemplate(ctx context.Context, t domain.Template) (int64, error) {
	if !t.ManualSubmitMode.AllowsManualSubmit() && t.ManualSubmitMode != domain.MANUAL_SUBMIT_DISABLED {
		return 0, errs.BadRequest("TEMPLATE_MANUAL_SUBMIT_MODE_INVALID", "人工提单模式仅支持 catalog 或 disabled")
	}
	if err := domain.ValidateTemplateKey(t.Key); err != nil {
		return 0, errs.BadRequest("TEMPLATE_KEY_INVALID", err.Error()).WithCause(err)
	}
	if t.Key != "" {
		existing, err := s.repo.DetailTemplate(ctx, t.Id)
		if err != nil {
			return 0, fmt.Errorf("读取原工单模板失败: %w", err)
		}
		if existing.Key != "" && existing.Key != t.Key {
			return 0, errs.Conflict("TEMPLATE_KEY_IMMUTABLE",
				fmt.Sprintf("模板寻址键已发布为 %q，不可修改；确需更换请新建模板", existing.Key))
		}
	}
	return s.repo.UpdateTemplate(ctx, t)
}

func (s *templateService) DetailTemplate(ctx context.Context, id int64) (domain.Template, error) {
	t, err := s.repo.DetailTemplate(ctx, id)
	if err != nil {
		if errors.Is(err, repository.ErrTemplateNotFound) {
			return domain.Template{}, errs.NotFound("TEMPLATE_NOT_FOUND", "工单模板不存在或已删除").WithCause(repository.ErrTemplateNotFound)
		}
		return domain.Template{}, fmt.Errorf("获取工单模板详情失败: %w", err)
	}
	return t, nil
}

func (s *templateService) DetailTemplateByKey(ctx context.Context, key string) (domain.Template, error) {
	t, err := s.repo.DetailTemplateByKey(ctx, key)
	if err != nil {
		if errors.Is(err, repository.ErrTemplateNotFound) {
			// 文案点明“或不属于当前租户”：key 的唯一口径是租户内，用错租户调用时呈现为同样的未找到，
			// 若不提示这一点，集成方会误判成模板被删除而往错误方向排查
			return domain.Template{}, errs.NotFound("TEMPLATE_NOT_FOUND",
				fmt.Sprintf("模板寻址键 %q 不存在，或不属于当前租户", key)).WithCause(repository.ErrTemplateNotFound)
		}
		return domain.Template{}, fmt.Errorf("按寻址键获取工单模板详情失败: %w", err)
	}
	return t, nil
}

// ResolveTemplate 收口对外模板寻址语义，返回可直接驱动流程创建的模板（已确认绑定有效工作流）。
// 把 workflow 校验前移到寻址阶段的原因：外部集成方只持有模板标识，若把“模板没挂流程”
// 留到建单深处才暴露，抛出的错误文案对调用方毫无可操作性。
func (s *templateService) ResolveTemplate(ctx context.Context, id int64, key string) (domain.Template, error) {
	if err := domain.ValidateTemplateKey(key); err != nil {
		return domain.Template{}, errs.BadRequest("TEMPLATE_KEY_INVALID", err.Error()).WithCause(err)
	}

	var (
		tpl domain.Template
		err error
	)
	switch {
	case id > 0 && key != "":
		return domain.Template{}, errs.BadRequest("TEMPLATE_ADDRESSING_AMBIGUOUS",
			"template_id 与 template_key 只能二选一，同时传入会造成寻址歧义")
	case key != "":
		tpl, err = s.DetailTemplateByKey(ctx, key)
	case id > 0:
		tpl, err = s.DetailTemplate(ctx, id)
	default:
		return domain.Template{}, errs.BadRequest("TEMPLATE_ADDRESSING_REQUIRED",
			"必须指定 template_id 或 template_key 之一")
	}
	if err != nil {
		return domain.Template{}, err
	}

	if tpl.WorkflowId <= 0 {
		return domain.Template{}, errs.BadRequest("TEMPLATE_WORKFLOW_UNBOUND",
			fmt.Sprintf("工单模板 (%s) 未绑定有效的工作流流程", describeTemplateAddress(id, key)))
	}
	return tpl, nil
}

// describeTemplateAddress 还原调用方实际使用的寻址口径，保证错误文案回显的是对方传进来的标识而非内部主键
func describeTemplateAddress(id int64, key string) string {
	if key != "" {
		return "key=" + key
	}
	return fmt.Sprintf("ID=%d", id)
}

func (s *templateService) ListTemplate(ctx context.Context, groupId int64, keyword string, offset, limit int64, catalogOnly ...bool) ([]domain.Template, int64, error) {
	var (
		eg    errgroup.Group
		ts    []domain.Template
		total int64
	)
	eg.Go(func() error {
		var err error
		ts, err = s.repo.ListTemplate(ctx, groupId, keyword, offset, limit, catalogOnly...)
		return err
	})

	eg.Go(func() error {
		var err error
		total, err = s.repo.Total(ctx, groupId, keyword, catalogOnly...)
		return err
	})

	if err := eg.Wait(); err != nil {
		return ts, total, err
	}
	return ts, total, nil
}

func (s *templateService) DeleteTemplate(ctx context.Context, id int64) (int64, error) {
	return s.repo.DeleteTemplate(ctx, id)
}

// --- TemplateGroup 业务逻辑实现 ---

func (s *templateService) CreateGroup(ctx context.Context, req domain.TemplateGroup) (int64, error) {
	return s.repo.CreateGroup(ctx, req)
}

func (s *templateService) UpdateGroup(ctx context.Context, req domain.TemplateGroup) (int64, error) {
	return s.repo.UpdateGroup(ctx, req)
}

func (s *templateService) DeleteGroup(ctx context.Context, id int64) (int64, error) {
	return s.repo.DeleteGroup(ctx, id)
}

func (s *templateService) ListGroup(ctx context.Context, offset, limit int64) ([]domain.TemplateGroup, int64, error) {
	var (
		eg    errgroup.Group
		gs    []domain.TemplateGroup
		total int64
	)
	eg.Go(func() error {
		var err error
		gs, err = s.repo.ListGroup(ctx, offset, limit)
		return err
	})

	eg.Go(func() error {
		var err error
		total, err = s.repo.TotalGroup(ctx)
		return err
	})

	if err := eg.Wait(); err != nil {
		return gs, total, err
	}
	return gs, total, nil
}

func (s *templateService) ListGroupSummaries(ctx context.Context, catalogOnly ...bool) ([]domain.TemplateGroupSummary, error) {
	return s.repo.ListGroupSummaries(ctx, catalogOnly...)
}
