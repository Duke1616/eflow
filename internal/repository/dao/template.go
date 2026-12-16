package dao

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/Duke1616/eflow/pkg/sqlx"
	"github.com/go-sql-driver/mysql"
	"github.com/xen0n/go-workwx"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Rule 局部定义，使 DAO 彻底解耦 Domain 包依赖，保障物理防腐层洁净度
type Rule map[string]interface{}

// TemplateOptions 局部定义，用于物理层表单扩展选项的无损映射
type TemplateOptions map[string]interface{}

// ScheduleOverride 是模板调度覆盖的 JSON 持久化结构。
type ScheduleOverride struct {
	Type      string `json:"type"`
	Field     string `json:"field"`
	TimeField string `json:"time_field,omitempty"`
	Unit      string `json:"unit,omitempty"`
}

// ScheduleOverrides 按流程节点 ID 保存模板调度覆盖。
type ScheduleOverrides map[string]ScheduleOverride

// ErrTemplateGroupNotEmpty 删除分组前发现分组内仍存在模板
var ErrTemplateGroupNotEmpty = errors.New("请先删除分组下的模板后再删除分组")

// ErrTemplateKeyDuplicated 同一租户内该业务寻址键已被其它模板占用
var ErrTemplateKeyDuplicated = errors.New("模板 key 已被占用")

// TemplateFavorite 模版收藏实体定义
type TemplateFavorite struct {
	Id         int64 `gorm:"primaryKey;column:id;type:bigint;autoIncrement;comment:'收藏关系主键ID'"`
	TenantID   int64 `gorm:"column:tenant_id;type:bigint;not null;index;comment:'多租户隔离标识'"`
	UserId     int64 `gorm:"column:user_id;type:bigint;not null;index;comment:'收藏的用户ID'"`
	TemplateId int64 `gorm:"column:template_id;type:bigint;not null;index;comment:'被收藏的工单模版ID'"`
	Ctime      int64 `gorm:"column:ctime;type:bigint;comment:'收藏时间(毫秒戳)'"`
	Utime      int64 `gorm:"column:utime;type:bigint;comment:'更新时间(毫秒戳)'"`
}

// TableName 指定物理表名，规避 GORM 默认复数表名机制可能引发的找表报错
func (TemplateFavorite) TableName() string {
	return "template_favorite"
}

// TemplateGroup 模版分组实体定义
type TemplateGroup struct {
	Id       int64  `gorm:"primaryKey;column:id;type:bigint;autoIncrement;comment:'分组自增主键ID'"`
	TenantID int64  `gorm:"column:tenant_id;type:bigint;not null;index;comment:'多租户隔离标识'"`
	Name     string `gorm:"column:name;type:varchar(128);not null;comment:'分组名称展示'"`
	Icon     string `gorm:"column:icon;type:varchar(256);comment:'分组关联图标'"`
	Ctime    int64  `gorm:"column:ctime;type:bigint;comment:'创建时间(毫秒)'"`
	Utime    int64  `gorm:"column:utime;type:bigint;comment:'修改时间(毫秒)'"`
}

// TemplateGroupCount 模板分组数量查询结果
type TemplateGroupCount struct {
	GroupId int64 `gorm:"column:group_id"`
	Total   int64 `gorm:"column:total"`
}

// TableName 指定物理表名
func (TemplateGroup) TableName() string {
	return "template_group"
}

// Template 工单模版实体定义
type Template struct {
	Id       int64 `gorm:"primaryKey;column:id;type:bigint;autoIncrement;comment:'工单模版自增ID'"`
	TenantID int64 `gorm:"column:tenant_id;type:bigint;not null;index;uniqueIndex:uk_template_tenant_key,priority:1;comment:'多租户隔离标识'"`
	// Key 必须声明为可空指针而非空串：MySQL 唯一索引容忍多个 NULL，但多个空串互为重复值，
	// 若落成空串则任何未启用寻址键的存量模板在下一次创建时都会直接撞 1062。
	// priority 把唯一性锁在 (tenant_id, key) 组合上：只声明在 Key 单列上会让 AutoMigrate 建出
	// UNIQUE(key)，导致不同租户无法各自使用同名寻址键，与迁移脚本的口径相互矛盾
	Key                *string                                   `gorm:"column:key;type:varchar(64);uniqueIndex:uk_template_tenant_key,priority:2;comment:'租户内唯一的模板业务寻址键'"`
	Name               string                                    `gorm:"column:name;type:varchar(128);not null;comment:'工单模板展示名称'"`
	WorkflowId         int64                                     `gorm:"column:workflow_id;type:bigint;not null;index;comment:'绑定的工作流流程ID'"`
	GroupId            int64                                     `gorm:"column:group_id;type:bigint;not null;index;comment:'归属的模板分组ID'"`
	Icon               string                                    `gorm:"column:icon;type:varchar(256);comment:'工单模板图标'"`
	ManualSubmitMode   string                                    `gorm:"column:manual_submit_mode;type:varchar(32);not null;default:catalog;comment:'人工提单模式 catalog=允许人工新建并在服务目录展示 disabled=禁止人工新建'"`
	CreateType         uint8                                     `gorm:"column:create_type;type:tinyint unsigned;not null;comment:'工单创建方式 1:直接创建 2:审批流触发'"`
	Rules              sqlx.JsonField[[]Rule]                    `gorm:"column:rules;type:json;comment:'表单校验与规则控制链json'"`
	Options            sqlx.JsonField[TemplateOptions]           `gorm:"column:options;type:json;comment:'工单扩展选项配置json'"`
	ScheduleOverrides  sqlx.JsonField[ScheduleOverrides]         `gorm:"column:schedule_overrides;type:json;comment:'模板按流程节点配置的调度覆盖json'"`
	ExternalTemplateId string                                    `gorm:"column:external_template_id;type:varchar(128);index;comment:'外部对接系统模版ID'"`
	UniqueHash         string                                    `gorm:"column:unique_hash;type:varchar(128);index;comment:'内容唯一摘要哈希值'"`
	WechatOAControls   sqlx.JsonField[workwx.OATemplateControls] `gorm:"column:wechat_oa_controls;type:json;comment:'企微审批流程表单控件快照json'"`
	Desc               string                                    `gorm:"column:desc;type:text;comment:'工单模板备注信息'"`
	Ctime              int64                                     `gorm:"column:ctime;type:bigint;comment:'创建时间(毫秒)'"`
	Utime              int64                                     `gorm:"column:utime;type:bigint;comment:'更新时间(毫秒)'"`
}

// TableName 指定物理表名
func (Template) TableName() string {
	return "template"
}

// ITemplateCoreDAO 工单模板核心物理数据访问接口
type ITemplateCoreDAO interface {
	// CreateTemplate 在物理数据层创建一条模板记录，返回新插入记录的主键 ID
	CreateTemplate(ctx context.Context, t Template) (int64, error)
	// FindByHash 通过内容的唯一摘要哈希值检索对应的模板记录，多用于防重校验
	FindByHash(ctx context.Context, hash string) (Template, error)
	// FindByExternalTemplateId 通过绑定的第三方外部系统模板 ID（如企微 OA 模板 ID）获取模板信息
	FindByExternalTemplateId(ctx context.Context, externalTemplateId string) (Template, error)
	// DetailTemplate 获取对应主键 ID 的单个工单模板的详细配置属性
	DetailTemplate(ctx context.Context, id int64) (Template, error)
	// DetailTemplateByKey 按租户内唯一的业务寻址键检索模板，供外部系统集成以稳定标识替代自增 ID
	DetailTemplateByKey(ctx context.Context, key string) (Template, error)
	// DetailTemplateByExternalTemplateId 通过外部第三方模板 ID 检索单个模板的详细属性
	DetailTemplateByExternalTemplateId(ctx context.Context, externalId string) (Template, error)
	// DeleteTemplate 根据主键 ID 删除指定的工单模板，返回受影响的物理行数
	DeleteTemplate(ctx context.Context, id int64) (int64, error)
	// UpdateTemplate 覆盖更新物理层中的模板基本字段配置，返回受影响行数
	UpdateTemplate(ctx context.Context, t Template) (int64, error)
	// ListTemplate 根据分页大小及偏移量获取工单模板列表，groupId 大于 0 时按分组过滤，keyword 非空时按名称或描述模糊搜索（按创建时间逆序）
	ListTemplate(ctx context.Context, groupId int64, keyword string, offset, limit int64, catalogOnly ...bool) ([]Template, error)
	// Count 统计当前租户空间下物理模板的总记录数，groupId 大于 0 时按分组过滤，keyword 非空时按名称或描述模糊搜索
	Count(ctx context.Context, groupId int64, keyword string, catalogOnly ...bool) (int64, error)
	// FindByTemplateIds 根据一批指定的主键 ID 批量检索对应的模板记录列表
	FindByTemplateIds(ctx context.Context, ids []int64) ([]Template, error)
	// GetByWorkflowId 检索与指定的工作流流程定义 ID 绑定的所有工单模板列表
	GetByWorkflowId(ctx context.Context, workflowId int64) ([]Template, error)
}

// ITemplateGroupDAO 模板分类分组物理数据访问接口
type ITemplateGroupDAO interface {
	// CreateGroup 新建一个模板所属的分类分组实体记录，返回生成的自增 ID
	CreateGroup(ctx context.Context, g TemplateGroup) (int64, error)
	// UpdateGroup 更新模板分组基本信息，返回受影响行数
	UpdateGroup(ctx context.Context, g TemplateGroup) (int64, error)
	// DeleteGroup 删除模板分组，删除前校验分组下没有模板
	DeleteGroup(ctx context.Context, id int64) (int64, error)
	// ListGroup 分页获取模板的分类分组列表（按创建时间逆序排列）
	ListGroup(ctx context.Context, offset, limit int64) ([]TemplateGroup, error)
	// ListAllGroup 获取当前租户空间下所有模板分类分组（按创建时间逆序排列）
	ListAllGroup(ctx context.Context) ([]TemplateGroup, error)
	// CountGroup 统计系统当前可用的模板分类分组总条数
	CountGroup(ctx context.Context) (int64, error)
	// CountTemplateByGroup 统计当前租户空间下每个分组的模板数量
	CountTemplateByGroup(ctx context.Context, catalogOnly ...bool) ([]TemplateGroupCount, error)
}

// ITemplateFavoriteDAO 模板收藏物理数据访问接口
type ITemplateFavoriteDAO interface {
	// ToggleFavorite 切换当前用户针对指定工单模板的收藏状态（若已存在则取消收藏，若不存在则添加），并采用事务行级锁排它防范并发死锁
	ToggleFavorite(ctx context.Context, userId int64, templateId int64) (bool, error)
	// ListTemplateIdsByUserId 获取指定用户 ID 在当前租户空间下收藏的所有模板的主键 ID 列表
	ListTemplateIdsByUserId(ctx context.Context, userId int64) ([]int64, error)
}

// ITemplateDAO 工单模板多表物理数据访问组合接口 (通过接口隔离拆分，再经接口嵌入优雅组合)
type ITemplateDAO interface {
	ITemplateCoreDAO
	ITemplateGroupDAO
	ITemplateFavoriteDAO
}

type gormTemplateDAO struct {
	db *gorm.DB
}

// NewTemplateDAO 初始化工单模板 GORM DAO
func NewTemplateDAO(db *gorm.DB) ITemplateDAO {
	return &gormTemplateDAO{
		db: db,
	}
}

// --- Template 物理访问实现 ---

func (g *gormTemplateDAO) CreateTemplate(ctx context.Context, t Template) (int64, error) {
	now := time.Now().UnixMilli()
	t.Ctime = now
	t.Utime = now
	// NOTE: 并发创建同 key 模板时，应用层“先查后写”存在竞态窗口，唯一索引才是权威防线，
	// 因此必须把驱动抛出的约束冲突翻译成可判别的哨兵，供上层映射成 409 而非 500。
	if err := g.db.WithContext(ctx).Create(&t).Error; err != nil {
		if isDuplicateKeyErr(err) {
			return 0, ErrTemplateKeyDuplicated
		}
		return t.Id, err
	}
	return t.Id, nil
}

// isDuplicateKeyErr 判定唯一索引冲突。
// MySQL 按驱动错误码 1062 精确匹配；本仓 DAO 测试跑在 sqlite 内存库上，该方言无 MySQL 错误码体系，
// 退化为约束文案判定，避免为了一个判断把 go-sql-driver 提为直接依赖。
func isDuplicateKeyErr(err error) bool {
	var myErr *mysql.MySQLError
	if errors.As(err, &myErr) {
		return myErr.Number == 1062
	}
	return strings.Contains(err.Error(), "UNIQUE constraint failed")
}

func (g *gormTemplateDAO) FindByHash(ctx context.Context, hash string) (Template, error) {
	var t Template
	err := g.db.WithContext(ctx).Where("unique_hash = ?", hash).First(&t).Error
	return t, err
}

func (g *gormTemplateDAO) FindByExternalTemplateId(ctx context.Context, externalTemplateId string) (Template, error) {
	var t Template
	err := g.db.WithContext(ctx).Where("external_template_id = ?", externalTemplateId).First(&t).Error
	return t, err
}

func (g *gormTemplateDAO) DetailTemplate(ctx context.Context, id int64) (Template, error) {
	var t Template
	err := g.db.WithContext(ctx).Where("id = ?", id).First(&t).Error
	return t, err
}

// DetailTemplateByKey 按业务寻址键检索模板。
// 租户边界由 gormx 插件自动织入，因此这里不写 tenant_id 条件：key 的“租户内唯一”本就是
// 该隔离与 uk_template_tenant_key 联合索引共同保证的结果。
// 注：key 是 MySQL 保留字，裸写会让方言直接报语法错，必须反引号包裹。
func (g *gormTemplateDAO) DetailTemplateByKey(ctx context.Context, key string) (Template, error) {
	var t Template
	err := g.db.WithContext(ctx).Where("`key` = ?", key).First(&t).Error
	return t, err
}

func (g *gormTemplateDAO) DetailTemplateByExternalTemplateId(ctx context.Context, externalId string) (Template, error) {
	var t Template
	err := g.db.WithContext(ctx).Where("external_template_id = ?", externalId).First(&t).Error
	return t, err
}

func (g *gormTemplateDAO) DeleteTemplate(ctx context.Context, id int64) (int64, error) {
	result := g.db.WithContext(ctx).Where("id = ?", id).Delete(&Template{})
	return result.RowsAffected, result.Error
}

func (g *gormTemplateDAO) UpdateTemplate(ctx context.Context, t Template) (int64, error) {
	updates := map[string]interface{}{
		"name":               t.Name,
		"workflow_id":        t.WorkflowId,
		"group_id":           t.GroupId,
		"icon":               t.Icon,
		"desc":               t.Desc,
		"rules":              t.Rules,
		"options":            t.Options,
		"schedule_overrides": t.ScheduleOverrides,
		"utime":              time.Now().UnixMilli(),
	}
	// 省略模式时保留原配置，兼容旧版编辑请求和模板同步。
	if t.ManualSubmitMode != "" {
		updates["manual_submit_mode"] = t.ManualSubmitMode
	}
	// NOTE: 寻址键只在显式携带时落库。调用方（含企微模板同步）普遍以零值构造实体后整体覆盖更新，
	// 若无条件写入会把已发布的 key 静默清空，导致外部集成寻址失败。
	if t.Key != nil {
		updates["key"] = t.Key
	}
	result := g.db.WithContext(ctx).Model(&Template{}).Where("id = ?", t.Id).Updates(updates)
	return result.RowsAffected, result.Error
}

func (g *gormTemplateDAO) ListTemplate(ctx context.Context, groupId int64, keyword string, offset, limit int64, catalogOnly ...bool) ([]Template, error) {
	var ts []Template
	query := g.db.WithContext(ctx).Select("id", "key", "name", "workflow_id", "group_id", "icon", "create_type", "desc", "manual_submit_mode")
	query = scopeTemplateCatalog(query, catalogOnly)
	if groupId > 0 {
		query = query.Where("group_id = ?", groupId)
	}
	if keyword != "" {
		likePattern := "%" + keyword + "%"
		query = query.Where("(name LIKE ? OR `desc` LIKE ?)", likePattern, likePattern)
	}
	err := query.Order("ctime desc").
		Limit(int(limit)).
		Offset(int(offset)).
		Find(&ts).Error
	return ts, err
}

func (g *gormTemplateDAO) Count(ctx context.Context, groupId int64, keyword string, catalogOnly ...bool) (int64, error) {
	var total int64
	query := scopeTemplateCatalog(g.db.WithContext(ctx).Model(&Template{}), catalogOnly)
	if groupId > 0 {
		query = query.Where("group_id = ?", groupId)
	}
	if keyword != "" {
		likePattern := "%" + keyword + "%"
		query = query.Where("(name LIKE ? OR `desc` LIKE ?)", likePattern, likePattern)
	}
	err := query.Count(&total).Error
	return total, err
}

func (g *gormTemplateDAO) FindByTemplateIds(ctx context.Context, ids []int64) ([]Template, error) {
	var ts []Template
	if len(ids) == 0 {
		return ts, nil
	}
	err := g.db.WithContext(ctx).Where("id IN ?", ids).Find(&ts).Error
	return ts, err
}

func (g *gormTemplateDAO) GetByWorkflowId(ctx context.Context, workflowId int64) ([]Template, error) {
	var ts []Template
	err := g.db.WithContext(ctx).
		Where("workflow_id = ?", workflowId).
		Order("ctime desc").
		Find(&ts).Error
	return ts, err
}

// --- TemplateGroup 分组物理访问实现 ---

func (g *gormTemplateDAO) CreateGroup(ctx context.Context, group TemplateGroup) (int64, error) {
	now := time.Now().UnixMilli()
	group.Ctime = now
	group.Utime = now
	err := g.db.WithContext(ctx).Create(&group).Error
	return group.Id, err
}

func (g *gormTemplateDAO) UpdateGroup(ctx context.Context, group TemplateGroup) (int64, error) {
	updates := map[string]interface{}{
		"name":  group.Name,
		"icon":  group.Icon,
		"utime": time.Now().UnixMilli(),
	}
	result := g.db.WithContext(ctx).Model(&TemplateGroup{}).Where("id = ?", group.Id).Updates(updates)
	return result.RowsAffected, result.Error
}

func (g *gormTemplateDAO) DeleteGroup(ctx context.Context, id int64) (int64, error) {
	var rowsAffected int64
	err := g.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var total int64
		if err := tx.Model(&Template{}).Where("group_id = ?", id).Count(&total).Error; err != nil {
			return err
		}
		if total > 0 {
			return ErrTemplateGroupNotEmpty
		}

		result := tx.Where("id = ?", id).Delete(&TemplateGroup{})
		rowsAffected = result.RowsAffected
		return result.Error
	})
	return rowsAffected, err
}

func (g *gormTemplateDAO) ListGroup(ctx context.Context, offset, limit int64) ([]TemplateGroup, error) {
	var gs []TemplateGroup
	err := g.db.WithContext(ctx).
		Order("ctime desc").
		Limit(int(limit)).
		Offset(int(offset)).
		Find(&gs).Error
	return gs, err
}

func (g *gormTemplateDAO) ListAllGroup(ctx context.Context) ([]TemplateGroup, error) {
	var gs []TemplateGroup
	err := g.db.WithContext(ctx).
		Order("ctime desc").
		Find(&gs).Error
	return gs, err
}

func (g *gormTemplateDAO) CountGroup(ctx context.Context) (int64, error) {
	var total int64
	err := g.db.WithContext(ctx).Model(&TemplateGroup{}).Count(&total).Error
	return total, err
}

func scopeTemplateCatalog(query *gorm.DB, catalogOnly []bool) *gorm.DB {
	if len(catalogOnly) > 0 && catalogOnly[0] {
		return query.Where("manual_submit_mode = ?", "catalog")
	}
	return query
}

func (g *gormTemplateDAO) CountTemplateByGroup(ctx context.Context, catalogOnly ...bool) ([]TemplateGroupCount, error) {
	var counts []TemplateGroupCount
	err := scopeTemplateCatalog(g.db.WithContext(ctx).Model(&Template{}), catalogOnly).
		Select("group_id, COUNT(*) AS total").
		Group("group_id").
		Scan(&counts).Error
	return counts, err
}

// --- Favorite 收藏物理访问实现 ---

func (g *gormTemplateDAO) ToggleFavorite(ctx context.Context, userId int64, templateId int64) (bool, error) {
	var fav TemplateFavorite
	// NOTE: 使用 GORM 的数据库物理事务，防止高并发下 First-or-Create 造成的脏写或唯一索引冲突
	err := g.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 使用 SELECT ... FOR UPDATE 对对应记录加行级锁，确保并发下数据的绝对安全性
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("user_id = ? AND template_id = ?", userId, templateId).
			First(&fav).Error

		if err == nil {
			// 存在则取消收藏，行锁会在事务提交后自动释放
			return tx.Delete(&fav).Error
		}

		if errors.Is(err, gorm.ErrRecordNotFound) {
			// 不存在则创建关联
			now := time.Now().UnixMilli()
			newFav := TemplateFavorite{
				UserId:     userId,
				TemplateId: templateId,
				Ctime:      now,
				Utime:      now,
			}
			return tx.Create(&newFav).Error
		}
		return err
	})

	if err != nil {
		return false, err
	}

	// 如果 fav.Id > 0，说明此前查到了记录并在事务中删除了它，即最新状态为“未收藏”(false)
	return fav.Id == 0, nil
}

func (g *gormTemplateDAO) ListTemplateIdsByUserId(ctx context.Context, userId int64) ([]int64, error) {
	var ids []int64
	err := g.db.WithContext(ctx).
		Model(&TemplateFavorite{}).
		Where("user_id = ?", userId).
		Pluck("template_id", &ids).Error
	return ids, err
}
