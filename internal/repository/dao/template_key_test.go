package dao

import (
	"context"
	"errors"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// setupTemplateTestDB 建库口径与 ticket_test.go 保持一致。
// 注意：sqlite 下 `type:bigint` 主键不是 rowid 别名，自增不回写，故用例必须显式指定 Id，
// 否则 CreateTemplate 返回 0，后续按主键的读写会全部落空。
func setupTemplateTestDB(t *testing.T) *gorm.DB {
	t.Helper()

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&Template{}))
	return db
}

func ptrKey(key string) *string { return &key }

func ptrStringValue(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}

// TestTemplateKeyUniqueIndex 守住寻址键的物理契约：NULL 可重复、同租户内非空不可重复、跨租户互不干涉。
// 该用例是 Key 用 *string 而非 string 的唯一实证防线——一旦有人为了"简化"改回空串，
// 存量未启用寻址键的模板会在下一次创建时直接撞唯一索引，而这个失败点离应用层很远、极难定位。
func TestTemplateKeyUniqueIndex(t *testing.T) {
	testCases := []struct {
		name         string
		first        *string
		second       *string
		firstTenant  int64
		secondTenant int64
		wantErr      error
	}{
		{
			name:   "两条未启用寻址键的记录可共存",
			first:  nil,
			second: nil,
		},
		{
			name:   "不同寻址键互不冲突",
			first:  ptrKey("ecs-apply"),
			second: ptrKey("db-apply"),
		},
		{
			name:    "同租户内重复寻址键被唯一索引拒绝",
			first:   ptrKey("ecs-apply"),
			second:  ptrKey("ecs-apply"),
			wantErr: ErrTemplateKeyDuplicated,
		},
		{
			name:         "同名寻址键在不同租户各自可用",
			first:        ptrKey("ecs-apply"),
			second:       ptrKey("ecs-apply"),
			firstTenant:  7,
			secondTenant: 8,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dao := NewTemplateDAO(setupTemplateTestDB(t))
			ctx := context.Background()

			_, err := dao.CreateTemplate(ctx, Template{Id: 1001, TenantID: tc.firstTenant, Name: "首个模板", Key: tc.first})
			require.NoError(t, err)

			_, err = dao.CreateTemplate(ctx, Template{Id: 1002, TenantID: tc.secondTenant, Name: "第二个模板", Key: tc.second})
			if tc.wantErr != nil {
				assert.ErrorIs(t, err, tc.wantErr)
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestDetailTemplateByKey(t *testing.T) {
	dao := NewTemplateDAO(setupTemplateTestDB(t))
	ctx := context.Background()

	_, err := dao.CreateTemplate(ctx, Template{Id: 1001, Name: "云主机申请", Key: ptrKey("ecs-apply"), WorkflowId: 77})
	require.NoError(t, err)

	tpl, err := dao.DetailTemplateByKey(ctx, "ecs-apply")
	require.NoError(t, err)
	assert.Equal(t, int64(1001), tpl.Id)
	assert.Equal(t, "ecs-apply", ptrStringValue(tpl.Key))
	assert.Equal(t, int64(77), tpl.WorkflowId)

	// 未命中必须抛 gorm.ErrRecordNotFound，仓储层据此翻译成 404 而不是 500
	_, err = dao.DetailTemplateByKey(ctx, "never-used")
	assert.True(t, errors.Is(err, gorm.ErrRecordNotFound), "实际错误：%v", err)
}

// TestUpdateTemplate_KeyIsolation 验证更新路径只在请求显式携带寻址键时才写 key 列。
// 企微同步等调用方以零值构造实体后整体覆盖，若无条件写 key 会把已发布的寻址键静默清空。
func TestUpdateTemplate_KeyIsolation(t *testing.T) {
	dao := NewTemplateDAO(setupTemplateTestDB(t))
	ctx := context.Background()

	_, err := dao.CreateTemplate(ctx, Template{Id: 1001, Name: "云主机申请", Key: ptrKey("ecs-apply")})
	require.NoError(t, err)

	_, err = dao.UpdateTemplate(ctx, Template{Id: 1001, Name: "云主机申请（改名）"})
	require.NoError(t, err)

	tpl, err := dao.DetailTemplate(ctx, 1001)
	require.NoError(t, err)
	assert.Equal(t, "云主机申请（改名）", tpl.Name)
	assert.Equal(t, "ecs-apply", ptrStringValue(tpl.Key), "未携带 key 的更新不得清空已发布的寻址键")

	// 存量模板补设 key 是最常见的接入动作，必须生效
	_, err = dao.UpdateTemplate(ctx, Template{Id: 1001, Name: "云主机申请（改名）", Key: ptrKey("ecs-apply-v2")})
	require.NoError(t, err)

	tpl, err = dao.DetailTemplateByKey(ctx, "ecs-apply-v2")
	require.NoError(t, err)
	assert.Equal(t, int64(1001), tpl.Id)
}
