// 预检纯函数单测：定位/解析链。触库的核对路径由集成测试覆盖
// （Windows 单测不触库不算验证过——VERIFY 教训）。
package main

import (
	"testing"

	"gocdc/internal/config"
)

func stockPtr(v bool) *bool { return &v }

func testRules() []config.Rule {
	return []config.Rule{
		{
			Schema: "mybiz.admin",
			Sinks:  &config.RuleSinks{MySQL: config.RuleSink{Enabled: true}},
			Tables: []config.TableRule{
				{Table: "users", OrderByColumn: "id", DoStock: stockPtr(true)},
				{Table: "orders", DoStock: stockPtr(false), TargetDatabase: "merge.orders"},
			},
		},
		{
			Schema:         "mybiz.content",
			Sinks:          &config.RuleSinks{Kafka: config.RuleSink{Enabled: true}},
			TargetDatabase: "merge.content",
			Tables:         []config.TableRule{{Table: "posts", OrderByColumn: "id", DoStock: stockPtr(true)}},
		},
	}
}

// TestFindTableRule 大小写不敏感定位（与白名单 ci 口径一致）。
func TestFindTableRule(t *testing.T) {
	rules := testRules()
	group, tb, ok := findTableRule(rules, "mybiz.ADMIN", "Users")
	if !ok || group.Schema != "mybiz.admin" || tb.Table != "users" {
		t.Fatalf("定位失败: %v %+v %v", ok, tb, group)
	}
	if _, _, ok := findTableRule(rules, "mybiz.admin", "nope"); ok {
		t.Fatalf("不存在表不应命中")
	}
	if _, _, ok := findTableRule(rules, "mybiz.other", "users"); ok {
		t.Fatalf("不存在库不应命中")
	}
}

// TestTargetDBOf 解析优先级：表级 > 组级 > targets 默认 > 同名。
func TestTargetDBOf(t *testing.T) {
	rules := testRules()
	spec := &config.SourceSpec{}
	spec.Targets.MySQL.TargetDatabase = "global.merge"

	// 表级覆盖
	group, _ := findGroup(rules, "mybiz.admin")
	_, tb, _ := findTableRule(rules, "mybiz.admin", "orders")
	if got := targetDBOf(spec, group, &tb, "mybiz.admin"); got != "merge.orders" {
		t.Fatalf("表级覆盖: %s", got)
	}
	// 组级
	_, tb2, _ := findTableRule(rules, "mybiz.admin", "users")
	if got := targetDBOf(spec, group, &tb2, "mybiz.admin"); got != "global.merge" {
		t.Fatalf("组级空应落到全局: %s", got)
	}
	// 组级覆盖
	group2, _ := findGroup(rules, "mybiz.content")
	_, tb3, _ := findTableRule(rules, "mybiz.content", "posts")
	if got := targetDBOf(spec, group2, &tb3, "mybiz.content"); got != "merge.content" {
		t.Fatalf("组级覆盖: %s", got)
	}
	// 同名回退（组级也空时才轮到同名）
	spec.Targets.MySQL.TargetDatabase = ""
	if got := targetDBOf(spec, group, &tb2, "mybiz.admin"); got != "mybiz.admin" {
		t.Fatalf("同名回退: %s", got)
	}
}
