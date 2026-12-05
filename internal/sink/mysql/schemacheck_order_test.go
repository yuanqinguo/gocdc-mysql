package mysql

import (
	"testing"

	"gocdc/internal/model"
)

// orderSequences 列序核对纯函数（2026-12-05 列序保真 fail-fast）：
// 共同列（源 meta ∩ 目标、剔除 exclude）的源/目标相对序。
func TestOrderSequences(t *testing.T) {
	mk := func(names ...string) []model.Column {
		out := make([]model.Column, len(names))
		for i, n := range names {
			out[i] = model.Column{Name: n}
		}
		return out
	}
	tset := func(names ...string) map[string]targetCol {
		out := map[string]targetCol{}
		for _, n := range names {
			out[n] = targetCol{}
		}
		return out
	}
	noExcl := map[string]bool{}

	cases := []struct {
		name             string
		srcCols          []string
		tgtOrdered       []string
		excluded         []string
		wantSameSequence bool
	}{
		{"同集同序", []string{"a", "b", "c"}, []string{"a", "b", "c"}, nil, true},
		{"同集异序", []string{"a", "b", "c"}, []string{"a", "c", "b"}, nil, false},
		{"目标多列（差距中间态）", []string{"a", "c"}, []string{"a", "b", "c"}, nil, true},
		{"目标缺列（由列集核对报错）", []string{"a", "b"}, []string{"a"}, nil, true},
		{"exclude 列存在目标不参与比较", []string{"a", "b"}, []string{"a", "x", "b"}, []string{"x"}, true},
		{"exclude 后异序", []string{"a", "b", "c"}, []string{"a", "x", "c", "b"}, []string{"x"}, false},
		{"空交集", []string{"a"}, []string{"b"}, nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			excl := map[string]bool{}
			for _, n := range tc.excluded {
				excl[n] = true
			}
			srcSeq, tgtSeq := orderSequences(mk(tc.srcCols...), excl, tc.tgtOrdered, tset(tc.tgtOrdered...))
			if got := strSeqEqual(srcSeq, tgtSeq); got != tc.wantSameSequence {
				t.Fatalf("同序判定=%v 期望 %v（src=%v tgt=%v）", got, tc.wantSameSequence, srcSeq, tgtSeq)
			}
		})
	}

	// 目标多列不改变共同列相对序：[a,c] vs [a,b,c] → 双方 [a,c]
	srcSeq, tgtSeq := orderSequences(mk("a", "c"), noExcl, []string{"a", "b", "c"}, tset("a", "b", "c"))
	if len(srcSeq) != 2 || srcSeq[0] != "a" || srcSeq[1] != "c" || len(tgtSeq) != 2 || tgtSeq[0] != "a" || tgtSeq[1] != "c" {
		t.Fatalf("共同列序列裁剪错误: src=%v tgt=%v", srcSeq, tgtSeq)
	}
}
