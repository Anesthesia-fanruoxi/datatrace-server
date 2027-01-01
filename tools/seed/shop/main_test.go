package main

import "testing"

func TestRandomTextFromFirstRow(t *testing.T) {
	g := newRowGen(42)
	if g.randStr(12) == g.randStr(12) {
		t.Fatal("随机字符缓冲区首批数据重复")
	}
}
