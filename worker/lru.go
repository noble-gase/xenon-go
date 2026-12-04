package worker

import (
	"container/list"
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type worker struct {
	// elem 是自身在 workerLRU 链表中的节点，nil 表示不在链表中。
	// 只能在持有 workerLRU.mutex 时读写
	elem *list.Element

	busy      atomic.Bool
	keepalive atomic.Int64

	ctx    context.Context
	cancel context.CancelFunc
}

type workerLRU struct {
	wkList *list.List

	mutex sync.Mutex
}

func (lru *workerLRU) Upsert(w *worker) {
	lru.mutex.Lock()
	defer lru.mutex.Unlock()

	select {
	case <-w.ctx.Done(): // 已取消
		return
	default:
	}

	w.keepalive.Store(time.Now().UnixNano())

	// 存在，移到头部
	if w.elem != nil {
		lru.wkList.MoveToFront(w.elem)
		return
	}
	// 不存在，插入头部
	w.elem = lru.wkList.PushFront(w)
}

// Remove 移除指定协程，幂等。协程退出时自行调用，
// 确保异常退出（panic 等）的协程也能从 LRU 中摘除
func (lru *workerLRU) Remove(w *worker) {
	lru.mutex.Lock()
	defer lru.mutex.Unlock()

	lru.remove(w)
}

// remove 调用方必须持有 mutex
func (lru *workerLRU) remove(w *worker) {
	if w.elem == nil {
		return
	}

	lru.wkList.Remove(w.elem)
	w.elem = nil
}

func (lru *workerLRU) IdleCheck(timeout time.Duration) {
	lru.mutex.Lock()
	defer lru.mutex.Unlock()

	now := time.Now().UnixNano()

	for e := lru.wkList.Back(); e != nil; {
		w := e.Value.(*worker)

		// 未超时，直接结束
		if now-w.keepalive.Load() < timeout.Nanoseconds() {
			break
		}

		prev := e.Prev()
		// 超时，且无任务执行，移除。
		// 两步在同一次持锁内完成，Upsert 进不来，顺序本无差别；
		// 仍与 retire 统一为 cancel-first，防止将来拆细锁或插入提前返回时漏掉那个窗口
		if !w.busy.Load() {
			w.cancel() // 取消，关闭协程
			lru.remove(w)
		}
		e = prev
	}
}

func (lru *workerLRU) Len() int {
	lru.mutex.Lock()
	defer lru.mutex.Unlock()

	return lru.wkList.Len()
}
