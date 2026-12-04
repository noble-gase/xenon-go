package errgroup

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
)

// A ErrGroup is a collection of goroutines working on subtasks that are part of
// the same overall task. A ErrGroup must not be reused for different tasks.
//
// Use WithContext to create a ErrGroup.
type ErrGroup interface {
	// Go calls the given function in a goroutine.
	// Go never blocks; if the concurrency limit is reached, the function is
	// queued and executed as running goroutines complete.
	//
	// The first call to return a non-nil error cancels the group; its error will be
	// returned by Wait.
	//
	// If the group's Context is already canceled when a function is about to
	// start (because another function failed or the parent Context was
	// canceled), the function is skipped and context.Cause of the group's
	// Context is recorded as its error. Queued functions are skipped the same way.
	//
	// A panic in the function is recovered and reported as a *PanicError.
	//
	// Go may be called concurrently, but all calls must happen before Wait
	// returns. Calling Go after Wait has returned panics.
	Go(fn func(ctx context.Context) error)

	// Wait blocks until all function calls from the Go method have returned, then
	// returns the first non-nil error (if any) from them.
	//
	// Wait must not be called concurrently with external Go calls that may
	// increase the task count from zero (the same constraint as sync.WaitGroup).
	Wait() error
}

// PanicError is the error recorded when a function passed to Go panics.
type PanicError struct {
	// Value is the value passed to panic.
	Value any
	// Stack is the stack trace of the panicking goroutine.
	Stack []byte
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("errgroup panic recovered: %v", e.Value)
}

// Unwrap returns the panic value if it is an error.
func (e *PanicError) Unwrap() error {
	if err, ok := e.Value.(error); ok {
		return err
	}
	return nil
}

type group struct {
	wg sync.WaitGroup

	err  error
	once sync.Once

	mutex  sync.Mutex
	closed bool

	// 以下字段仅限制并发数时使用
	cond   *sync.Cond
	tasks  []func(ctx context.Context) error
	remain int
	idle   int

	ctx    context.Context
	cancel context.CancelCauseFunc
}

// WithContext returns a new ErrGroup that is associated with a derived Context.
//
// The returned group's Context is canceled in the following cases:
//   - The first time a goroutine started with Go returns a non-nil error.
//   - Or when Wait is called and returns.
//
// If limit > 0, the group restricts the number of active goroutines
// to at most 'limit'. Additional functions passed to Go will be queued
// and executed only when running goroutines complete.
//
// The derived Context is created with context.WithCancelCause, so the
// cancellation reason is preserved and can be retrieved via context.Cause.
func WithContext(ctx context.Context, limit int) ErrGroup {
	ctx, cancel := context.WithCancelCause(ctx)

	g := &group{
		ctx:    ctx,
		cancel: cancel,
	}
	if limit > 0 {
		g.remain = limit
		g.cond = sync.NewCond(&g.mutex)
	}
	return g
}

func (g *group) Go(fn func(ctx context.Context) error) {
	g.mutex.Lock()
	defer g.mutex.Unlock()

	// Wait 已返回，派生 context 已取消，任务不会被执行
	if g.closed {
		panic("errgroup: Go called after Wait")
	}

	g.wg.Add(1)

	// 不限制并发数，直接新开协程
	if g.cond == nil {
		go g.do(fn)
		return
	}

	g.tasks = append(g.tasks, fn)
	// 积压任务超过空闲协程消费能力且未达上限时，新开一个协程；
	// 否则复用空闲协程
	if len(g.tasks) > g.idle && g.remain > 0 {
		g.remain--
		go g.worker()
	}
	// 唤醒一个空闲协程
	g.cond.Signal()
}

func (g *group) Wait() error {
	g.wg.Wait()
	// 所有任务完成后取消派生context
	g.cancel(nil)

	g.mutex.Lock()
	g.closed = true
	g.mutex.Unlock()

	if g.cond != nil {
		// 通知所有协程退出
		g.cond.Broadcast()
	}

	return g.err
}

// worker 循环取出队列中的任务执行，Wait 返回后退出。
// 必须在持有 mutex 且已扣减 remain 的前提下启动。
func (g *group) worker() {
	exited := false

	defer func() {
		if exited {
			return
		}
		// 任务调用了 runtime.Goexit，当前协程非正常退出：
		// 归还名额，若仍有积压任务则补一个协程，避免队列无人消费
		g.mutex.Lock()
		g.remain++
		if !g.closed && len(g.tasks) > g.idle {
			g.remain--
			go g.worker()
		}
		g.mutex.Unlock()
	}()

	for {
		g.mutex.Lock()

		// 当前无任务且未关闭，进入等待；唤醒后重新检查任务和关闭状态
		for len(g.tasks) == 0 {
			if g.closed {
				g.mutex.Unlock()
				exited = true
				return
			}

			// 进入等待
			g.idle++
			g.cond.Wait()
			g.idle--
		}

		// 取出一个任务
		fn := g.tasks[0]
		g.tasks[0] = nil // 避免引用滞留
		g.tasks = g.tasks[1:]
		g.mutex.Unlock()

		// 执行任务
		g.do(fn)
	}
}

func (g *group) do(fn func(ctx context.Context) error) {
	var err error

	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Value: r, Stack: debug.Stack()}
		}
		if err != nil {
			g.once.Do(func() {
				g.err = err
				g.cancel(err)
			})
		}
		g.wg.Done()
	}()

	select {
	case <-g.ctx.Done():
		err = context.Cause(g.ctx)
	default:
		err = fn(g.ctx)
	}
}
