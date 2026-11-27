package video

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

// fakeSender 假数据通道,实现 sender 接口,可控制就绪状态/缓冲量并记录所有写出的分片
type fakeSender struct {
	mu       sync.Mutex
	state    webrtc.DataChannelState
	buffered uint64
	sent     [][]byte
	onSend   func()
	label    string
	id       uint16
}

func newFakeSender() *fakeSender {
	return &fakeSender{
		state: webrtc.DataChannelStateOpen,
		label: "fake",
		id:    1,
	}
}

func (f *fakeSender) Send(b []byte) error {
	f.mu.Lock()
	if f.state != webrtc.DataChannelStateOpen {
		f.mu.Unlock()
		return errors.New("data channel is not open")
	}
	f.sent = append(f.sent, append([]byte(nil), b...))
	hook := f.onSend
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return nil
}

func (f *fakeSender) BufferedAmount() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.buffered
}

func (f *fakeSender) ReadyState() webrtc.DataChannelState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state
}

func (f *fakeSender) Label() string { return f.label }

func (f *fakeSender) ID() *uint16 { return &f.id }

func (f *fakeSender) setBuffered(n uint64) {
	f.mu.Lock()
	f.buffered = n
	f.mu.Unlock()
}

func (f *fakeSender) close() {
	f.mu.Lock()
	f.state = webrtc.DataChannelStateClosed
	f.mu.Unlock()
}

func (f *fakeSender) sentCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sent)
}

func newTask(id string, index uint64) *bufferTask {
	ctx, cancel := context.WithCancel(context.Background())
	return &bufferTask{
		id:     id,
		index:  index,
		target: fmt.Sprintf("http://example.test/%s/%d", id, index),
		ctx:    ctx,
		cancel: cancel,
	}
}

// newTestManager 创建测试用队列管理器:加快轮询间隔,注入假下载器
func newTestManager() *dcQueueManager {
	m := newdcQueueManager()
	m.loopInterval = 2 * time.Millisecond
	m.httpGet = func(target string) ([]byte, error) {
		return make([]byte, 100), nil
	}
	return m
}

func waitFor(t *testing.T, d time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timeout waiting: %s", msg)
}

func queueTasks(m *dcQueueManager, key string) int {
	st := m.stats()
	if st[key] == nil {
		return -1
	}
	return st[key].Tasks
}

// 同一通道上相同 id 与分片序号的重复 resolve 只保留一个有效任务
func TestDuplicateResolveDeduped(t *testing.T) {
	m := newTestManager()
	fs := newFakeSender()
	fs.setBuffered(2048) // 阻止发送循环消费,任务停留在队列中便于观察

	t1 := newTask("v:1", 3)
	t2 := newTask("v:1", 3)
	m.sendTo("k1", fs, t1)
	m.sendTo("k1", fs, t2)

	waitFor(t, time.Second, "queue exists with exactly 1 task", func() bool {
		return queueTasks(m, "k1") == 1
	})
	select {
	case <-t2.ctx.Done():
	default:
		t.Fatal("duplicate task should be canceled")
	}
	select {
	case <-t1.ctx.Done():
		t.Fatal("first task should remain active")
	default:
	}

	// 不同分片序号不受影响
	m.sendTo("k1", fs, newTask("v:1", 4))
	waitFor(t, time.Second, "distinct index enqueued", func() bool {
		return queueTasks(m, "k1") == 2
	})
}

// quit 撤销排队中的任务,队列状态接口反映剩余任务数下降
func TestQuitRemovesQueuedTask(t *testing.T) {
	m := newTestManager()
	fs := newFakeSender()
	fs.setBuffered(2048)

	t1 := newTask("v:1", 3)
	m.sendTo("k1", fs, t1)
	waitFor(t, time.Second, "task enqueued", func() bool {
		return queueTasks(m, "k1") == 1
	})

	m.quitTo("k1", fs, "v:1", []uint64{3})
	waitFor(t, time.Second, "task removed after quit", func() bool {
		return queueTasks(m, "k1") == 0
	})
	select {
	case <-t1.ctx.Done():
	default:
		t.Fatal("queued task should be canceled by quit")
	}
	if n := fs.sentCount(); n != 0 {
		t.Fatalf("no chunk should be sent, got %d", n)
	}
}

// quit 到达时任务正在发送中,必须停止且不再向该通道写出任何分片
func TestQuitCancelsInflightSend(t *testing.T) {
	m := newTestManager()
	m.httpGet = func(target string) ([]byte, error) {
		return make([]byte, chunk*20), nil // 20 个分片,发送持续数秒
	}
	fs := newFakeSender()

	started := make(chan struct{})
	var once sync.Once
	fs.onSend = func() { once.Do(func() { close(started) }) }

	m.sendTo("k1", fs, newTask("v:9", 0))
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("send loop did not start")
	}

	m.quitTo("k1", fs, "v:9", []uint64{0})

	waitFor(t, 2*time.Second, "inflight task removed after quit", func() bool {
		return queueTasks(m, "k1") == 0
	})
	// 给正在进行的最后一次 Send 留出完成时间,之后发送数必须不再增长
	time.Sleep(50 * time.Millisecond)
	n1 := fs.sentCount()
	time.Sleep(300 * time.Millisecond)
	if n2 := fs.sentCount(); n2 != n1 {
		t.Fatalf("sends continued after quit: %d -> %d", n1, n2)
	}
}

// quit 到达时任务正在下载中,必须放弃下载结果,不进入发送阶段
func TestQuitCancelsInflightDownload(t *testing.T) {
	m := newTestManager()
	release := make(chan struct{})
	downloading := make(chan struct{})
	var once sync.Once
	m.httpGet = func(target string) ([]byte, error) {
		once.Do(func() { close(downloading) })
		<-release
		return nil, errors.New("aborted")
	}
	t.Cleanup(func() { close(release) })

	fs := newFakeSender()
	task := newTask("v:2", 1)
	m.sendTo("k1", fs, task)

	select {
	case <-downloading:
	case <-time.After(2 * time.Second):
		t.Fatal("download did not start")
	}
	m.quitTo("k1", fs, "v:2", []uint64{1})

	select {
	case <-task.ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("inflight download task should be canceled by quit")
	}
	waitFor(t, 2*time.Second, "inflight cleared after quit", func() bool {
		return queueTasks(m, "k1") == 0
	})
	if n := fs.sentCount(); n != 0 {
		t.Fatalf("no chunk should be sent after quit during download, got %d", n)
	}
}

// quit 先于 resolve 的入队完成时,迟到的 resolve 不得重建任务
func TestQuitBeforeResolveEnqueue(t *testing.T) {
	m := newTestManager()
	m.tombTTL = 200 * time.Millisecond // 队列创建时复制该配置,需在入队前设置
	fs := newFakeSender()
	fs.setBuffered(2048)

	m.quitTo("k1", fs, "v:5", []uint64{2})
	m.sendTo("k1", fs, newTask("v:5", 2))

	// 撤销标记生效期间任务不得入队
	time.Sleep(100 * time.Millisecond)
	if n := queueTasks(m, "k1"); n != 0 {
		t.Fatalf("late resolve after quit should be dropped, tasks=%d", n)
	}
	if n := fs.sentCount(); n != 0 {
		t.Fatalf("no chunk should be sent, got %d", n)
	}

	// 撤销标记过期后,真正的新请求可以正常入队
	m.quitTo("k1", fs, "v:6", []uint64{7})
	time.Sleep(300 * time.Millisecond)
	m.sendTo("k1", fs, newTask("v:6", 7))
	waitFor(t, time.Second, "resolve after tombstone expiry accepted", func() bool {
		return queueTasks(m, "k1") == 1
	})
}

// 数据通道关闭后队列停止并释放,不留下持续运行的循环
func TestChannelCloseStopsQueue(t *testing.T) {
	m := newTestManager()
	fs := newFakeSender()
	fs.setBuffered(2048)

	t1 := newTask("v:3", 0)
	m.sendTo("k1", fs, t1)
	waitFor(t, time.Second, "task enqueued", func() bool {
		return queueTasks(m, "k1") == 1
	})

	fs.close()
	waitFor(t, 2*time.Second, "queue released after channel close", func() bool {
		_, ok := m.dcConnections.Load("k1")
		return !ok
	})
	select {
	case <-t1.ctx.Done():
	default:
		t.Fatal("remaining task should be canceled when queue stops")
	}
	if n := fs.sentCount(); n != 0 {
		t.Fatalf("no chunk should be sent, got %d", n)
	}
}

// 断链后重新建立的数据通道拥有独立队列,旧队列清理不影响新通道
func TestReconnectGetsIndependentQueue(t *testing.T) {
	m := newTestManager()

	fs1 := newFakeSender()
	fs1.setBuffered(2048)
	m.sendTo("k1", fs1, newTask("v:4", 0))
	waitFor(t, time.Second, "old queue has task", func() bool {
		return queueTasks(m, "k1") == 1
	})
	fs1.close()
	waitFor(t, 2*time.Second, "old queue released", func() bool {
		_, ok := m.dcConnections.Load("k1")
		return !ok
	})

	// 新通道(新 key)独立工作,正常完成发送
	fs2 := newFakeSender()
	m.sendTo("k2", fs2, newTask("v:4", 0))
	waitFor(t, 2*time.Second, "new channel sends chunk", func() bool {
		return fs2.sentCount() == 1
	})
	waitFor(t, 2*time.Second, "new queue drained", func() bool {
		return queueTasks(m, "k2") == 0
	})
	if n := fs1.sentCount(); n != 0 {
		t.Fatalf("old channel should never send, got %d", n)
	}
}

// 重复 resolve 与 quit 并发交错,最终收敛为无该任务且无残留发送
func TestResolveQuitInterleaveConverges(t *testing.T) {
	m := newTestManager()
	m.httpGet = func(target string) ([]byte, error) {
		return make([]byte, chunk*4), nil
	}
	fs := newFakeSender()

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			m.sendTo("k1", fs, newTask("v:8", 1))
		}()
		go func() {
			defer wg.Done()
			m.quitTo("k1", fs, "v:8", []uint64{1})
		}()
	}
	wg.Wait()
	// 最后一个 quit 保证撤销标记覆盖所有迟到的 resolve
	m.quitTo("k1", fs, "v:8", []uint64{1})

	waitFor(t, 2*time.Second, "converge to no task", func() bool {
		return queueTasks(m, "k1") == 0
	})
	time.Sleep(300 * time.Millisecond)
	if n := queueTasks(m, "k1"); n != 0 {
		t.Fatalf("should converge to no task, got %d", n)
	}
	n1 := fs.sentCount()
	time.Sleep(300 * time.Millisecond)
	if n2 := fs.sentCount(); n2 != n1 {
		t.Fatalf("residual sending after convergence: %d -> %d", n1, n2)
	}
}

// 队列状态统计反映排队中与发送中的剩余任务数
func TestStatsReflectRemainingTasks(t *testing.T) {
	m := newTestManager()
	fs := newFakeSender()
	fs.setBuffered(2048)

	for i := uint64(0); i < 3; i++ {
		m.sendTo("k1", fs, newTask("v:7", i))
	}
	waitFor(t, time.Second, "3 tasks pending", func() bool {
		return queueTasks(m, "k1") == 3
	})

	m.quitTo("k1", fs, "v:7", []uint64{1})
	waitFor(t, time.Second, "task count drops after quit", func() bool {
		return queueTasks(m, "k1") == 2
	})

	// 空 id + 0 序号撤销全部
	m.quitTo("k1", fs, "", []uint64{0})
	waitFor(t, time.Second, "all tasks canceled", func() bool {
		return queueTasks(m, "k1") == 0
	})
}
