package video

import (
	"context"
	"fmt"
	"sync"
	"time"
	"videortc/request"
	"videortc/util"

	"github.com/pion/webrtc/v4"
)

const maxBufferedAmount uint64 = 1024 * 1024 // 1 MB
const chunk = 1024 * 60

var (
	queueManager = newdcQueueManager()
)

// sender 抽象数据通道的发送能力,*webrtc.DataChannel 满足此接口,测试可注入假通道
type sender interface {
	Send([]byte) error
	BufferedAmount() uint64
	ReadyState() webrtc.DataChannelState
	Label() string
	ID() *uint16
}

// taskKey 唯一标识一个分片任务(同一数据通道上相同 id 与分片序号只保留一个有效任务)
type taskKey struct {
	id    string
	index uint64
}

type dcQueueManager struct {
	dcConnections sync.Map
	// loopInterval 队列轮询间隔,测试可调小以加快收敛
	loopInterval time.Duration
	// tombTTL quit 与 resolve 由异步 worker 处理,quit 可能先于 resolve 的入队完成,
	// 撤销后在此时间窗口内到达的相同 (id,index) 任务会被直接丢弃,
	// 保证"重复 resolve 与 quit 交错"时最终收敛为无该任务且无残留发送
	tombTTL time.Duration
	// httpGet 下载分片数据,测试可注入假实现
	httpGet func(target string) ([]byte, error)
}

type dcQueue struct {
	dc       sender
	tasks    []*bufferTask
	inflight *bufferTask // 正在下载/发送的任务,quit 必须能取消它
	tombs    map[taskKey]time.Time
	lock     sync.Mutex
	ctx      context.Context
	cancel   context.CancelFunc
	// 以下配置在队列创建时从 manager 复制,之后只读
	interval time.Duration
	tombTTL  time.Duration
	httpGet  func(target string) ([]byte, error)
}

// ItemStat for queue status
type ItemStat struct {
	ID       string
	Label    string
	State    string
	Tasks    int
	Buffered uint64
}

func newdcQueueManager() *dcQueueManager {
	return &dcQueueManager{
		dcConnections: sync.Map{},
		loopInterval:  time.Second,
		tombTTL:       time.Second * 10,
		httpGet: func(target string) ([]byte, error) {
			return request.HttpProvider.Get(target, 5)
		},
	}
}

// dcQueueManager 维护所有datachannel到dcConnections里,每个datachannel对应一个dcQueue
// 注意:DataChannel的ID(SCTP流号)只在单个PeerConnection内唯一,不同peer的channel可能都是0,
// 因此以channel指针地址作为key,确保每个(peer,channel)有独立的队列;
// 断链后重新建立的数据通道指针不同,自然获得独立队列,旧队列清理由 CompareAndDelete 保证不误删新队列
func dcKey(d *webrtc.DataChannel) string {
	return fmt.Sprintf("%p", d)
}

// getOrCreate 获取或创建队列,新建时启动发送循环;循环退出时取消所有任务并仅当映射仍指向自己时才删除
func (q *dcQueueManager) getOrCreate(key string, s sender) *dcQueue {
	v := &dcQueue{
		dc:       s,
		tasks:    []*bufferTask{},
		tombs:    map[taskKey]time.Time{},
		interval: q.loopInterval,
		tombTTL:  q.tombTTL,
		httpGet:  q.httpGet,
	}
	v.ctx, v.cancel = context.WithCancel(context.Background())
	t, loaded := q.dcConnections.LoadOrStore(key, v)
	if loaded {
		v.cancel()
		return t.(*dcQueue)
	}
	// 真实数据通道关闭时立即取消整个队列,不必等待轮询发现
	if dc, ok := s.(*webrtc.DataChannel); ok {
		dc.OnClose(func() {
			v.cancel()
		})
	}
	go func() {
		v.loopTask()
		v.cancel()
		q.dcConnections.CompareAndDelete(key, v)
		q.clean()
	}()
	return v
}

func (q *dcQueueManager) send(d *webrtc.DataChannel, buffer *bufferTask) {
	q.sendTo(dcKey(d), d, buffer)
}

func (q *dcQueueManager) sendTo(key string, s sender, buffer *bufferTask) {
	q.getOrCreate(key, s).addTask(buffer)
}

// 检查中断的DataChannel,清理任务
func (q *dcQueueManager) clean() {
	q.dcConnections.Range(func(key, value any) bool {
		var item = value.(*dcQueue)
		var state = item.dc.ReadyState()
		if state == webrtc.DataChannelStateClosed || state == webrtc.DataChannelStateClosing {
			item.cancel()
			q.dcConnections.CompareAndDelete(key, value)
		}
		return true
	})
}

func (q *dcQueueManager) quit(d *webrtc.DataChannel, id string, index []uint64) {
	q.quitTo(dcKey(d), d, id, index)
}

// quitTo 撤销任务;即使队列尚不存在(quit 先于 resolve 的入队完成)也要建立队列以记录撤销标记
func (q *dcQueueManager) quitTo(key string, s sender, id string, index []uint64) {
	v := q.getOrCreate(key, s)
	for _, i := range index {
		v.rmTask(id, i)
	}
}

func (q *dcQueueManager) stats() map[string]*ItemStat {
	var res = map[string]*ItemStat{}
	q.dcConnections.Range(func(key, value any) bool {
		v := value.(*dcQueue)
		res[key.(string)] = &ItemStat{
			ID:       fmt.Sprintf("%d", v.dc.ID()),
			Label:    v.dc.Label(),
			Buffered: v.dc.BufferedAmount(),
			State:    v.dc.ReadyState().String(),
			Tasks:    v.pending(),
		}
		return true
	})
	return res
}

// pending 剩余任务数(排队中 + 发送中),供 /peers?t=video 反映队列状态
func (d *dcQueue) pending() int {
	d.lock.Lock()
	defer d.lock.Unlock()
	var n = len(d.tasks)
	if d.inflight != nil {
		n++
	}
	return n
}

// 如果任务队列中已有此任务(排队中或发送中),则忽略;任务队列中有多个不同的id组,因为对等的datachannel可以同时查询多个视频
// 若该任务刚被 quit 撤销(撤销标记未过期),迟到的重复 resolve 直接丢弃
func (d *dcQueue) addTask(buffer *bufferTask) {
	d.lock.Lock()
	defer d.lock.Unlock()
	if d.ctx.Err() != nil {
		// 队列已停止(通道关闭),不再接受新任务
		buffer.cancel()
		return
	}
	var key = taskKey{buffer.id, buffer.index}
	if t, ok := d.tombs[key]; ok {
		if time.Since(t) < d.tombTTL {
			buffer.cancel()
			return
		}
		delete(d.tombs, key)
	}
	if d.inflight != nil && d.inflight.id == buffer.id && d.inflight.index == buffer.index {
		buffer.cancel()
		return
	}
	for _, item := range d.tasks {
		if buffer.id == item.id && buffer.index == item.index {
			buffer.cancel()
			return
		}
	}
	d.tasks = append(d.tasks, buffer)
}

// get the first task from array
func (d *dcQueue) getTask() *bufferTask {
	d.lock.Lock()
	defer d.lock.Unlock()
	var l = len(d.tasks)
	if l < 1 {
		return nil
	}
	task := d.tasks[0]
	d.tasks[0] = nil
	d.tasks = d.tasks[1:]
	d.inflight = task
	return task
}

func (d *dcQueue) finishTask(task *bufferTask) {
	d.lock.Lock()
	if d.inflight == task {
		d.inflight = nil
	}
	d.lock.Unlock()
}

// rmTask 撤销指定分片:无论处于排队还是下载/发送中都停止,并记录撤销标记拦截迟到的重复 resolve
func (d *dcQueue) rmTask(id string, index uint64) {
	d.lock.Lock()
	defer d.lock.Unlock()
	if id == "" && index == 0 {
		// cancel all task
		for i, x := range d.tasks {
			x.cancel()
			d.tasks[i] = nil
		}
		d.tasks = []*bufferTask{}
		if d.inflight != nil {
			d.inflight.cancel()
		}
		return
	}
	d.tombs[taskKey{id, index}] = time.Now()
	if d.inflight != nil && d.inflight.id == id && d.inflight.index == index {
		d.inflight.cancel()
	}
	i := 0 // output index
	for _, x := range d.tasks {
		if x.id == id && x.index == index {
			x.cancel()
		} else {
			// copy and increment index
			d.tasks[i] = x
			i++
		}
	}
	// Prevent memory leak by erasing truncated values
	// (not needed if values don't contain pointers, directly or indirectly)
	for j := i; j < len(d.tasks); j++ {
		d.tasks[j] = nil
	}
	d.tasks = d.tasks[:i]
}

// cancelAll 队列退出时取消全部任务,释放资源
func (d *dcQueue) cancelAll() {
	d.lock.Lock()
	defer d.lock.Unlock()
	for i, x := range d.tasks {
		x.cancel()
		d.tasks[i] = nil
	}
	d.tasks = []*bufferTask{}
	if d.inflight != nil {
		d.inflight.cancel()
	}
}

type fetchResult struct {
	bs  []byte
	err error
}

// fetch 下载分片数据,quit 或断链取消时立即放弃等待(底层下载随其自身超时回收)
func (d *dcQueue) fetch(task *bufferTask) ([][]byte, error) {
	var ch = make(chan fetchResult, 1)
	go func() {
		bs, err := d.httpGet(task.target)
		ch <- fetchResult{bs, err}
	}()
	select {
	case <-task.ctx.Done():
		return nil, nil
	case <-d.ctx.Done():
		return nil, nil
	case r := <-ch:
		if r.err != nil {
			return nil, r.err
		}
		// 缓存返回的是独立的只读数据，可以直接切片
		return splitBuffer(r.bs), nil
	}
}

func (d *dcQueue) doTask(task *bufferTask) error {
	select {
	case <-task.ctx.Done():
		return nil
	case <-d.ctx.Done():
		return nil
	default:
	}
	buffers, err := d.fetch(task)
	if err != nil {
		return err
	}
	if buffers == nil {
		// 下载期间被 quit 或断链取消
		return nil
	}
	var (
		l     = len(buffers)
		start = time.Now()
	)
	// 为保障buffers尽快去消费,我们限定在5s内使用(但是底层Send仍会引用此数据,实际可能大于此时间),超过这个时间作废
	for i, buffer := range buffers {
		select {
		case <-task.ctx.Done():
			return nil
		case <-d.ctx.Done():
			return nil
		default:
		}
		if d.dc.ReadyState() != webrtc.DataChannelStateOpen {
			return nil
		}
		if err = d.dc.Send(append(chunkHeader(task.id, task.index, i, l), buffer...)); err != nil {
			return err
		}
		var n = d.dc.BufferedAmount() / maxBufferedAmount
		if n < 1 {
			n = 1
		}
		// 限速等待可被 quit/断链 立即打断,保证撤销后不再向该通道写出任何分片
		select {
		case <-task.ctx.Done():
			return nil
		case <-d.ctx.Done():
			return nil
		case <-time.After(time.Millisecond * time.Duration(100*n)):
		}
		if time.Since(start) > time.Second*5 {
			return nil
		}
	}
	return nil
}

func (d *dcQueue) loopTask() {
	// 循环退出(通道关闭/连接失败/队列取消)时释放所有剩余任务
	defer d.cancelAll()
	for {
		var state = d.dc.ReadyState()
		if state == webrtc.DataChannelStateClosed || state == webrtc.DataChannelStateClosing {
			return
		}
		select {
		case <-d.ctx.Done():
			return
		case <-time.After(d.interval):
		}
		if state != webrtc.DataChannelStateOpen {
			// connecting 中,等待其打开或关闭
			continue
		}
		if d.dc.BufferedAmount() > 1024 {
			continue
		}
		var task = d.getTask()
		if task == nil {
			continue
		}
		if err := d.doTask(task); err != nil {
			util.Log.Print(err)
		}
		d.finishTask(task)
	}
}

// 自定义分片协议,前端按照此协议组装
// [id, sn, i, n]
// 协议头|版本号|头部长度
// 二进制协议
// protocol 16位 0x7364
// version x0a1

func chunkHeader(id string, index uint64, i int, l int) []byte {
	var meta = fmt.Sprintf(`["%s",%d,%d,%d]`, id, index, i, l)
	var head = []byte{0x73, 0x64, 0xa1, uint8(len(meta))}
	return append(head, []byte(meta)...)
}

func splitBuffer(bs []byte) [][]byte {
	var (
		buffers = [][]byte{}
		start   = 0
		end     int
		l       = len(bs)
		data    []byte
	)
	for start < l {
		end = start + chunk
		if end > l {
			end = l
		}
		data = bs[start:end]
		buffers = append(buffers, data)
		start = end
	}
	return buffers
}
