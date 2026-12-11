package queue

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"github.com/jiangbyte/light-sandbox/internal/config"
	"github.com/jiangbyte/light-sandbox/internal/logic"
	"github.com/jiangbyte/light-sandbox/pb"
	"github.com/jiangbyte/light-sandbox/pkg/sandbox"
	"github.com/nats-io/nats.go"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/protobuf/proto"
)

const (
	busyNakDelay       = 2 * time.Second
	resultMaxAge       = 7 * 24 * time.Hour
	submitStreamMaxAge = 24 * time.Hour
)

// Worker 作为 NATS JetStream durable 消费者消费 TaskSubmit 并回传 TaskResult。
type Worker struct {
	cfg  config.NatsConf
	exec sandbox.Executor

	nc     *nats.Conn
	js     nats.JetStreamContext
	cancel context.CancelFunc
}

func New(cfg config.NatsConf, exec sandbox.Executor) *Worker {
	return &Worker{cfg: cfg, exec: exec}
}

func (w *Worker) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	w.cancel = cancel

	for {
		if err := w.run(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			logx.Errorf("nats worker: %v，3s 后重连", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
			continue
		}
		return
	}
}

func (w *Worker) Stop() {
	if w.cancel != nil {
		w.cancel()
	}
}

// run 建立连接、流与订阅，阻塞直至 ctx 结束或致命错误。
func (w *Worker) run(ctx context.Context) error {
	opts := []nats.Option{nats.Name("light-sandbox-worker")}
	if w.cfg.Username != "" {
		opts = append(opts, nats.UserInfo(w.cfg.Username, w.cfg.Password))
	} else if w.cfg.CredentialsFile != "" {
		opts = append(opts, nats.UserCredentials(w.cfg.CredentialsFile))
	}
	nc, err := nats.Connect(w.cfg.Url, opts...)
	if err != nil {
		return err
	}
	defer nc.Close()
	w.nc = nc

	js, err := nc.JetStream()
	if err != nil {
		return err
	}
	w.js = js

	if err := w.ensureStreams(); err != nil {
		return err
	}

	concurrency := w.cfg.Concurrency
	if concurrency <= 0 {
		concurrency = 8
	}

	// 对账既有 durable 消费者的配置：并发/重投参数变更后（如重启），
	// 旧消费者与新配置不一致会导致订阅失败并反复重连，这里先同步再订阅。
	if err := w.ensureConsumer(concurrency); err != nil {
		return err
	}

	sub, err := js.QueueSubscribe(
		w.cfg.SubmitSubject,
		w.cfg.Durable,
		w.handle,
		nats.Durable(w.cfg.Durable),
		nats.ManualAck(),
		nats.MaxAckPending(concurrency),
		nats.AckWait(time.Duration(w.cfg.AckWaitSeconds)*time.Second),
		nats.MaxDeliver(w.cfg.MaxDeliver),
	)
	if err != nil {
		return err
	}

	logx.Infof("nats worker 已就绪：%s -> %s", w.cfg.SubmitSubject, w.cfg.ResultSubject)
	<-ctx.Done()
	_ = sub.Drain()
	return nil
}

// ensureConsumer 将既有 durable 消费者配置同步到当前配置；不存在则交由订阅时创建。
func (w *Worker) ensureConsumer(concurrency int) error {
	stream := w.submitStream()
	info, err := w.js.ConsumerInfo(stream, w.cfg.Durable)
	if err != nil {
		if errors.Is(err, nats.ErrConsumerNotFound) {
			return nil
		}
		return err
	}

	cfg := info.Config
	cfg.DeliverGroup = w.cfg.Durable
	cfg.FilterSubject = w.cfg.SubmitSubject
	cfg.AckPolicy = nats.AckExplicitPolicy
	cfg.MaxAckPending = concurrency
	cfg.AckWait = time.Duration(w.cfg.AckWaitSeconds) * time.Second
	if w.cfg.MaxDeliver > 0 {
		cfg.MaxDeliver = w.cfg.MaxDeliver
	}
	if cfg.Durable == "" {
		cfg.Durable = w.cfg.Durable
	}
	// 保留既有 DeliverSubject：durable push 消费者靠它续投未 Ack 消息。

	if _, err := w.js.UpdateConsumer(stream, &cfg); err != nil {
		return err
	}
	return nil
}

func (w *Worker) submitStream() string {
	if w.cfg.SubmitStream == "" {
		return "SANDBOX_TASKS_SUBMIT"
	}
	return w.cfg.SubmitStream
}

func (w *Worker) resultStream() string {
	if w.cfg.ResultStream == "" {
		return "SANDBOX_TASKS_RESULT"
	}
	return w.cfg.ResultStream
}

func (w *Worker) ensureStreams() error {
	submitStream := w.submitStream()
	resultStream := w.resultStream()

	_, err := w.js.AddStream(&nats.StreamConfig{
		Name:      submitStream,
		Subjects:  []string{w.cfg.SubmitSubject},
		Retention: nats.LimitsPolicy,
		Storage:   nats.FileStorage,
		MaxAge:    submitStreamMaxAge,
	})
	if err != nil && !errors.Is(err, nats.ErrStreamNameAlreadyInUse) {
		return err
	}

	_, err = w.js.AddStream(&nats.StreamConfig{
		Name:      resultStream,
		Subjects:  []string{w.cfg.ResultSubject},
		Retention: nats.LimitsPolicy,
		Storage:   nats.FileStorage,
		MaxAge:    resultMaxAge,
	})
	if err != nil && !errors.Is(err, nats.ErrStreamNameAlreadyInUse) {
		return err
	}
	return nil
}

func (w *Worker) handle(msg *nats.Msg) {
	var submit pb.TaskSubmit
	if err := proto.Unmarshal(msg.Data, &submit); err != nil {
		logx.Errorf("nats 解码 TaskSubmit 失败：%v", err)
		_ = msg.Term()
		return
	}

	taskID := submit.TaskId
	if taskID == "" {
		taskID = newTaskID()
	}

	result, err := w.exec.Run(context.Background(), logic.FromPBRunRequest(submit.Request))
	if errors.Is(err, sandbox.ErrBusy) {
		_ = msg.NakWithDelay(busyNakDelay)
		return
	}

	tr := &pb.TaskResult{TaskId: taskID}
	if err != nil {
		tr.State = "failed"
		tr.Error = err.Error()
	} else {
		tr.State = "done"
		tr.Result = logic.ToPBRunResponse(result)
	}

	data, merr := proto.Marshal(tr)
	if merr != nil {
		logx.Errorf("nats 编码 TaskResult 失败：%v", merr)
		_ = msg.Term()
		return
	}
	if _, perr := w.js.Publish(w.cfg.ResultSubject, data); perr != nil {
		logx.Errorf("nats 发布结果失败：%v", perr)
		_ = msg.Nak()
		return
	}
	_ = msg.Ack()
}

func newTaskID() string {
	buf := make([]byte, 16)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}
